// Local patch: the resampler is now built in `ResampleState::new`.
use rubato::audioadapter_buffers::direct::{SequentialSliceOfSlices, SequentialSliceOfVecs};
use symphonia::core::{
    audio::{conv::IntoSample, sample::Sample, Audio, AudioMut, GenericAudioBufferRef},
    codecs::audio::well_known::CODEC_ID_OPUS,
    errors::Error as SymphoniaError,
};

use super::*;

/// Mix a track's audio stream into either the shared mixing buffer, or directly into the output
/// packet ("passthrough") when possible.
///
/// Passthrough is highest performance, but the source MUST be opus, have 20ms frames, and be the only
/// live track. In this case we copy the opus-encoded data with no changes. Otherwise, we fall back to
/// below.
///
/// There are a few functional requirements here for non-passthrough mixing that make it tricky:
/// * Input frame lengths are not congruent with what we need to send (i.e., 26.12ms in MP3 vs
///   needed 20ms).
/// * Input audio arrives at a different sample rate from required (i.e., 44.1 vs needed 48 kHz).
/// * Input data may not be `f32`s.
/// * Input data may not match stereo/mono of desired output.
///
/// All of the above challenges often happen at once. The rough pipeline in processing is:
///
/// until source end or 20 ms taken:
///   (use previous frame 'til empty / get new frame) -> [resample] -> [audio += vol * (sample as f32)]
///
/// Typically, we mix between a subset of the input packet and the output buf because the 20ms window
/// straddles packet boundaries. If there's enough space AND 48kHz AND receive f32s, then we use a fast
/// path.
///
/// In the mono -> stereo case, we duplicate across all target channels. In stereo -> mono, we average
/// the samples from each channel.
///
/// To avoid needing to hold onto resampled data longer than one mix cycle, we take enough input samples
/// to fill a chunk of the mixer (e.g., 10ms == 20ms / 2) so that they will all be used.
///
/// This is a fairly annoying piece of code to reason about, mainly because you need to hold so many
/// internal positions into: the mix buffer, resample buffers, and previous/current packets
/// for a stream.
#[inline]
pub fn mix_symph_indiv(
    // shared buffer to mix into.
    symph_mix: &mut AudioBuffer<f32>,
    // buffer to hold built up packet
    resample_scratch: &mut AudioBuffer<f32>,
    // the input stream to use
    input: &mut Parsed,
    // resampler state and positions into partially read packets
    local_state: &mut DecodeState,
    // volume of this source
    volume: f32,
    // window into the output UDP buffer to copy opus frames into.
    // This is set to `Some` IF passthrough is possible (i.e., one live source).
    mut opus_slot: Option<&mut [u8]>,
) -> (MixType, MixStatus) {
    let mut samples_written = 0;
    // Local patch: packets skipped in this call, which is bounded.
    let mut skipped_here = 0;
    let mut resample_in_progress = false;
    let mut track_status = MixStatus::Live;
    let codec_type = input.decoder.codec_params().codec;

    resample_scratch.clear();

    while samples_written != MONO_FRAME_SIZE {
        // fetch a packet: either in progress, passthrough (early exit), or
        let source_packet = if local_state.inner_pos != 0 {
            Some(input.decoder.last_decoded())
        } else if let Ok(Some(pkt)) = input.format_reader.next_packet() {
            if pkt.track_id != input.track_id {
                continue;
            }

            let buf = &pkt.data;

            // Opus packet passthrough special case.
            if codec_type == CODEC_ID_OPUS && local_state.passthrough != Passthrough::Block {
                if let Some(slot) = opus_slot.as_mut() {
                    let sample_ct = if buf.is_empty() || buf.len() > i32::MAX as usize {
                        None
                    } else {
                        Some(opus2::packet::get_nb_samples(buf, SAMPLE_RATE))
                    };

                    // We don't actually block passthrough until a few violations are
                    // seen. The main one is that most Opus tracks end on a sub-20ms
                    // frame, particularly on Youtube.
                    // However, a frame that's bigger than the target buffer is an instant block.
                    let buf_size_fatal = buf.len() >= slot.len();

                    // Local patch: a 20ms packet which does not fit is also a fatal violation.
                    // Upstream sent every 20ms packet to `write_all` unchecked, which panicked
                    // the mixer once the packet was larger than the slot.
                    if match sample_ct {
                        Some(Ok(MONO_FRAME_SIZE)) if !buf_size_fatal => true,
                        _ => !local_state.record_and_check_passthrough_strike_final(buf_size_fatal),
                    } {
                        slot.write_all(buf)
                            .expect("Bounds check performed, and failure will block passthrough.");

                        return (MixType::Passthrough(buf.len()), MixStatus::Live);
                    }
                }
            }

            match input.decoder.decode(&pkt) {
                Ok(decoded) => {
                    if decoded.frames() > 0 {
                        local_state.note_decode_ok();
                    }
                    Some(decoded)
                },
                // Local patch: skip a packet the decoder rejects, unless too many in a row do.
                // Past the limit for one call, finish this frame with what was mixed.
                Err(SymphoniaError::DecodeError(why)) if local_state.skip_decode_error(why) => {
                    skipped_here += 1;
                    if skipped_here < MAX_CONSECUTIVE_DECODE_ERRORS {
                        continue;
                    }
                    None
                },
                Err(e) => {
                    track_status = e.into();
                    None
                },
            }
        } else {
            track_status = MixStatus::Ended;
            None
        };

        // Cleanup: failed to get the next packet, but still have to convert and mix scratch.
        if source_packet.is_none() {
            // Local patch: `resample_in_progress` implies a resampler; no unwrap.
            if let (true, Some(rs)) = (resample_in_progress, local_state.resampler.as_mut()) {
                // fill up remainder of buf with zeroes, resample, mix
                let in_len = resample_scratch.frames();
                let to_render = rs.resampler.input_frames_next().saturating_sub(in_len);

                if to_render != 0 {
                    resample_scratch.render_uninit(Some(to_render));
                    for plane in resample_scratch.iter_planes_mut() {
                        for val in &mut plane[in_len..] {
                            *val = 0.0f32;
                        }
                    }
                }

                // Luckily, we make use of the WHOLE input buffer here.
                if let Err(e) = resample_chunk(rs, resample_scratch, 0, resample_scratch.frames()) {
                    track_status = MixStatus::Errored(e);
                    break;
                }

                // Calculate true end position using sample rate math
                let out_len = rs.out_buf.first().map_or(0, Vec::len);
                let ratio = (out_len as f32) / (resample_scratch.frames() as f32);
                let out_samples = (ratio * (in_len as f32)).round() as usize;

                let mixed = mix_resampled(&rs.out_buf, symph_mix, samples_written, volume);

                // Local patch: never count more than was mixed into the frame.
                samples_written += out_samples.min(mixed);
            }

            break;
        }

        let source_packet = source_packet.unwrap();

        let in_rate = source_packet.spec().rate();
        let pkt_frames = source_packet.frames();

        if pkt_frames == 0 {
            continue;
        }

        if in_rate == SAMPLE_RATE_RAW as u32 {
            // No need to resample: mix as standard.
            let samples_marched = mix_over_ref(
                &source_packet,
                symph_mix,
                local_state.inner_pos,
                samples_written,
                volume,
            );

            samples_written += samples_marched;

            local_state.inner_pos += samples_marched;
            local_state.inner_pos %= pkt_frames;
        } else {
            // Local patch: only the first `MAX_RESAMPLE_CHANNELS` channels are resampled (the
            // scratch buffer is stereo); more used to panic in the adapter constructors.
            let chan_c = source_packet
                .spec()
                .channels()
                .count()
                .min(MAX_RESAMPLE_CHANNELS);

            // Local patch: (re)build the resampler if missing or built for another input format
            // (a kept resampler outlives seeks), and fail the track instead of panicking.
            if local_state
                .resampler
                .as_ref()
                .is_none_or(|rs| rs.in_rate != in_rate || rs.chans != chan_c)
            {
                match ResampleState::new(in_rate, chan_c) {
                    Ok(rs) => {
                        // Inputs above 96 kHz need more than one mix frame of input per chunk,
                        // which overflowed the scratch buffer. This only allocates once.
                        resample_scratch.grow_capacity(rs.resampler.input_frames_max());
                        // Partial input gathered for another format cannot be used.
                        resample_scratch.clear();
                        resample_in_progress = false;
                        local_state.resampler = Some(rs);
                    },
                    Err(e) => {
                        track_status = MixStatus::Errored(e);
                        break;
                    },
                }
            }
            let Some(rs) = local_state.resampler.as_mut() else {
                break;
            };

            let inner_pos = local_state.inner_pos;

            let needed_in_frames = rs.resampler.input_frames_next();
            let available_frames = pkt_frames - inner_pos;

            let force_copy = resample_in_progress || needed_in_frames > available_frames;
            if let (false, GenericAudioBufferRef::F32(s_pkt)) = (force_copy, &source_packet) {
                // This is the only case where we can pull off a straight resample...
                // Local patch: through `resample_chunk`, without collecting plane slices into a
                // new Vec on every call.
                local_state.inner_pos += needed_in_frames;
                local_state.inner_pos %= pkt_frames;

                if let Err(e) = resample_chunk(rs, s_pkt, inner_pos, needed_in_frames) {
                    track_status = MixStatus::Errored(e);
                    break;
                }
            } else {
                // We either lack enough samples, or have the wrong data format, forcing
                // a conversion/copy into the buffer.
                let old_scratch_len = resample_scratch.frames();
                // Local patch: saturating, so a short chunk can never underflow here.
                let missing_frames = needed_in_frames.saturating_sub(old_scratch_len);
                let frames_to_take = available_frames.min(missing_frames);

                resample_scratch.render_uninit(Some(frames_to_take));
                copy_into_resampler(
                    &source_packet,
                    resample_scratch,
                    inner_pos,
                    old_scratch_len,
                    frames_to_take,
                );

                local_state.inner_pos += frames_to_take;
                local_state.inner_pos %= pkt_frames;

                if resample_scratch.frames() >= needed_in_frames {
                    // Local patch: shared helper, no per-call Vec and no unwraps.
                    if let Err(e) = resample_chunk(rs, resample_scratch, 0, needed_in_frames) {
                        track_status = MixStatus::Errored(e);
                        break;
                    }

                    resample_scratch.clear();
                    resample_in_progress = false;
                } else {
                    // Not enough data to fill the resampler: fetch more.
                    resample_in_progress = true;
                    continue;
                }
            }

            let samples_marched = mix_resampled(&rs.out_buf, symph_mix, samples_written, volume);

            samples_written += samples_marched;
        }
    }

    // Local patch: report the skipped packets once the stream ends or fails.
    if !matches!(track_status, MixStatus::Live) {
        let skipped = local_state.take_skipped_packets();
        if skipped != 0 {
            info!(skipped, "Skipped packets which failed to decode");
        }
    }

    (MixType::MixedPcm(samples_written), track_status)
}

/// Local patch: resample `frames` frames of `source`, from `start`, into `rs.out_buf`.
///
/// Plane slices go through a fixed-size array (no allocation), and every failure is returned
/// so the caller can end the track instead of panicking on the mixing thread.
#[inline]
fn resample_chunk(
    rs: &mut ResampleState,
    source: &AudioBuffer<f32>,
    start: usize,
    frames: usize,
) -> StdResult<(), SymphoniaError> {
    const RESAMPLE_FAILED: SymphoniaError = SymphoniaError::DecodeError("resampling failed");

    let mut planes: [&[f32]; MAX_RESAMPLE_CHANNELS] = [&[]; MAX_RESAMPLE_CHANNELS];
    let chans = rs.chans.min(MAX_RESAMPLE_CHANNELS);
    for (slot, plane) in planes.iter_mut().zip(source.iter_planes()).take(chans) {
        *slot = plane.get(start..start + frames).ok_or(RESAMPLE_FAILED)?;
    }

    let report = |e: &dyn std::fmt::Display| {
        warn!(error = %e, "Resampling failed");
        RESAMPLE_FAILED
    };

    let input =
        SequentialSliceOfSlices::new(&planes[..chans], chans, frames).map_err(|e| report(&e))?;

    let output_len = rs.out_buf.first().map_or(0, Vec::len);
    let mut output = SequentialSliceOfVecs::new_mut(&mut rs.out_buf, chans, output_len)
        .map_err(|e| report(&e))?;

    rs.resampler
        .process_into_buffer(&input, &mut output, None)
        .map_err(|e| report(&e))?;

    Ok(())
}

#[inline]
fn mix_over_ref(
    source: &GenericAudioBufferRef<'_>,
    target: &mut AudioBuffer<f32>,
    source_pos: usize,
    dest_pos: usize,
    volume: f32,
) -> usize {
    match source {
        GenericAudioBufferRef::U8(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::U16(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::U24(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::U32(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::S8(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::S16(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::S24(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::S32(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::F32(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
        GenericAudioBufferRef::F64(v) => mix_symph_buffer(v, target, source_pos, dest_pos, volume),
    }
}

#[inline]
fn mix_symph_buffer<S>(
    source: &AudioBuffer<S>,
    target: &mut AudioBuffer<f32>,
    source_pos: usize,
    dest_pos: usize,
    volume: f32,
) -> usize
where
    S: Sample + IntoSample<f32>,
{
    // mix in source_packet[inner_pos..] til end of EITHER buffer.
    let src_usable = source.frames() - source_pos;
    let tgt_usable = target.frames() - dest_pos;

    let mix_ct = src_usable.min(tgt_usable);

    let target_chans = target.spec().channels().count();
    let target_mono = target_chans == 1;
    let source_chans = source.spec().channels().count();
    let source_mono = source_chans == 1;

    if source_mono {
        // mix this signal into *all* output channels at req'd volume.
        let source_plane = source.plane(0).unwrap();
        for d_plane in target.iter_planes_mut() {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct]
                .iter_mut()
                .zip(source_plane[source_pos..source_pos + mix_ct].iter())
            {
                *d += volume * (*s).into_sample();
            }
        }
    } else if target_mono {
        // mix all signals into the one target channel: reduce aggregate volume
        // by n_channels.
        let vol_adj = 1.0 / (source_chans as f32);
        let mut t_planes = target.iter_planes_mut();
        let d_plane = t_planes.next().unwrap();
        for s_plane in source.iter_planes() {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct]
                .iter_mut()
                .zip(s_plane[source_pos..source_pos + mix_ct].iter())
            {
                *d += volume * vol_adj * (*s).into_sample();
            }
        }
    } else {
        // stereo -> stereo: don't change volume, map input -> output channels w/ no duplication
        for (d_plane, s_plane) in target.iter_planes_mut().zip(source.iter_planes()) {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct]
                .iter_mut()
                .zip(s_plane[source_pos..source_pos + mix_ct].iter())
            {
                *d += volume * (*s).into_sample();
            }
        }
    }

    mix_ct
}

#[inline]
fn mix_resampled(
    source: &[Vec<f32>],
    target: &mut AudioBuffer<f32>,
    dest_pos: usize,
    volume: f32,
) -> usize {
    // Local patch: stop at the end of the frame. A chunk is one resampler output (half a
    // frame), so this only cuts one which starts mid-frame: e.g. when a stream switches
    // from 48 kHz to another rate within a frame. Upstream sliced past the end and panicked.
    let mix_ct = source[0]
        .len()
        .min(target.frames().saturating_sub(dest_pos));

    let target_chans = target.spec().channels().count();
    let target_mono = target_chans == 1;
    let source_chans = source.len();
    let source_mono = source_chans == 1;

    // see `mix_symph_buffer` for explanations of stereo<->mono logic.
    if source_mono {
        let source_plane = &source[0];
        for d_plane in target.iter_planes_mut() {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct]
                .iter_mut()
                .zip(source_plane)
            {
                *d += volume * s;
            }
        }
    } else if target_mono {
        let vol_adj = 1.0 / (source_chans as f32);
        let d_plane = target.plane_mut(0).unwrap();
        for s_plane in source {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct].iter_mut().zip(s_plane) {
                *d += volume * vol_adj * s;
            }
        }
    } else {
        for (d_plane, s_plane) in target.iter_planes_mut().zip(source[..].iter()) {
            for (d, s) in d_plane[dest_pos..dest_pos + mix_ct].iter_mut().zip(s_plane) {
                *d += volume * (*s);
            }
        }
    }

    mix_ct
}

#[inline]
pub(crate) fn copy_into_resampler(
    source: &GenericAudioBufferRef<'_>,
    target: &mut AudioBuffer<f32>,
    source_pos: usize,
    dest_pos: usize,
    len: usize,
) -> usize {
    match source {
        GenericAudioBufferRef::U8(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::U16(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::U24(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::U32(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::S8(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::S16(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::S24(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::S32(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::F32(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
        GenericAudioBufferRef::F64(v) => copy_symph_buffer(v, target, source_pos, dest_pos, len),
    }
}

#[inline]
fn copy_symph_buffer<S>(
    source: &AudioBuffer<S>,
    target: &mut AudioBuffer<f32>,
    source_pos: usize,
    dest_pos: usize,
    len: usize,
) -> usize
where
    S: Sample + IntoSample<f32>,
{
    for (d_plane, s_plane) in target.iter_planes_mut().zip(source.iter_planes()) {
        for (d, s) in d_plane[dest_pos..dest_pos + len]
            .iter_mut()
            .zip(s_plane[source_pos..source_pos + len].iter())
        {
            *d = (*s).into_sample();
        }
    }

    len
}

// Local patch: Opus passthrough of packets too large for the output slot.
#[cfg(all(test, feature = "cached"))]
mod passthrough_tests {
    use super::*;
    use crate::{
        input::{
            cached::Compressed,
            codecs::{get_codec_registry, get_probe},
            Input,
            LiveInput,
            RawAdapter,
        },
        test_utils,
    };
    use opus2::Bitrate;
    use std::io::Cursor;
    use symphonia::core::audio::layouts::CHANNEL_LAYOUT_STEREO;
    use tokio::runtime::Runtime;

    /// Smaller than any Opus packet of the test input.
    const TINY_SLOT: usize = 2;

    fn opus_input() -> Parsed {
        let rt = Runtime::new().unwrap();
        let floats = test_utils::make_sine(6 * STEREO_FRAME_SIZE, true);
        let input: Input = RawAdapter::new(Cursor::new(floats), 48_000, 2).into();
        let mut src = rt.block_on(async move {
            Compressed::new(input, Bitrate::Bits(128_000))
                .await
                .expect("These parameters are well-defined.")
        });
        src.raw.load_all();

        match Input::from(src) {
            Input::Live(live, _) => match live.promote(get_codec_registry(), get_probe()) {
                Ok(LiveInput::Parsed(p)) => p,
                _ => panic!("test input failed to parse"),
            },
            Input::Lazy(_) => panic!("test input is not live"),
        }
    }

    #[test]
    fn oversized_20ms_packet_is_decoded_not_passed_through() {
        let mut input = opus_input();
        let mut state = DecodeState::default();
        let mut mix = AudioBuffer::<f32>::new(
            AudioSpec::new(SAMPLE_RATE_RAW as u32, CHANNEL_LAYOUT_STEREO),
            MONO_FRAME_SIZE,
        );
        mix.render_silence(Some(MONO_FRAME_SIZE));
        let mut scratch = AudioBuffer::<f32>::new(
            AudioSpec::new(SAMPLE_RATE_RAW as u32, CHANNEL_LAYOUT_STEREO),
            MONO_FRAME_SIZE,
        );
        let mut slot = [0u8; TINY_SLOT];

        let (mix_type, status) = mix_symph_indiv(
            &mut mix,
            &mut scratch,
            &mut input,
            &mut state,
            1.0,
            Some(&mut slot[..]),
        );

        assert!(matches!(status, MixStatus::Live));
        assert!(matches!(mix_type, MixType::MixedPcm(_)));
        assert!(state.passthrough == Passthrough::Block);
    }
}

// Local patch: resampling of inputs that used to panic the mixing thread.
#[cfg(test)]
mod resample_tests {
    use super::*;
    use crate::input::{
        codecs::{get_codec_registry, get_probe},
        Input,
        LiveInput,
    };
    use symphonia::core::{
        audio::layouts::CHANNEL_LAYOUT_STEREO,
        codecs::{
            audio::{AudioCodecParameters, AudioDecoder, FinalizeResult},
            CodecInfo,
        },
        packet::PacketRef,
    };

    const FRAMES_TO_MIX: usize = 5;
    const FLAKY_INPUT_SECONDS: usize = 10;

    /// Builds a 16-bit WAVE_FORMAT_EXTENSIBLE file holding a quiet ramp.
    fn wav_bytes(rate: u32, chans: u16, frames: usize) -> Vec<u8> {
        const PCM_SUBFORMAT: [u8; 16] = [
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xAA, 0x00, 0x38,
            0x9B, 0x71,
        ];
        let block_align = chans * 2;
        let data_len = (frames * usize::from(block_align)) as u32;
        let channel_mask = (1u32 << chans) - 1;

        let mut out = Vec::new();
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&(4 + 8 + 40 + 8 + data_len).to_le_bytes());
        out.extend_from_slice(b"WAVEfmt ");
        out.extend_from_slice(&40u32.to_le_bytes());
        out.extend_from_slice(&0xFFFEu16.to_le_bytes());
        out.extend_from_slice(&chans.to_le_bytes());
        out.extend_from_slice(&rate.to_le_bytes());
        out.extend_from_slice(&(rate * u32::from(block_align)).to_le_bytes());
        out.extend_from_slice(&block_align.to_le_bytes());
        out.extend_from_slice(&16u16.to_le_bytes());
        out.extend_from_slice(&22u16.to_le_bytes());
        out.extend_from_slice(&16u16.to_le_bytes());
        out.extend_from_slice(&channel_mask.to_le_bytes());
        out.extend_from_slice(&PCM_SUBFORMAT);
        out.extend_from_slice(b"data");
        out.extend_from_slice(&data_len.to_le_bytes());
        for i in 0..frames * usize::from(chans) {
            out.extend_from_slice(&((i % 256) as i16).to_le_bytes());
        }
        out
    }

    fn parsed(bytes: Vec<u8>) -> Parsed {
        let input: Input = bytes.into();
        match input {
            Input::Live(live, _) => match live.promote(get_codec_registry(), get_probe()) {
                Ok(LiveInput::Parsed(p)) => p,
                _ => panic!("test input failed to parse"),
            },
            Input::Lazy(_) => panic!("test input is not live"),
        }
    }

    fn stereo_buffer() -> AudioBuffer<f32> {
        AudioBuffer::<f32>::new(
            AudioSpec::new(SAMPLE_RATE_RAW as u32, CHANNEL_LAYOUT_STEREO),
            MONO_FRAME_SIZE,
        )
    }

    fn assert_mixes_full_frames(rate: u32, chans: u16) {
        let mut input = parsed(wav_bytes(rate, chans, rate as usize));
        let mut state = DecodeState::default();
        let mut mix = stereo_buffer();
        let mut scratch = stereo_buffer();

        for _ in 0..FRAMES_TO_MIX {
            mix.clear();
            mix.render_silence(Some(MONO_FRAME_SIZE));
            let (mix_type, status) =
                mix_symph_indiv(&mut mix, &mut scratch, &mut input, &mut state, 1.0, None);

            assert!(matches!(status, MixStatus::Live));
            assert_eq!(mix_type, MixType::MixedPcm(MONO_FRAME_SIZE));
        }
    }

    /// Wraps a decoder, failing with `DecodeError` the packets `fail` picks (by index).
    struct FlakyDecoder {
        inner: Box<dyn AudioDecoder>,
        fail: fn(usize) -> bool,
        calls: usize,
    }

    impl AudioDecoder for FlakyDecoder {
        fn reset(&mut self) {
            self.inner.reset();
        }

        fn codec_info(&self) -> &CodecInfo {
            self.inner.codec_info()
        }

        fn codec_params(&self) -> &AudioCodecParameters {
            self.inner.codec_params()
        }

        fn decode_ref(
            &mut self,
            packet: &PacketRef<'_>,
        ) -> StdResult<GenericAudioBufferRef<'_>, SymphoniaError> {
            let call = self.calls;
            self.calls += 1;
            if (self.fail)(call) {
                Err(SymphoniaError::DecodeError("bad packet for the test"))
            } else {
                self.inner.decode_ref(packet)
            }
        }

        fn finalize(&mut self) -> FinalizeResult {
            self.inner.finalize()
        }

        fn last_decoded(&self) -> GenericAudioBufferRef<'_> {
            self.inner.last_decoded()
        }
    }

    fn flaky_input(fail: fn(usize) -> bool) -> Parsed {
        // Long enough to hold more packets than the error limit.
        let input = parsed(wav_bytes(
            SAMPLE_RATE_RAW as u32,
            2,
            FLAKY_INPUT_SECONDS * SAMPLE_RATE_RAW,
        ));
        Parsed {
            decoder: Box::new(FlakyDecoder {
                inner: input.decoder,
                fail,
                calls: 0,
            }),
            ..input
        }
    }

    // Local patch: a packet which fails to decode is skipped, not the end of the track.
    #[test]
    fn alternating_decode_errors_keep_the_track_live() {
        let mut input = flaky_input(|call| call % 2 == 0);
        let mut state = DecodeState::default();
        let mut mix = stereo_buffer();
        let mut scratch = stereo_buffer();

        for _ in 0..FRAMES_TO_MIX {
            mix.clear();
            mix.render_silence(Some(MONO_FRAME_SIZE));
            let (mix_type, status) =
                mix_symph_indiv(&mut mix, &mut scratch, &mut input, &mut state, 1.0, None);

            assert!(matches!(status, MixStatus::Live));
            assert_eq!(mix_type, MixType::MixedPcm(MONO_FRAME_SIZE));
        }
    }

    // Local patch: too many bad packets in a row end the track, within one call.
    #[test]
    fn consecutive_decode_errors_end_the_track() {
        let mut input = flaky_input(|_| true);
        let mut state = DecodeState::default();
        let mut mix = stereo_buffer();
        let mut scratch = stereo_buffer();
        mix.render_silence(Some(MONO_FRAME_SIZE));

        let (_, status) =
            mix_symph_indiv(&mut mix, &mut scratch, &mut input, &mut state, 1.0, None);

        assert!(matches!(
            status,
            MixStatus::Errored(SymphoniaError::DecodeError(_))
        ));
        assert_eq!(state.decode_errors, MAX_CONSECUTIVE_DECODE_ERRORS);
    }

    #[test]
    fn resamples_more_than_two_channels() {
        assert_mixes_full_frames(44_100, 6);
    }

    #[test]
    fn resamples_above_96khz() {
        assert_mixes_full_frames(192_000, 2);
    }

    #[test]
    fn resampled_chunk_is_cut_at_end_of_frame() {
        const DEST_POS: usize = 600;

        let mut mix = stereo_buffer();
        mix.render_silence(Some(MONO_FRAME_SIZE));
        let chunk = vec![vec![1.0f32; RESAMPLE_OUTPUT_FRAME_SIZE]; 2];

        let mixed = mix_resampled(&chunk, &mut mix, DEST_POS, 1.0);

        assert_eq!(mixed, MONO_FRAME_SIZE - DEST_POS);
    }

    #[test]
    fn reset_keeps_resampler() {
        let mut state = DecodeState {
            resampler: Some(ResampleState::new(44_100, 2).unwrap()),
            ..Default::default()
        };
        state.inner_pos = 1;

        state.reset();

        assert_eq!(state.inner_pos, 0);
        assert!(state.resampler.is_some());
    }
}
