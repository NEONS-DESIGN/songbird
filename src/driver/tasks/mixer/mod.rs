pub mod mix_logic;
mod pool;
mod result;
pub mod state;
pub mod track;
mod util;

use pool::*;
use result::*;
use state::*;
pub use track::*;

use super::{
    disposal::DisposalThread,
    error::{Error, Recipient, Result},
    message::*,
    write_dave_session,
};
use crate::{
    constants::*,
    driver::{dave_stats::FrameOutcome, CryptoMode, MixMode},
    events::EventStore,
    input::{Input, Parsed},
    tracks::{Action, LoopState, PlayError, PlayMode, TrackCommand, TrackHandle, TrackState, View},
    Config,
};
use davey::{errors::EncryptError, Codec, DaveSession, MediaType};
use discortp::{
    discord::MutableKeepalivePacket,
    rtp::{MutableRtpPacket, RtpPacket},
    MutablePacket,
};
use flume::{Receiver, SendError, Sender, TryRecvError};
use opus2::{Application as CodingMode, Bitrate, Encoder as OpusEncoder, SoftClip};
use rand::random;
use rubato::Resampler;
use std::{
    collections::VecDeque,
    fmt::Debug,
    io::Write,
    result::Result as StdResult,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use symphonia::core::{
    audio::{layouts::CHANNEL_LAYOUT_STEREO, Audio, AudioBuffer, AudioSpec},
    formats::SeekTo,
    units::Time,
};
use tokio::runtime::Handle;
use tracing::{error, info, trace, warn};
use uuid::Uuid;

#[cfg(test)]
use crate::driver::test_config::{OutputMessage, OutputMode};
#[cfg(test)]
use discortp::Packet as _;

/// Local patch: how many ended tracks the mixer remembers for a recovering event task.
/// Only tracks which ended while the event task's track list was out of step are fired
/// from these, which takes far fewer than this between two resynchronisations.
const ENDED_TRACKS_KEPT: usize = 16;

pub struct Mixer {
    pub bitrate: Bitrate,
    pub config: Arc<Config>,
    pub conn_active: Option<MixerConnection>,
    pub deadline: Instant,
    pub disposer: DisposalThread,
    pub encoder: OpusEncoder,
    pub interconnect: Interconnect,
    pub mix_rx: Receiver<MixerMessage>,
    pub muted: bool,
    // pub packet: [u8; VOICE_PACKET_MAX],
    pub prevent_events: bool,
    pub silence_frames: u8,
    pub soft_clip: SoftClip,
    thread_pool: BlockyTaskPool,
    pub ws: Option<Sender<WsMessage>>,

    pub keepalive_deadline: Instant,
    pub keepalive_packet: [u8; MutableKeepalivePacket::minimum_packet_size()],

    pub tracks: Vec<InternalTrack>,
    track_handles: Vec<TrackHandle>,

    sample_buffer: Vec<f32>,
    symph_mix: AudioBuffer<f32>,
    resample_scratch: AudioBuffer<f32>,

    /// Local patch: reused output buffer for DAVE encryption (avoids a per-frame allocation).
    dave_buffer: Vec<u8>,
    /// Local patch: consecutive DAVE encryption failures, so only the first one is warned about.
    dave_encrypt_failures: u32,
    /// Local patch: handlers of tracks added while the event task was dead, by track, for
    /// `rebuild_tracks` to hand to the restarted task.
    unsent_track_events: Vec<(Uuid, EventStore)>,
    // Local patch: the last tracks removed once they ended, for an event task whose track
    // list was out of step when they ended (`EventMessage::Resync`).
    ended_tracks: VecDeque<EndedTrack>,

    #[cfg(test)]
    pub remaining_loops: Option<u64>,

    #[cfg(test)]
    raw_msg: Option<OutputMessage>,
}

// Local patch: a culled mixer is dropped on the live worker thread. Its remaining tracks go to
// the disposal thread so that their (possibly blocking) drops cannot stall the other mixers.
impl Drop for Mixer {
    fn drop(&mut self) {
        self.dispose_all_tracks();
    }
}

/// Local patch: bytes to keep free after an Opus frame for DAVE, given its protocol version.
fn dave_overhead(dave_version: u16) -> usize {
    if dave_version == 0 {
        0
    } else {
        DAVE_MAX_FRAME_OVERHEAD
    }
}

/// Local patch: count a DAVE encryption failure, warning only on the first one of a run.
fn note_dave_encrypt_failure(failures: &mut u32, reason: &dyn Debug) {
    *failures = failures.saturating_add(1);
    if *failures == 1 {
        warn!(error = ?reason, "DAVE encryption failed, withholding frames until it recovers");
    } else {
        trace!(error = ?reason, failures = *failures, "DAVE encryption failed, frame withheld");
    }
}

fn new_encoder(bitrate: Bitrate, mix_mode: MixMode) -> Result<OpusEncoder> {
    let mut encoder = OpusEncoder::new(SAMPLE_RATE, mix_mode.to_opus(), CodingMode::Audio)?;
    encoder.set_bitrate(bitrate)?;

    Ok(encoder)
}

impl Mixer {
    #[must_use]
    pub fn new(
        mix_rx: Receiver<MixerMessage>,
        async_handle: Handle,
        interconnect: Interconnect,
        config: Config,
    ) -> Self {
        let bitrate = DEFAULT_BITRATE;
        let encoder = new_encoder(bitrate, config.mix_mode)
            .expect("Failed to create encoder in mixing thread with known-good values.");
        let soft_clip = SoftClip::new(config.mix_mode.to_opus());

        let keepalive_packet = [0u8; MutableKeepalivePacket::minimum_packet_size()];

        let tracks = Vec::with_capacity(usize::from(1.max(config.preallocated_tracks)));
        let track_handles = Vec::with_capacity(usize::from(1.max(config.preallocated_tracks)));

        let thread_pool = BlockyTaskPool::new(async_handle);

        let symph_layout = config.mix_mode.symph_layout();

        let disposer = config.disposer.clone().unwrap_or_default();
        let config = config.into();

        let symph_mix = AudioBuffer::<f32>::new(
            symphonia::core::audio::AudioSpec::new(SAMPLE_RATE_RAW as u32, symph_layout),
            MONO_FRAME_SIZE,
        );
        let sample_buffer = vec![0.0; MONO_FRAME_SIZE * symph_mix.spec().channels().count()];
        let resample_scratch = AudioBuffer::<f32>::new(
            AudioSpec::new(SAMPLE_RATE_RAW as u32, CHANNEL_LAYOUT_STEREO),
            MONO_FRAME_SIZE,
        );

        let deadline = Instant::now();

        Self {
            bitrate,
            config,
            conn_active: None,
            deadline,
            disposer,
            encoder,
            interconnect,
            mix_rx,
            muted: false,
            prevent_events: false,
            silence_frames: 0,
            soft_clip,
            thread_pool,
            ws: None,

            keepalive_deadline: deadline,
            keepalive_packet,

            tracks,
            track_handles,

            sample_buffer,
            symph_mix,
            resample_scratch,

            dave_buffer: Vec::with_capacity(VOICE_PACKET_MAX),
            dave_encrypt_failures: 0,
            unsent_track_events: Vec::new(),
            ended_tracks: VecDeque::with_capacity(ENDED_TRACKS_KEPT),

            #[cfg(test)]
            remaining_loops: None,
            #[cfg(test)]
            raw_msg: None,
        }
    }

    fn set_bitrate(&mut self, bitrate: Bitrate) -> Result<()> {
        self.encoder.set_bitrate(bitrate).map_err(Into::into)
    }

    pub(crate) fn do_rebuilds(
        &mut self,
        event_failure: bool,
        conn_failure: bool,
    ) -> StdResult<(), SendError<CoreMessage>> {
        // event failure? rebuild interconnect.
        // ws or udp failure? full connect
        // (soft reconnect is covered by the ws task.)
        //
        // in both cases, send failure is fatal,
        // but will only occur on disconnect.
        if event_failure {
            self.rebuild_interconnect()?;
        }

        if conn_failure {
            self.full_reconnect_gateway()?;
        }

        Ok(())
    }

    pub(crate) fn rebuild_interconnect(&mut self) -> StdResult<(), SendError<CoreMessage>> {
        self.prevent_events = true;
        self.interconnect
            .core
            .send(CoreMessage::RebuildInterconnect)
    }

    pub(crate) fn full_reconnect_gateway(&mut self) -> StdResult<(), SendError<CoreMessage>> {
        self.conn_active = None;
        self.interconnect.core.send(CoreMessage::FullReconnect)
    }

    #[inline]
    pub(crate) fn handle_message(
        &mut self,
        msg: MixerMessage,
        packet: &mut [u8],
    ) -> (bool, bool, bool) {
        let mut events_failure = false;
        let mut conn_failure = false;
        let mut should_exit = false;

        let error = match msg {
            MixerMessage::AddTrack(t) => self.add_track(*t),
            MixerMessage::SetTrack(t) => {
                // Local patch: hand replaced tracks to the disposal thread, as is done when a
                // track ends. Dropping an input may block (e.g. a child process being killed
                // and waited on), which must not happen on the mixing thread.
                self.dispose_all_tracks();

                let mut out = self.fire_event(EventMessage::RemoveAllTracks);

                if let Some(t) = t {
                    // Do this unconditionally: this affects local state infallibly,
                    // with the event installation being the remote part.
                    if let Err(e) = self.add_track(*t) {
                        out = Err(e);
                    }
                }

                out
            },
            MixerMessage::SetBitrate(b) => {
                self.bitrate = b;
                if let Err(e) = self.set_bitrate(b) {
                    error!("Failed to update bitrate {:?}", e);
                }
                Ok(())
            },
            MixerMessage::SetMute(m) => {
                self.muted = m;
                Ok(())
            },
            MixerMessage::SetConn(conn, ssrc) => {
                self.conn_active = Some(conn);
                let mut rtp = MutableRtpPacket::new(packet).expect(
                    "Too few bytes in self.packet for RTP header.\
                        (Blame: VOICE_PACKET_MAX?)",
                );
                rtp.set_ssrc(ssrc);
                rtp.set_sequence(random::<u16>().into());
                rtp.set_timestamp(random::<u32>().into());
                self.deadline = Instant::now();

                self.update_keepalive(ssrc);
                Ok(())
            },
            MixerMessage::DropConn => {
                self.conn_active = None;
                Ok(())
            },
            MixerMessage::ReplaceInterconnect(i) => {
                self.prevent_events = false;

                if let Some(ws) = &self.ws {
                    conn_failure |= ws.send(WsMessage::ReplaceInterconnect(i.clone())).is_err();
                }

                #[cfg(feature = "receive")]
                if let Some(conn) = &self.conn_active {
                    conn_failure |= conn
                        .udp_rx
                        .send(UdpRxMessage::ReplaceInterconnect(i.clone()))
                        .is_err();
                }

                self.interconnect = i;

                self.rebuild_tracks()
            },
            // Local patch: the event task recovered from a panic. While events are prevented
            // a new event task is on its way, and the list goes to it instead.
            MixerMessage::ResyncEvents if self.prevent_events => Ok(()),
            MixerMessage::ResyncEvents => self.rebuild_tracks(),
            MixerMessage::SetConfig(new_config) => {
                if new_config.mix_mode != self.config.mix_mode {
                    self.soft_clip = SoftClip::new(new_config.mix_mode.to_opus());
                    if let Ok(enc) = new_encoder(self.bitrate, new_config.mix_mode) {
                        self.encoder = enc;
                    } else {
                        self.bitrate = DEFAULT_BITRATE;
                        self.encoder = new_encoder(self.bitrate, new_config.mix_mode)
                            .expect("Failed fallback rebuild of OpusEncoder with safe inputs.");
                    }

                    let sl = new_config.mix_mode.symph_layout();
                    self.symph_mix = AudioBuffer::<f32>::new(
                        AudioSpec::new(SAMPLE_RATE_RAW as u32, sl),
                        MONO_FRAME_SIZE,
                    );
                    self.sample_buffer =
                        vec![0.0; MONO_FRAME_SIZE * self.symph_mix.spec().channels().count()];
                }

                self.config = Arc::new(
                    #[cfg(feature = "receive")]
                    new_config.clone(),
                    #[cfg(not(feature = "receive"))]
                    new_config,
                );

                let preallocated_tracks = usize::from(self.config.preallocated_tracks);
                if self.tracks.capacity() < preallocated_tracks {
                    self.tracks.reserve(preallocated_tracks - self.tracks.len());
                }

                #[cfg(feature = "receive")]
                if let Some(conn) = &self.conn_active {
                    if let crate::driver::DecodeMode::Decode(decode_config) = new_config.decode_mode
                    {
                        let msg = UdpRxMessage::SetConfig(decode_config);
                        conn_failure |= conn.udp_rx.send(msg).is_err();
                    }
                }

                Ok(())
            },
            MixerMessage::RebuildEncoder => match new_encoder(self.bitrate, self.config.mix_mode) {
                Ok(encoder) => {
                    self.encoder = encoder;
                    Ok(())
                },
                Err(e) => {
                    error!("Failed to rebuild encoder. Resetting bitrate. {:?}", e);
                    self.bitrate = DEFAULT_BITRATE;
                    self.encoder = new_encoder(self.bitrate, self.config.mix_mode)
                        .expect("Failed fallback rebuild of OpusEncoder with safe inputs.");
                    Ok(())
                },
            },
            MixerMessage::Ws(new_ws_handle) => {
                self.ws = new_ws_handle;
                if let Err(e) = self.send_gateway_speaking() {
                    conn_failure |= e.should_trigger_connect();
                }
                Ok(())
            },
            MixerMessage::Poison => {
                should_exit = true;
                Ok(())
            },
        };

        if let Err(e) = error {
            events_failure |= e.should_trigger_interconnect_rebuild();
            conn_failure |= e.should_trigger_connect();
        }

        (events_failure, conn_failure, should_exit)
    }

    pub(crate) fn update_keepalive(&mut self, ssrc: u32) {
        let mut ka = MutableKeepalivePacket::new(&mut self.keepalive_packet[..])
            .expect("FATAL: Insufficient bytes given to keepalive packet.");
        ka.set_ssrc(ssrc);
        self.keepalive_deadline = self.deadline + UDP_KEEPALIVE_GAP;
    }

    /// Local patch: move every track and handle to the disposal thread.
    fn dispose_all_tracks(&mut self) {
        for track in self.tracks.drain(..) {
            self.disposer
                .dispose(DisposalMessage::Track(Box::new(track)));
        }

        for handle in self.track_handles.drain(..) {
            self.disposer.dispose(DisposalMessage::Handle(handle));
        }
    }

    #[inline]
    pub(crate) fn fire_event(&self, event: EventMessage) -> Result<()> {
        // As this task is responsible for noticing the potential death of an event context,
        // it's responsible for not forcibly recreating said context repeatedly.
        if !self.prevent_events {
            self.interconnect.events.send(event)?;
        }

        Ok(())
    }

    #[inline]
    pub fn add_track(&mut self, track: TrackContext) -> Result<()> {
        let (track, evts, state, handle) = InternalTrack::decompose_track(track);
        self.tracks.push(track);
        self.track_handles.push(handle.clone());
        // Local patch: if the event task is dead, keep the track's handlers for the restarted
        // task instead of dropping them with the message.
        let sent = self
            .interconnect
            .events
            .send(EventMessage::AddTrack(evts, state, handle));
        if let Err(SendError(EventMessage::AddTrack(evts, _, handle))) = sent {
            self.unsent_track_events.push((handle.uuid(), evts));
            return Err(Error::InterconnectFailure(Recipient::Event));
        }

        Ok(())
    }

    // rebuilds the event thread's view of each track, in event of a full rebuild.
    //
    // Local patch: the whole list goes in one message (`EventMessage::Resync`), with the
    // tracks which ended lately, so that the event task can fire the changes and the ends
    // it missed while its list was out of step.
    #[inline]
    fn rebuild_tracks(&mut self) -> Result<()> {
        let mut tracks = Vec::with_capacity(self.tracks.len());
        for (track, handle) in self.tracks.iter().zip(self.track_handles.iter()) {
            // Local patch: hand over the handlers of a track added while the event task was
            // dead. The handlers of tracks it already had are kept by the event task itself.
            let evts = self
                .unsent_track_events
                .iter()
                .position(|(id, _)| *id == handle.uuid())
                .map(|at| self.unsent_track_events.swap_remove(at).1)
                .unwrap_or_default();
            tracks.push((evts, track.state(), handle.clone()));
        }

        // Local patch: what is left belongs to tracks which have since been removed: their
        // handlers go with their end, if it is remembered.
        for (id, evts) in self.unsent_track_events.drain(..) {
            if let Some(ended) = self.ended_tracks.iter_mut().find(|e| e.handle.uuid() == id) {
                ended.store.get_or_insert(evts);
            }
        }
        let ended = self
            .ended_tracks
            .iter_mut()
            .map(|ended| EndedTrack {
                handle: ended.handle.clone(),
                state: ended.state.clone(),
                store: ended.store.take(),
            })
            .collect();

        match self
            .interconnect
            .events
            .send(EventMessage::Resync(tracks, ended))
        {
            Ok(()) => Ok(()),
            Err(SendError(msg)) => {
                // Keep the handlers for the next attempt.
                if let EventMessage::Resync(tracks, ended) = msg {
                    for (evts, _, handle) in tracks {
                        self.unsent_track_events.push((handle.uuid(), evts));
                    }
                    for sent in ended {
                        let Some(evts) = sent.store else { continue };
                        if let Some(kept) = self
                            .ended_tracks
                            .iter_mut()
                            .find(|e| e.handle.uuid() == sent.handle.uuid())
                        {
                            kept.store = Some(evts);
                        }
                    }
                }
                Err(Error::InterconnectFailure(Recipient::Event))
            },
        }
    }

    /// Local patch: remembers a track removed once it ended (`ended_tracks`).
    fn remember_ended(&mut self, handle: TrackHandle, state: TrackState) {
        if self.ended_tracks.len() == ENDED_TRACKS_KEPT {
            self.ended_tracks.pop_front();
        }
        self.ended_tracks.push_back(EndedTrack {
            handle,
            state,
            store: None,
        });
    }

    #[inline]
    pub(crate) fn audio_commands_events(&mut self) -> Result<()> {
        // Apply user commands.
        for (i, track) in self.tracks.iter_mut().enumerate() {
            // This causes fallible event system changes,
            // but if the event thread has died then we'll certainly
            // detect that on the tick later.
            // Changes to play state etc. MUST all be handled.
            let action = track.process_commands(i, &self.interconnect);

            if let Some(req) = action.seek_point {
                track.seek(
                    i,
                    req,
                    &self.interconnect,
                    &self.thread_pool,
                    &self.config,
                    self.prevent_events,
                );
            }

            if let Some(callback) = action.make_playable {
                if let Err(e) = track.get_or_ready_input(
                    i,
                    &self.interconnect,
                    &self.thread_pool,
                    &self.config,
                    self.prevent_events,
                    &self.disposer,
                ) {
                    track.callbacks.make_playable = Some(callback);
                    if let Some(fail) = e.as_user() {
                        track.playing = PlayMode::Errored(fail);
                    }
                    if let Some(req) = e.into_seek_request() {
                        track.seek(
                            i,
                            req,
                            &self.interconnect,
                            &self.thread_pool,
                            &self.config,
                            self.prevent_events,
                        );
                    }
                } else {
                    // Track is already ready: don't register callback and just act.
                    drop(callback.send(Ok(())));
                }
            }
        }

        let mut i = 0;
        while i < self.tracks.len() {
            let track = self
                .tracks
                .get_mut(i)
                .expect("Tried to remove an illegal track index.");

            if track.playing.is_done() {
                let p_state = track.playing.clone();
                let to_drop = self.tracks.swap_remove(i);
                // Local patch: kept in case the event task does not get the change below.
                let final_state = to_drop.state();
                self.disposer
                    .dispose(DisposalMessage::Track(Box::new(to_drop)));

                let to_drop = self.track_handles.swap_remove(i);
                self.remember_ended(to_drop.clone(), final_state);
                self.disposer.dispose(DisposalMessage::Handle(to_drop));

                self.fire_event(EventMessage::ChangeState(
                    i,
                    TrackStateChange::Mode(p_state),
                ))?;
            } else {
                i += 1;
            }
        }

        // Tick -- receive side also handles removals in same manner after it increments
        // times etc.
        self.fire_event(EventMessage::Tick)?;

        Ok(())
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn test_signal_empty_tick(&self) {
        match &self.config.override_connection {
            Some(OutputMode::Raw(tx)) =>
                drop(tx.send(crate::driver::test_config::TickMessage::NoEl)),
            Some(OutputMode::Rtp(tx)) =>
                drop(tx.send(crate::driver::test_config::TickMessage::NoEl)),
            None => {},
        }
    }

    pub fn crypto_mode(&self) -> CryptoMode {
        let mode = self.conn_active.as_ref().map(|v| v.crypto_state.kind());
        if cfg!(not(test)) {
            mode.expect("Shouldn't be mixing packets without access to a cipher + UDP dest.")
        } else {
            mode.unwrap_or_else(|| self.config.crypto_mode)
        }
    }

    #[inline]
    pub fn mix_and_build_packet(&mut self, packet: &mut [u8]) -> Result<usize> {
        // symph_mix is an `AudioBuffer` (planar format), we need to convert this
        // later into an interleaved `AudioBuffer` for libopus.
        self.symph_mix.clear();
        // Local patch: start every tick from silence. The buffer used to be zeroed only after
        // an unmuted mixed frame, so while muted (or on passthrough/silent ticks) the tracks
        // kept adding into stale samples and the first unmuted frame played their sum.
        self.symph_mix.render_silence(Some(MONO_FRAME_SIZE));
        // Local patch: `resample_scratch` is cleared by `mix_symph_indiv` before each use.

        // Walk over all the audio files, combining into one audio frame according
        // to volume, play state, etc.
        // Local patch: interleaving moved below, so it only runs for frames that get encoded.
        let mut mix_len = self.mix_tracks(packet);

        if self.muted {
            mix_len = MixType::MixedPcm(0);
        }

        // Explicit "Silence" frame handling: if there is no mixed data, we must send
        // ~5 frames of silence (unless another good audio frame appears) before we
        // stop sending RTP frames.
        if mix_len == MixType::MixedPcm(0) {
            if self.silence_frames > 0 {
                self.silence_frames -= 1;
                let mut rtp = MutableRtpPacket::new(packet).expect(
                    "FATAL: Too few bytes in self.packet for RTP header.\
                        (Blame: VOICE_PACKET_MAX?)",
                );

                let payload = rtp.payload_mut();
                let pre_len = self.crypto_mode().payload_prefix_len();

                payload[pre_len..pre_len + SILENT_FRAME.len()].copy_from_slice(&SILENT_FRAME[..]);

                mix_len = MixType::Passthrough(SILENT_FRAME.len());
            } else {
                // Per official guidelines, send 5x silence BEFORE we stop speaking.
                return Ok(0);
            }
        } else {
            self.silence_frames = 5;

            if let MixType::MixedPcm(n) = mix_len {
                // Local patch: interleave here instead of on every tick. Passthrough, silent and
                // muted ticks never read `sample_buffer`.
                // TODO: Is this correct? This was `copy_interleaved_typed` before
                self.symph_mix
                    .copy_to_slice_interleaved(&mut self.sample_buffer);

                if self.config.use_softclip {
                    self.soft_clip
                        .apply(&mut self.sample_buffer[..n * self.config.mix_mode.channels()]);
                }
            }
        }

        // For the benefit of test cases, send the raw un-RTP'd data.
        #[cfg(test)]
        let out = if let Some(OutputMode::Raw(_)) = &self.config.override_connection {
            // This case has been handled before buffer clearing above.
            let msg = match mix_len {
                MixType::Passthrough(len) if len == SILENT_FRAME.len() => OutputMessage::Silent,
                MixType::Passthrough(len) => {
                    let rtp = RtpPacket::new(packet).expect(
                        "FATAL: Too few bytes in self.packet for RTP header.\
                            (Blame: VOICE_PACKET_MAX?)",
                    );
                    let payload = rtp.payload();
                    let opus_frame =
                        (payload[self.crypto_mode().payload_prefix_len()..][..len]).to_vec();

                    OutputMessage::Passthrough(opus_frame)
                },
                MixType::MixedPcm(_) => OutputMessage::Mixed(
                    self.sample_buffer[..self.config.mix_mode.sample_count_in_frame()].to_vec(),
                ),
            };

            self.raw_msg = Some(msg);

            Ok(1)
        } else {
            self.prep_packet(mix_len, packet)
        };

        #[cfg(not(test))]
        let out = self.prep_packet(mix_len, packet);

        // Local patch: no trailing zeroing here; the next tick renders silence before mixing.

        out
    }

    #[inline]
    fn prep_packet(&mut self, mix_len: MixType, packet: &mut [u8]) -> Result<usize> {
        let send_buffer = &self.sample_buffer;

        let conn = self
            .conn_active
            .as_mut()
            .expect("Shouldn't be mixing packets without access to a cipher + UDP dest.");

        // Local patch: while DAVE is active and no key is available the frame is withheld
        // anyway, so decide that before spending time on the Opus encode.
        // The DAVE session is locked once per frame, from this check to the encryption below
        // (upstream locked it twice), so the key checked is the one used.
        let dave_version = conn.dave_protocol_version.load(Ordering::Relaxed);
        let mut dave_guard = if dave_version == 0 {
            None
        } else {
            Some(write_dave_session(&conn.dave_session).0)
        };
        if dave_guard
            .as_ref()
            .is_some_and(|session| !session.as_ref().is_some_and(DaveSession::can_encrypt))
        {
            drop(dave_guard);
            self.interconnect
                .dave_tx_stats
                .record(dave_version, FrameOutcome::Withheld);
            return Ok(0);
        }

        let mut rtp = MutableRtpPacket::new(packet).expect(
            "FATAL: Too few bytes in self.packet for RTP header.\
                (Blame: VOICE_PACKET_MAX?)",
        );

        let payload = rtp.payload_mut();
        let crypto_mode = conn.crypto_state.kind();
        let first_payload_byte = crypto_mode.payload_prefix_len();
        let total_payload_space = payload.len() - crypto_mode.payload_suffix_len();
        // Local patch: leave room for the DAVE overhead, so an encoded frame always fits
        // once end-to-end encrypted.
        let encode_space = total_payload_space - dave_overhead(dave_version);

        // If passthrough, Opus payload in place already.
        // Else encode into buffer with space for AEAD encryption headers.
        let mut payload_len = match mix_len {
            MixType::Passthrough(opus_len) => opus_len,
            MixType::MixedPcm(_samples) => self.encoder.encode_float(
                &send_buffer[..self.config.mix_mode.sample_count_in_frame()],
                &mut payload[first_payload_byte..encode_space],
            )?,
        };

        // While DAVE is active, a frame is only sent once it can be end-to-end encrypted:
        // receiving clients discard unencrypted frames, and the voice server should not get them.
        let outcome = if let Some(session) = dave_guard.as_mut() {
            // Local patch: encrypt into a reused buffer instead of a new Vec per frame, and
            // withhold (instead of panicking) if the result does not fit in the payload.
            let plain = &payload[first_payload_byte..first_payload_byte + payload_len];
            let result = match session.as_mut() {
                Some(dave_session) => dave_session.encrypt_into(
                    MediaType::AUDIO,
                    Codec::OPUS,
                    plain,
                    &mut self.dave_buffer,
                ),
                None => Err(EncryptError::NotReady),
            };

            match result {
                Ok(()) if first_payload_byte + self.dave_buffer.len() <= total_payload_space => {
                    payload_len = self.dave_buffer.len();
                    payload[first_payload_byte..first_payload_byte + payload_len]
                        .copy_from_slice(&self.dave_buffer);

                    if self.dave_encrypt_failures != 0 {
                        info!(
                            failed_frames = self.dave_encrypt_failures,
                            "DAVE encryption recovered"
                        );
                        self.dave_encrypt_failures = 0;
                    }
                    FrameOutcome::Encrypted
                },
                Ok(()) => {
                    note_dave_encrypt_failure(
                        &mut self.dave_encrypt_failures,
                        &"encrypted frame does not fit in the packet",
                    );
                    FrameOutcome::Withheld
                },
                // davey not ready to encrypt: same as having no key.
                Err(EncryptError::NotReady) => FrameOutcome::Withheld,
                Err(e) => {
                    // Dropping the frame keeps the call alive; a persistent failure shows
                    // up in the withheld frame count.
                    note_dave_encrypt_failure(&mut self.dave_encrypt_failures, &e);
                    FrameOutcome::Withheld
                },
            }
        } else {
            FrameOutcome::Plaintext
        };
        // Local patch: unlock before the transport encryption, which does not need it.
        drop(dave_guard);
        self.interconnect
            .dave_tx_stats
            .record(dave_version, outcome);

        if outcome == FrameOutcome::Withheld {
            return Ok(0);
        }

        let final_payload_size = conn
            .crypto_state
            .write_packet_nonce(&mut rtp, first_payload_byte + payload_len);

        // Packet encryption ignored in test modes.
        #[cfg(not(test))]
        let encrypt = true;
        #[cfg(test)]
        let encrypt = self.config.override_connection.is_none();

        if encrypt {
            conn.cipher
                .encrypt_pkt_in_place(&mut rtp, final_payload_size)?;
        }

        Ok(RtpPacket::minimum_packet_size() + final_payload_size)
    }

    #[inline]
    pub(crate) fn send_packet(&self, packet: &[u8]) -> Result<()> {
        #[cfg(test)]
        let send_status = if let Some(OutputMode::Raw(tx)) = &self.config.override_connection {
            // This case has been handled before buffer clearing in `mix_and_build_packet`.
            drop(tx.send(self.raw_msg.clone().unwrap().into()));

            Ok(())
        } else {
            self.send_packet_(packet)
        };

        #[cfg(not(test))]
        let send_status = self.send_packet_(packet);

        send_status.or_else(Error::disarm_would_block)?;

        Ok(())
    }

    #[inline]
    fn send_packet_(&self, packet: &[u8]) -> Result<()> {
        let conn = self
            .conn_active
            .as_ref()
            .expect("Shouldn't be mixing packets without access to a cipher + UDP dest.");

        #[cfg(test)]
        if let Some(OutputMode::Rtp(tx)) = &self.config.override_connection {
            // Test mode: send unencrypted (compressed) packets to local receiver.
            drop(tx.send(packet.to_vec().into()));
        } else {
            conn.udp_tx.send(packet)?;
        }

        #[cfg(not(test))]
        {
            // Normal operation: send encrypted payload to UDP Tx task.
            conn.udp_tx.send(packet)?;
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn check_and_send_keepalive(&mut self, now: Option<Instant>) -> Result<()> {
        if let Some(conn) = self.conn_active.as_mut() {
            let now = now.unwrap_or_else(Instant::now);
            if now >= self.keepalive_deadline {
                conn.udp_tx.send(&self.keepalive_packet)?;
                self.keepalive_deadline += UDP_KEEPALIVE_GAP;
            }
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn send_gateway_speaking(&self) -> Result<()> {
        if let Some(ws) = &self.ws {
            ws.send(WsMessage::Speaking(true))?;
        }

        Ok(())
    }

    #[inline]
    pub(crate) fn send_gateway_not_speaking(&self) {
        if let Some(ws) = &self.ws {
            // NOTE: this explicit `drop` should prevent a catastrophic thread pileup.
            // A full reconnect might cause an inner closed connection.
            // It's safer to leave the central task to clean this up and
            // pass the mixer a new channel.
            drop(ws.send(WsMessage::Speaking(false)));
        }
    }

    #[inline]
    fn mix_tracks(&mut self, packet: &mut [u8]) -> MixType {
        // Get a slice of bytes to write in data for Opus packet passthrough.
        let mut rtp = MutableRtpPacket::new(packet).expect(
            "FATAL: Too few bytes in self.packet for RTP header.\
                (Blame: VOICE_PACKET_MAX?)",
        );
        let payload = rtp.payload_mut();
        // Local patch: the passthrough slot must end before the space needed by transport
        // encryption (tag + nonce) and DAVE. Without this, a near-maximum Opus packet passed
        // the size check and later overran the payload in `write_packet_nonce`.
        let crypto_mode = self.crypto_mode();
        let dave_version = self
            .conn_active
            .as_ref()
            .map_or(0, |conn| conn.dave_protocol_version.load(Ordering::Relaxed));
        let opus_end = payload
            .len()
            .saturating_sub(crypto_mode.payload_suffix_len() + dave_overhead(dave_version));
        let opus_frame = &mut payload[crypto_mode.payload_prefix_len()..opus_end];

        // Opus frame passthrough.
        // This requires that we have only one PLAYING track, who has volume 1.0, and an
        // Opus codec type (verified later in mix_symph_indiv).
        //
        // We *could* cache the number of live tracks separately, but that makes this
        // quite fragile given all the ways a user can alter the PlayMode.
        let mut num_live = 0;
        let mut last_live_vol = 1.0;
        for track in &self.tracks {
            if track.playing.is_playing() {
                num_live += 1;
                last_live_vol = track.volume;
            }
        }
        let do_passthrough = num_live == 1 && (last_live_vol - 1.0).abs() < f32::EPSILON;

        let mut len = 0;
        for (i, track) in self.tracks.iter_mut().enumerate() {
            let vol = track.volume;

            // This specifically tries to get tracks who are "preparing",
            // so that event handlers and the like can all be fired without
            // the track being in a `Play` state.
            if !track.should_check_input() {
                continue;
            }

            let should_play = track.playing.is_playing();

            let input = track.get_or_ready_input(
                i,
                &self.interconnect,
                &self.thread_pool,
                &self.config,
                self.prevent_events,
                &self.disposer,
            );

            let (input, mix_state) = match input {
                Ok(i) => i,
                Err(InputReadyingError::Waiting) => continue,
                Err(InputReadyingError::NeedsSeek(req)) => {
                    track.seek(
                        i,
                        req,
                        &self.interconnect,
                        &self.thread_pool,
                        &self.config,
                        self.prevent_events,
                    );
                    continue;
                },
                // TODO: allow for retry in given time.
                Err(e) => {
                    if let Some(fail) = e.as_user() {
                        track.playing = PlayMode::Errored(fail);
                    }
                    continue;
                },
            };

            // Now that we have dealt with potential errors in preparing tracks,
            // only do any mixing if the track is to be played!
            if !should_play {
                continue;
            }

            let (mix_type, status) = mix_logic::mix_symph_indiv(
                &mut self.symph_mix,
                &mut self.resample_scratch,
                input,
                mix_state,
                vol,
                do_passthrough.then_some(&mut *opus_frame),
            );

            let return_here = if let MixType::MixedPcm(pcm_len) = mix_type {
                len = len.max(pcm_len);
                // Local patch: leaving passthrough must return to Inactive, so the decoder
                // is reset again on the next passthrough period instead of resuming later
                // with the history of packets decoded before it.
                mix_state.note_decoded();
                false
            } else {
                if mix_state.note_passthrough() {
                    input.decoder.reset();
                }
                true
            };

            // FIXME: allow Ended to trigger a seek/loop/revisit in the same mix cycle?
            // Would this be possible with special-casing to mark some inputs as fast
            // to recreate? Probably not doable in the general case.
            match status {
                MixStatus::Live => track.step_frame(),
                MixStatus::Errored(e) =>
                    track.playing = PlayMode::Errored(PlayError::Decode(e.into())),
                MixStatus::Ended if track.do_loop() => {
                    drop(self.track_handles[i].seek(Duration::default()));
                    if !self.prevent_events {
                        // position update is sent out later, when the seek concludes.
                        drop(self.interconnect.events.send(EventMessage::ChangeState(
                            i,
                            TrackStateChange::Loops(track.loops, false),
                        )));
                    }
                },
                MixStatus::Ended => {
                    track.end();
                },
            }

            // This needs to happen here due to borrow checker shenanigans.
            if return_here {
                return mix_type;
            }
        }

        MixType::MixedPcm(len)
    }
}

#[cfg(test)]
mod dave_tests {
    use super::*;
    use tokio::runtime::Runtime;

    fn mix_one_frame(dave_version: u16) -> (usize, crate::driver::DaveTxSnapshot) {
        let rt = Runtime::new().unwrap();
        let (mut mixer, _listeners) = Mixer::test_with_float(1, rt.handle().clone(), false);
        mixer
            .conn_active
            .as_ref()
            .unwrap()
            .dave_protocol_version
            .store(dave_version, Ordering::Relaxed);

        let mut packet = [0u8; VOICE_PACKET_MAX];
        let len = mixer.mix_and_build_packet(&mut packet).unwrap();

        (len, mixer.interconnect.dave_tx_stats.snapshot())
    }

    #[test]
    fn frame_without_dave_key_is_withheld() {
        // The mock connection's DAVE session has no group yet, so no key to encrypt with.
        let (len, stats) = mix_one_frame(davey::DAVE_PROTOCOL_VERSION);

        assert_eq!(len, 0);
        assert_eq!(stats.withheld_frames, 1);
        assert_eq!(stats.plaintext_frames, 0);
        assert_eq!(stats.encrypted_frames, 0);
    }

    // Local patch: a poisoned DAVE lock must not panic the mixer, and fails closed.
    #[test]
    fn poisoned_dave_lock_withholds_and_drops_session() {
        let rt = Runtime::new().unwrap();
        let (mut mixer, _listeners) = Mixer::test_with_float(1, rt.handle().clone(), false);
        let lock = mixer.conn_active.as_ref().unwrap().dave_session.clone();

        let poisoner = lock.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.write();
            panic!("poisoning the DAVE lock for the test");
        })
        .join();
        assert!(lock.is_poisoned());

        let mut packet = [0u8; VOICE_PACKET_MAX];
        let len = mixer.mix_and_build_packet(&mut packet).unwrap();

        assert_eq!(len, 0);
        assert_eq!(
            mixer.interconnect.dave_tx_stats.snapshot().withheld_frames,
            1
        );
        assert!(!lock.is_poisoned());
        assert!(lock.read().unwrap().is_none());

        // A session installed afterwards (as the WS task does) is kept by later frames.
        *lock.write().unwrap() =
            Some(DaveSession::new(std::num::NonZeroU16::new(1).unwrap(), 1, 1, None).unwrap());
        let len = mixer.mix_and_build_packet(&mut packet).unwrap();

        assert_eq!(len, 0);
        assert!(!lock.is_poisoned());
        assert!(lock.read().unwrap().is_some());
    }

    #[test]
    fn frame_without_dave_is_sent_unencrypted() {
        let (len, stats) = mix_one_frame(0);

        assert!(len > 0);
        assert_eq!(stats.plaintext_frames, 1);
        assert_eq!(stats.withheld_frames, 0);
    }
}

// Local patch: regression tests for the mix buffer state across ticks.
#[cfg(test)]
mod mix_buffer_tests {
    use super::*;
    use tokio::runtime::Runtime;

    fn tick(mixer: &mut Mixer) {
        let mut packet = [0u8; VOICE_PACKET_MAX];
        mixer.mix_and_build_packet(&mut packet).unwrap();
        mixer.audio_commands_events().unwrap();
    }

    #[test]
    fn unmuting_does_not_replay_muted_audio() {
        let rt = Runtime::new().unwrap();
        let (mut reference, _ref_listeners) = Mixer::test_with_float(1, rt.handle().clone(), false);
        let (mut muted, _muted_listeners) = Mixer::test_with_float(1, rt.handle().clone(), false);

        tick(&mut reference);
        tick(&mut reference);

        muted.muted = true;
        tick(&mut muted);
        muted.muted = false;
        tick(&mut muted);

        assert_eq!(muted.sample_buffer, reference.sample_buffer);
    }
}

// Local patch: the handlers of a track added while the event task is dead are not lost.
#[cfg(test)]
mod rebuild_tests {
    use super::*;
    use crate::{
        events::{Event, EventContext, EventData, EventHandler, TrackEvent},
        tracks::Track,
    };
    use async_trait::async_trait;
    use std::sync::atomic::AtomicUsize;
    use tokio::runtime::Runtime;

    struct Counter(Arc<AtomicUsize>);

    #[async_trait]
    impl EventHandler for Counter {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<crate::events::Event> {
            self.0.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    #[test]
    fn track_added_while_event_task_is_dead_keeps_its_handlers() {
        let rt = Runtime::new().unwrap();
        let (mut mixer, listeners) = Mixer::mock(rt.handle().clone(), false);
        drop(listeners.1);

        let calls = Arc::new(AtomicUsize::new(0));
        let input: Input = vec![0u8; 16].into();
        let mut track = Track::from(input);
        track.events.add_event(
            EventData::new(Event::Track(TrackEvent::End), Counter(calls.clone())),
            Duration::ZERO,
        );
        let (_handle, ctx) = track.into_context();
        assert!(mixer.add_track(ctx).is_err());

        // What the core does after the failed send: a new event task, then this message.
        let (events_tx, events_rx) = flume::unbounded();
        let mut interconnect = mixer.interconnect.clone();
        interconnect.events = events_tx;
        let mut packet = [0u8; VOICE_PACKET_MAX];
        mixer.handle_message(MixerMessage::ReplaceInterconnect(interconnect), &mut packet);

        let Ok(EventMessage::Resync(mut tracks, _)) = events_rx.try_recv() else {
            panic!("the track list was not resent");
        };
        let (mut store, _, _) = tracks.pop().expect("the track was not re-added");
        rt.block_on(store.process_untimed(
            Duration::ZERO,
            TrackEvent::End.into(),
            EventContext::Track(&[]),
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(mixer.unsent_track_events.is_empty());
    }
}

// Local patch: a track whose input preparation dies without a result errors out.
#[cfg(test)]
mod dropped_input_tests {
    use super::*;
    use crate::{
        input::{AudioStream, AudioStreamError, Compose},
        tracks::{ControlError, Track},
    };
    use symphonia::core::io::MediaSource;
    use tokio::runtime::Runtime;

    const MAX_TICKS: usize = 500;
    const TICK_WAIT: Duration = Duration::from_millis(10);

    struct PanickingCompose;

    #[async_trait::async_trait]
    impl Compose for PanickingCompose {
        fn create(&mut self) -> StdResult<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
            panic!("input creation panic for the test");
        }

        async fn create_async(
            &mut self,
        ) -> StdResult<AudioStream<Box<dyn MediaSource>>, AudioStreamError> {
            panic!("input creation panic for the test");
        }

        fn should_create_async(&self) -> bool {
            false
        }
    }

    #[test]
    fn panicking_input_creation_errors_the_track() {
        let rt = Runtime::new().unwrap();
        let (mut mixer, _listeners) = Mixer::mock(rt.handle().clone(), false);
        let (handle, ctx) = Track::from(Input::Lazy(Box::new(PanickingCompose))).into_context();
        mixer.add_track(ctx).unwrap();
        let callback = handle.make_playable();

        let mut packet = [0u8; VOICE_PACKET_MAX];
        for _ in 0..MAX_TICKS {
            mixer.audio_commands_events().unwrap();
            if mixer.tracks.is_empty() {
                break;
            }
            mixer.mix_and_build_packet(&mut packet).unwrap();
            std::thread::sleep(TICK_WAIT);
        }

        assert!(mixer.tracks.is_empty());
        assert!(matches!(
            callback.result(),
            Err(ControlError::Play(PlayError::Create(_)))
        ));
    }
}

// Local patch: an input left over by a failed seek is dropped on the disposal thread.
#[cfg(test)]
mod failed_seek_tests {
    use super::*;
    use crate::{
        input::{
            codecs::{get_codec_registry, get_probe},
            RawAdapter,
        },
        test_utils,
        tracks::Track,
    };
    use std::{
        io::{Cursor, Read, Seek, SeekFrom},
        sync::{atomic::AtomicBool, Mutex},
        thread::ThreadId,
    };
    use symphonia::core::io::MediaSource;
    use tokio::runtime::Runtime;

    const MAX_TICKS: usize = 500;
    const TICK_WAIT: Duration = Duration::from_millis(10);

    /// Fails every seek once `fail_seeks` is set, and records the thread it is dropped on.
    struct DropProbe {
        inner: Cursor<Vec<u8>>,
        fail_seeks: Arc<AtomicBool>,
        dropped_on: Arc<Mutex<Option<ThreadId>>>,
    }

    impl Read for DropProbe {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inner.read(buf)
        }
    }

    impl Seek for DropProbe {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            if self.fail_seeks.load(Ordering::Relaxed) {
                Err(std::io::ErrorKind::Other.into())
            } else {
                self.inner.seek(pos)
            }
        }
    }

    impl MediaSource for DropProbe {
        fn is_seekable(&self) -> bool {
            true
        }

        fn byte_len(&self) -> Option<u64> {
            None
        }
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            *self.dropped_on.lock().unwrap() = Some(std::thread::current().id());
        }
    }

    #[test]
    fn input_of_failed_seek_is_not_dropped_on_mixer_thread() {
        let rt = Runtime::new().unwrap();
        let (mut mixer, _listeners) = Mixer::mock(rt.handle().clone(), false);

        let fail_seeks = Arc::new(AtomicBool::new(false));
        let dropped_on = Arc::new(Mutex::new(None));
        let probe = DropProbe {
            inner: Cursor::new(test_utils::make_sine(10 * STEREO_FRAME_SIZE, true)),
            fail_seeks: fail_seeks.clone(),
            dropped_on: dropped_on.clone(),
        };
        let input: Input = RawAdapter::new(probe, 48_000, 2).into();
        let Input::Live(live, _) = input else {
            panic!("test input is not live");
        };
        let parsed = live.promote(get_codec_registry(), get_probe()).unwrap();
        fail_seeks.store(true, Ordering::Relaxed);

        let (handle, ctx) = Track::from(Input::Live(parsed, None)).into_context();
        mixer.add_track(ctx).unwrap();
        drop(handle.seek(Duration::from_millis(100)));

        let mut packet = [0u8; VOICE_PACKET_MAX];
        for _ in 0..MAX_TICKS {
            mixer.audio_commands_events().unwrap();
            if mixer.tracks.is_empty() && dropped_on.lock().unwrap().is_some() {
                break;
            }
            mixer.mix_and_build_packet(&mut packet).unwrap();
            std::thread::sleep(TICK_WAIT);
        }

        let dropped_on = *dropped_on.lock().unwrap();
        assert!(mixer.tracks.is_empty());
        assert!(dropped_on.is_some());
        assert_ne!(dropped_on, Some(std::thread::current().id()));
    }
}

// Local patch: seeking far beyond what symphonia can represent is rejected, not a panic.
#[cfg(test)]
mod seek_tests {
    use super::*;
    use crate::tracks::{ControlError, ReadyState};
    use tokio::runtime::Runtime;

    #[test]
    fn unrepresentable_seek_fails_on_callback() {
        let rt = Runtime::new().unwrap();
        let ((mut mixer, _listeners), handle) =
            Mixer::test_with_float_unending(rt.handle().clone(), false);

        let callback = handle.seek(Duration::MAX);
        mixer.audio_commands_events().unwrap();

        assert!(matches!(
            callback.result(),
            Err(ControlError::Play(PlayError::Seek(_)))
        ));
        assert_eq!(mixer.tracks[0].input.ready_state(), ReadyState::Playable);
    }
}

// Local patch: track events are not lost while the event task recovers from a panic or is
// restarted after it died.
#[cfg(test)]
mod event_task_recovery_tests {
    use super::*;
    use crate::{
        events::{Event, EventContext, EventData, EventHandler, TrackEvent},
        tracks::Track,
    };
    use async_trait::async_trait;
    use std::sync::atomic::AtomicUsize;
    use tokio::runtime::Runtime;

    /// Rounds of the simulated driver before a test gives up.
    const MAX_ROUNDS: usize = 500;
    /// Pause between rounds, for the event task to run.
    const ROUND_WAIT: Duration = Duration::from_millis(10);
    /// Rounds run after the event fired, to see that it does not fire again.
    const SETTLE_ROUNDS: usize = 20;
    /// A track index the event task does not have: handling it panics the event task.
    const ILLEGAL_INDEX: usize = 99;

    struct Counter(Arc<AtomicUsize>);

    #[async_trait]
    impl EventHandler for Counter {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
    }

    /// A mock mixer with a real event task, and the driver core's view of its interconnect.
    struct Harness {
        rt: Runtime,
        mixer: Mixer,
        core_rx: Receiver<CoreMessage>,
        core: Interconnect,
    }

    impl Harness {
        fn new() -> Self {
            let rt = Runtime::new().unwrap();
            let (mixer, listeners) = Mixer::mock(rt.handle().clone(), false);
            let (core_rx, event_rx) = (listeners.0, listeners.1);
            let shared = mixer.interconnect.global_events.clone();
            let mixer_tx = mixer.interconnect.mixer.downgrade();
            rt.spawn(super::super::events::runner(
                event_rx, shared, mixer_tx, false,
            ));
            let core = mixer.interconnect.clone();

            Self {
                rt,
                mixer,
                core_rx,
                core,
            }
        }

        /// Adds a track whose `End` handler counts into `calls`.
        fn add_counted_track(&mut self, calls: &Arc<AtomicUsize>) -> TrackHandle {
            let input: Input = vec![0u8; 16].into();
            let mut track = Track::from(input);
            track.events.add_event(
                EventData::new(Event::Track(TrackEvent::End), Counter(calls.clone())),
                Duration::ZERO,
            );
            let (handle, ctx) = track.into_context();
            // A failed send is recovered by the rebuild, as in the driver.
            drop(self.mixer.add_track(ctx));
            handle
        }

        /// Sends a message the event task cannot handle, so that it panics.
        fn break_event_task(&self) {
            drop(
                self.mixer
                    .interconnect
                    .events
                    .send(EventMessage::ChangeState(
                        ILLEGAL_INDEX,
                        TrackStateChange::Volume(1.0),
                    )),
            );
        }

        /// Plays the driver's core and scheduler: restarts the event task when asked to,
        /// hands the mixer its messages and runs its per-tick work, until `done` holds.
        fn drive_until(&mut self, rounds: usize, done: impl Fn() -> bool) -> bool {
            let _enter = self.rt.enter();
            let mut packet = [0u8; VOICE_PACKET_MAX];
            for _ in 0..rounds {
                if done() {
                    return true;
                }
                while let Ok(msg) = self.core_rx.try_recv() {
                    if matches!(msg, CoreMessage::RebuildInterconnect) {
                        self.core.restart_volatile_internals();
                    }
                }
                while let Ok(msg) = self.mixer.mix_rx.try_recv() {
                    let (events_failure, _, _) = self.mixer.handle_message(msg, &mut packet);
                    drop(self.mixer.do_rebuilds(events_failure, false));
                }
                let events_failure = self.mixer.audio_commands_events().is_err();
                drop(self.mixer.do_rebuilds(events_failure, false));
                std::thread::sleep(ROUND_WAIT);
            }
            done()
        }

        /// Stops the track and runs the mixer's per-tick work once, before it handles any
        /// message (such as a request to resend its list), so that the track has ended and
        /// been removed before the list is resent. Its end can then only come from the
        /// mixer's record of ended tracks (`EndedTrack`), not from the change of mode.
        fn stop_before_resync(&mut self, handle: &TrackHandle) {
            handle.stop().unwrap();
            let events_failure = self.mixer.audio_commands_events().is_err();
            drop(self.mixer.do_rebuilds(events_failure, false));

            assert!(self.mixer.tracks.is_empty(), "the stop was not handled");
            assert!(
                self.mixer
                    .ended_tracks
                    .iter()
                    .any(|ended| ended.handle.uuid() == handle.uuid()),
                "the ended track was not remembered"
            );
        }

        /// Runs the simulated driver until `calls` is 1, then a while longer, and returns
        /// the final count.
        fn end_count(&mut self, calls: &Arc<AtomicUsize>) -> usize {
            self.drive_until(MAX_ROUNDS, || calls.load(Ordering::SeqCst) >= 1);
            self.drive_until(SETTLE_ROUNDS, || false);
            calls.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn track_ended_after_event_task_panicked_fires_end() {
        let mut harness = Harness::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = harness.add_counted_track(&calls);
        harness.break_event_task();
        harness.stop_before_resync(&handle);

        assert_eq!(harness.end_count(&calls), 1);
    }

    #[test]
    fn track_added_behind_a_panicking_message_fires_end() {
        let mut harness = Harness::new();
        let calls = Arc::new(AtomicUsize::new(0));
        harness.break_event_task();
        let handle = harness.add_counted_track(&calls);
        harness.stop_before_resync(&handle);

        assert_eq!(harness.end_count(&calls), 1);
    }

    #[test]
    fn track_ended_while_event_task_restarts_fires_end() {
        let mut harness = Harness::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = harness.add_counted_track(&calls);
        // The task exits without a panic, so the driver restarts it.
        harness
            .mixer
            .interconnect
            .events
            .send(EventMessage::Poison)
            .unwrap();
        harness.stop_before_resync(&handle);

        assert_eq!(harness.end_count(&calls), 1);
    }
}
