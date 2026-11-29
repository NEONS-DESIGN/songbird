use crate::{
    constants::{
        MAX_CONSECUTIVE_DECODE_ERRORS,
        OPUS_PASSTHROUGH_STRIKE_LIMIT,
        RESAMPLE_OUTPUT_FRAME_SIZE,
        SAMPLE_RATE_RAW,
    },
    driver::tasks::message::*,
    input::{Compose, Input, LiveInput, Metadata, Parsed},
    tracks::{ReadyState, SeekRequest},
};
use flume::Receiver;
use rubato::{Fft, FixedSync, Resampler};
use std::time::Instant;
use symphonia::core::errors::Error as SymphoniaError;
use tracing::{debug, warn};

pub enum InputState {
    NotReady(Input),
    Preparing(PreparingInfo),
    Ready(Parsed, Option<Box<dyn Compose>>),
}

impl InputState {
    pub fn metadata(&mut self) -> Option<Metadata<'_>> {
        if let Self::Ready(parsed, _) = self {
            Some(parsed.into())
        } else {
            None
        }
    }

    #[must_use]
    pub fn ready_state(&self) -> ReadyState {
        match self {
            Self::NotReady(_) => ReadyState::Uninitialised,
            Self::Preparing(_) => ReadyState::Preparing,
            Self::Ready(_, _) => ReadyState::Playable,
        }
    }
}

impl From<Input> for InputState {
    fn from(val: Input) -> Self {
        match val {
            a @ Input::Lazy(_) => Self::NotReady(a),
            Input::Live(live, rec) => match live {
                LiveInput::Parsed(p) => Self::Ready(p, rec),
                other => Self::NotReady(Input::Live(other, rec)),
            },
        }
    }
}

#[derive(Debug)]
pub struct PreparingInfo {
    #[allow(dead_code)]
    /// Time this request was fired.
    pub time: Instant,
    /// Used to handle seek requests fired while a track was being created (or a seek was in progress).
    pub queued_seek: Option<SeekRequest>,
    /// Callback from the thread pool to indicate the result of creating/parsing this track.
    pub callback: Receiver<MixerInputResultMessage>,
}

/// Local patch: a track's resampler, with the input format it was built for.
///
/// Kept across seeks (building one plans FFTs and allocates on the mixing thread), and
/// rebuilt if the input's rate or channel count changes.
pub struct ResampleState {
    pub chans: usize,
    pub in_rate: u32,
    pub resampler: Fft<f32>,
    pub out_buf: Vec<Vec<f32>>,
}

impl ResampleState {
    /// Build a resampler from `in_rate` to the mixing rate, reporting failure as an error.
    pub fn new(in_rate: u32, chans: usize) -> Result<Self, SymphoniaError> {
        const CREATE_FAILED: SymphoniaError =
            SymphoniaError::Unsupported("could not create a resampler for this input");

        if chans == 0 {
            return Err(CREATE_FAILED);
        }

        let resampler = Fft::new(
            in_rate as usize,
            SAMPLE_RATE_RAW,
            RESAMPLE_OUTPUT_FRAME_SIZE,
            chans,
            FixedSync::Output,
        )
        .map_err(|e| {
            warn!(error = %e, in_rate, chans, "Failed to create resampler");
            CREATE_FAILED
        })?;

        let out_buf = vec![vec![0.0; resampler.output_frames_max()]; chans];

        Ok(Self {
            chans,
            in_rate,
            resampler,
            out_buf,
        })
    }
}

pub struct DecodeState {
    pub inner_pos: usize,
    // Local patch: `ResampleState` instead of a bare tuple, so the input format is known.
    pub resampler: Option<ResampleState>,
    pub passthrough: Passthrough,
    pub passthrough_violations: u8,
    /// Local patch: packets in a row which failed to decode.
    pub decode_errors: u32,
    /// Local patch: packets skipped since the last report (`take_skipped_packets`).
    pub skipped_packets: u32,
    /// Local patch: whether this track has warned about a packet which failed to decode.
    pub decode_error_warned: bool,
}

impl DecodeState {
    pub fn reset(&mut self) {
        self.inner_pos = 0;
        // Local patch: a run of bad packets does not carry over a seek.
        self.decode_errors = 0;
        // Local patch: clear the resampler's history instead of dropping it, so a seek does
        // not rerun FFT planning on the mixing thread.
        if let Some(rs) = self.resampler.as_mut() {
            rs.resampler.reset();
        }
    }

    /// Local patch: marks a frame sent by Opus passthrough. Returns whether passthrough
    /// (re)started, in which case the decoder must be reset: it skipped these packets.
    pub fn note_passthrough(&mut self) -> bool {
        let started = self.passthrough == Passthrough::Inactive;
        if self.passthrough != Passthrough::Block {
            self.passthrough = Passthrough::Active;
        }
        started
    }

    /// Local patch: marks a frame mixed by decoding, which ends a passthrough period.
    /// Upstream stayed `Active` for good, so a later passthrough period never reset the
    /// decoder.
    pub fn note_decoded(&mut self) {
        if self.passthrough == Passthrough::Active {
            self.passthrough = Passthrough::Inactive;
        }
    }

    /// Local patch: counts a packet which failed to decode with `DecodeError` (`why`).
    /// Returns whether to skip it and go on, which is `false` once
    /// `MAX_CONSECUTIVE_DECODE_ERRORS` packets in a row have failed.
    ///
    /// Upstream ended the track on the first such packet, though the decoder can go on with
    /// the next one.
    /// Only the first such packet of a track is warned about, so that an input where bad and
    /// good packets alternate does not flood the log; the count is reported when it ends.
    pub fn skip_decode_error(&mut self, why: &str) -> bool {
        self.decode_errors = self.decode_errors.saturating_add(1);
        self.skipped_packets = self.skipped_packets.saturating_add(1);
        if self.decode_error_warned {
            debug!(error = why, "Skipping a packet which failed to decode");
        } else {
            self.decode_error_warned = true;
            warn!(error = why, "Skipping a packet which failed to decode");
        }
        self.decode_errors < MAX_CONSECUTIVE_DECODE_ERRORS
    }

    /// Local patch: marks a packet which decoded to audio, ending a run of bad packets.
    ///
    /// Call only for a packet with at least one frame: an empty one does not show that the
    /// decoder recovered.
    pub fn note_decode_ok(&mut self) {
        self.decode_errors = 0;
    }

    /// Local patch: the packets skipped since the last call (or the start), resetting the count.
    pub fn take_skipped_packets(&mut self) -> u32 {
        std::mem::take(&mut self.skipped_packets)
    }

    pub fn record_and_check_passthrough_strike_final(&mut self, fatal: bool) -> bool {
        self.passthrough_violations = self.passthrough_violations.saturating_add(1);
        let blocked = fatal || self.passthrough_violations > OPUS_PASSTHROUGH_STRIKE_LIMIT;
        if blocked {
            self.passthrough = Passthrough::Block;
        }
        blocked
    }
}

impl Default for DecodeState {
    fn default() -> Self {
        Self {
            inner_pos: 0,
            resampler: None,
            passthrough: Passthrough::Inactive,
            passthrough_violations: 0,
            decode_errors: 0,
            skipped_packets: 0,
            decode_error_warned: false,
        }
    }
}

/// Simple state to manage decoder resets etc.
///
/// Inactive->Active transitions should trigger a reset.
///
/// Block should be used if a source contains known-bad packets:
/// it's unlikely that packet sizes will vary, but if they do then
/// we can't passthrough (and every attempt will trigger a codec reset,
/// which probably won't sound too smooth).
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Passthrough {
    Active,
    Inactive,
    Block,
}

// Local patch: passthrough state transitions.
#[cfg(test)]
mod passthrough_tests {
    use super::*;

    #[test]
    fn every_passthrough_period_resets_the_decoder() {
        let mut state = DecodeState::default();

        assert!(state.note_passthrough());
        assert!(!state.note_passthrough());

        state.note_decoded();
        assert!(state.passthrough == Passthrough::Inactive);

        // A second passthrough period must reset the decoder again.
        assert!(state.note_passthrough());
    }

    // Local patch: bad packets are skipped until too many fail in a row.
    #[test]
    fn decode_errors_end_track_only_when_consecutive() {
        let mut state = DecodeState::default();

        for _ in 1..MAX_CONSECUTIVE_DECODE_ERRORS {
            assert!(state.skip_decode_error("bad packet"));
        }
        state.note_decode_ok();
        for _ in 1..MAX_CONSECUTIVE_DECODE_ERRORS {
            assert!(state.skip_decode_error("bad packet"));
        }
        assert!(!state.skip_decode_error("bad packet"));

        assert_eq!(
            state.take_skipped_packets(),
            2 * MAX_CONSECUTIVE_DECODE_ERRORS - 1
        );
        assert_eq!(state.take_skipped_packets(), 0);
        assert!(state.decode_error_warned);

        // Neither a good packet nor a seek re-arms the warning.
        state.note_decode_ok();
        state.reset();
        assert!(state.decode_error_warned);
    }

    #[test]
    fn blocked_passthrough_stays_blocked() {
        let mut state = DecodeState {
            passthrough: Passthrough::Block,
            ..Default::default()
        };

        state.note_decoded();
        assert!(state.passthrough == Passthrough::Block);
        assert!(!state.note_passthrough());
        assert!(state.passthrough == Passthrough::Block);
    }
}
