//! Per-driver counters describing how outgoing voice frames were protected by DAVE.
//!
//! Local patch: unencrypted frames are silently discarded by receiving clients
//! while DAVE is active (issue #310), so the mixer withholds frames until the
//! DAVE session has a key, and these counters let callers see it.
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};

/// Shared counters written by the mixer.
#[derive(Debug, Default)]
pub(crate) struct DaveTxStats {
    protocol_version: AtomicU16,
    last_frame_encrypted: AtomicBool,
    encrypted_frames: AtomicU64,
    plaintext_frames: AtomicU64,
    withheld_frames: AtomicU64,
}

/// What the mixer did with one outgoing frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FrameOutcome {
    /// Sent with DAVE encryption applied.
    Encrypted,
    /// Sent without DAVE encryption (DAVE is inactive).
    Plaintext,
    /// Not sent, because DAVE is active but there is no key to encrypt with yet.
    Withheld,
}

impl DaveTxStats {
    /// Records one frame built by the mixer.
    ///
    /// A withheld frame does not change `last_frame_encrypted`, which describes the last frame sent.
    pub(crate) fn record(&self, protocol_version: u16, outcome: FrameOutcome) {
        self.protocol_version
            .store(protocol_version, Ordering::Relaxed);
        let counter = match outcome {
            FrameOutcome::Encrypted => {
                self.last_frame_encrypted.store(true, Ordering::Relaxed);
                &self.encrypted_frames
            },
            FrameOutcome::Plaintext => {
                self.last_frame_encrypted.store(false, Ordering::Relaxed);
                &self.plaintext_frames
            },
            FrameOutcome::Withheld => &self.withheld_frames,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> DaveTxSnapshot {
        DaveTxSnapshot {
            protocol_version: self.protocol_version.load(Ordering::Relaxed),
            last_frame_encrypted: self.last_frame_encrypted.load(Ordering::Relaxed),
            encrypted_frames: self.encrypted_frames.load(Ordering::Relaxed),
            plaintext_frames: self.plaintext_frames.load(Ordering::Relaxed),
            withheld_frames: self.withheld_frames.load(Ordering::Relaxed),
        }
    }
}

/// A point-in-time copy of the outgoing DAVE counters of one driver.
///
/// Counters accumulate for the lifetime of the [`Driver`](super::Driver).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DaveTxSnapshot {
    /// DAVE protocol version seen on the most recent frame built (`0` means DAVE is inactive).
    pub protocol_version: u16,
    /// Whether the most recent frame sent was E2EE protected.
    pub last_frame_encrypted: bool,
    /// Frames sent with DAVE encryption applied.
    pub encrypted_frames: u64,
    /// Frames sent without DAVE encryption applied (only while DAVE is inactive).
    pub plaintext_frames: u64,
    /// Frames not sent because DAVE was active without a key to encrypt with,
    /// such as while alone in the channel or during a key transition.
    pub withheld_frames: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn withheld_frames_are_counted_separately() {
        let stats = DaveTxStats::default();

        stats.record(1, FrameOutcome::Withheld);
        stats.record(1, FrameOutcome::Withheld);
        stats.record(1, FrameOutcome::Encrypted);

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.withheld_frames, 2);
        assert_eq!(snapshot.encrypted_frames, 1);
        assert_eq!(snapshot.plaintext_frames, 0);
        assert!(snapshot.last_frame_encrypted);
    }

    #[test]
    fn withheld_frame_keeps_last_sent_state() {
        let stats = DaveTxStats::default();

        stats.record(1, FrameOutcome::Encrypted);
        stats.record(1, FrameOutcome::Withheld);

        assert!(stats.snapshot().last_frame_encrypted);
    }
}
