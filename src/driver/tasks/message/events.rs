#![allow(missing_docs)]

use crate::{
    events::{CoreContext, EventData, EventStore},
    tracks::{LoopState, PlayMode, ReadyState, TrackHandle, TrackState},
};
use std::time::Duration;

pub enum EventMessage {
    // Event related.
    // Track events should fire off the back of state changes.
    AddGlobalEvent(EventData),
    AddTrackEvent(usize, EventData),
    FireCoreEvent(CoreContext),
    RemoveGlobalEvents,

    AddTrack(EventStore, TrackState, TrackHandle),
    ChangeState(usize, TrackStateChange),
    RemoveAllTracks,
    Tick,

    // Local patch: the mixer's whole track list (with the handlers it still holds) and
    // the tracks it removed once they ended. Sent when the event task was restarted or
    // asked for it after a panic; replaces the event task's track list.
    Resync(Vec<(EventStore, TrackState, TrackHandle)>, Vec<EndedTrack>),

    Poison,
}

/// Local patch: a track the mixer removed once it ended, kept so that an event task whose
/// track list was out of step can still fire its end.
#[derive(Debug)]
pub struct EndedTrack {
    pub handle: TrackHandle,
    /// The track's state when it was removed: its mode is the final one.
    pub state: TrackState,
    /// The track's handlers, if they never reached the event task.
    pub store: Option<EventStore>,
}

#[derive(Debug)]
pub enum TrackStateChange {
    Mode(PlayMode),
    Volume(f32),
    Position(Duration),
    // Bool indicates user-set.
    Loops(LoopState, bool),
    Total(TrackState),
    Ready(ReadyState),
}
