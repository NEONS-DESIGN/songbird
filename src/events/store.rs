use super::*;
use crate::{
    constants::*,
    tracks::{ReadyState, TrackHandle, TrackState},
};
use enum_map::EnumMap;
use futures::FutureExt;
use std::{
    collections::{BinaryHeap, HashMap},
    panic::AssertUnwindSafe,
};
use tracing::{error, info};

/// Runs an event handler, treating a panic as `None` (the handler is kept).
///
/// Local patch: a panicking handler used to kill the event task, and with it every
/// global handler of the driver (and the bucket being fired, taken out of the store).
async fn act_catching_panics(evt: &EventData, ctx: &EventContext<'_>) -> Option<Event> {
    AssertUnwindSafe(evt.action.act(ctx))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| {
            error!(event = ?evt.event, "Event handler panicked; keeping it registered.");
            None
        })
}

#[derive(Debug, Default)]
/// Storage for [`EventData`], designed to be used for both local and global contexts.
///
/// Timed events are stored in a binary heap for fast selection, and have custom `Eq`,
/// `Ord`, etc. implementations to support (only) this.
///
/// [`EventData`]: EventData
pub struct EventStore {
    timed: BinaryHeap<EventData>,
    untimed: Box<EnumMap<UntimedEvent, Vec<EventData>>>,
    local_only: bool,
}

impl EventStore {
    /// Creates a new event store to be used globally.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new event store to be used within a [`Track`].
    ///
    /// This is usually automatically installed by the driver once
    /// a track has been registered.
    ///
    /// [`Track`]: crate::tracks::Track
    #[must_use]
    pub fn new_local() -> Self {
        EventStore {
            local_only: true,
            ..Default::default()
        }
    }

    /// Add an event to this store.
    ///
    /// Updates `evt` according to [`EventData::compute_activation`].
    ///
    /// [`EventData::compute_activation`]: EventData::compute_activation
    pub fn add_event(&mut self, mut evt: EventData, now: Duration) {
        evt.compute_activation(now);

        if self.local_only && evt.event.is_global_only() {
            return;
        }

        match evt.event {
            Event::Core(c) => {
                self.untimed[c.into()].push(evt);
            },
            Event::Track(t) => {
                self.untimed[t.into()].push(evt);
            },
            Event::Delayed(_) | Event::Periodic(_, _) => {
                self.timed.push(evt);
            },
            _ => {
                // Event cancelled.
            },
        }
    }

    /// Processes all events due up to and including `now`.
    pub(crate) async fn process_timed(&mut self, now: Duration, ctx: EventContext<'_>) {
        while let Some(evt) = self.timed.peek() {
            if evt
                .fire_time
                .as_ref()
                .expect("Timed event must have a fire_time.")
                > &now
            {
                break;
            }
            let mut evt = self
                .timed
                .pop()
                .expect("Can only succeed due to peek = Some(...).");

            let old_evt_type = evt.event;
            if let Some(new_evt_type) = act_catching_panics(&evt, &ctx).await {
                evt.event = new_evt_type;
                self.add_event(evt, now);
            } else if let Event::Periodic(d, _) = old_evt_type {
                evt.event = Event::Periodic(d, None);
                self.add_event(evt, now);
            }
        }
    }

    /// Processes all events due up to and including `now`.
    pub(crate) fn timed_event_ready(&self, now: Duration) -> bool {
        self.timed.peek().is_some_and(|evt| {
            evt.fire_time
                .as_ref()
                .expect("Timed event must have a fire_time.")
                <= &now
        })
    }

    /// Processes all events attached to the given track event.
    pub(crate) async fn process_untimed(
        &mut self,
        now: Duration,
        untimed_event: UntimedEvent,
        ctx: EventContext<'_>,
    ) {
        // move a Vec in and out: not too expensive, but could be better.
        // Although it's obvious that moving an event out of one vec and into
        // another necessitates that they be different event types, thus entries,
        // convincing the compiler of this is non-trivial without making them dedicated
        // fields.
        let mut events = std::mem::take(&mut self.untimed[untimed_event]);
        if !events.is_empty() {
            // TODO: Possibly use tombstones to prevent realloc/memcpys?
            // i.e., never shrink array, replace ended tracks with <DEAD>,
            // maintain a "first-track" stack and freelist alongside.
            let mut i = 0;
            while i < events.len() {
                let evt = &mut events[i];
                // Only remove/readd if the event type changes (i.e., Some AND new != old)
                // Local patch: upstream compared with `==`, so returning the same event
                // moved the handler into the (taken) Vec that is overwritten below, and
                // `Some(Event::Cancel)` never removed it. A different event always maps
                // to another bucket, the timed heap, or is dropped (Cancel).
                match act_catching_panics(evt, &ctx).await {
                    Some(new_evt_type) if evt.event != new_evt_type => {
                        let mut evt = events.remove(i);

                        evt.event = new_evt_type;
                        self.add_event(evt, now);
                    },
                    _ => i += 1,
                }
            }
            self.untimed[untimed_event] = events;
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct GlobalEvents {
    pub(crate) store: EventStore,
    pub(crate) time: Duration,
    pub(crate) awaiting_tick: HashMap<TrackEvent, Vec<usize>>,
}

impl GlobalEvents {
    pub(crate) fn add_event(&mut self, evt: EventData) {
        self.store.add_event(evt, self.time);
    }

    pub(crate) async fn fire_core_event(&mut self, evt: CoreEvent, ctx: EventContext<'_>) {
        self.store.process_untimed(self.time, evt.into(), ctx).await;
    }

    pub(crate) fn fire_track_event(&mut self, evt: TrackEvent, index: usize) {
        let holder = self.awaiting_tick.entry(evt).or_default();

        holder.push(index);
    }

    pub(crate) fn remove_handlers(&mut self) {
        self.store = EventStore::new();
    }

    pub(crate) async fn tick(
        &mut self,
        events: &mut [EventStore],
        states: &mut [TrackState],
        handles: &mut [TrackHandle],
    ) {
        // Global timed events
        self.time += TIMESTEP_LENGTH;
        if self.store.timed_event_ready(self.time) {
            let global_ctx: Vec<(&TrackState, &TrackHandle)> =
                states.iter().zip(handles.iter()).collect();
            self.store
                .process_timed(self.time, EventContext::Track(&global_ctx[..]))
                .await;
        }

        // Local timed events
        for (i, state) in states.iter_mut().enumerate() {
            if state.playing.is_playing() && state.ready == ReadyState::Playable {
                state.step_frame();

                let event_store = events
                    .get_mut(i)
                    .expect("Missing store index for Tick (local timed).");
                let handle = handles
                    .get_mut(i)
                    .expect("Missing handle index for Tick (local timed).");

                event_store
                    .process_timed(state.play_time, EventContext::Track(&[(state, handle)]))
                    .await;
            }
        }

        // Local patch: each event is taken off `awaiting_tick` once fired, and all its
        // indices are checked before any is fired. A panic on an index out of step then
        // leaves exactly the events not fired yet waiting, for a recovering event task
        // (upstream cleared them only at the end, so events already fired stayed waiting).
        let waiting: Vec<TrackEvent> = self.awaiting_tick.keys().copied().collect();
        for evt in waiting {
            let indices = match self.awaiting_tick.get(&evt) {
                Some(indices) if !indices.is_empty() => indices.clone(),
                _ => continue,
            };
            let untimed = evt.into();

            for &i in &indices {
                assert!(
                    i < events.len() && i < states.len() && i < handles.len(),
                    "Missing track index {i} for Tick (untimed)."
                );
            }

            info!("Firing {:?} for {:?}", evt, indices);

            // Local untimed track events.
            for &i in &indices {
                let event_store = events
                    .get_mut(i)
                    .expect("Missing store index for Tick (local untimed).");
                let handle = handles
                    .get_mut(i)
                    .expect("Missing handle index for Tick (local untimed).");
                let state = states
                    .get_mut(i)
                    .expect("Missing state index for Tick (local untimed).");

                event_store
                    .process_untimed(
                        state.position,
                        untimed,
                        EventContext::Track(&[(state, handle)]),
                    )
                    .await;
            }

            // Global untimed track events.
            if !self.store.untimed[untimed].is_empty() && !indices.is_empty() {
                let global_ctx: Vec<(&TrackState, &TrackHandle)> = indices
                    .iter()
                    .map(|i| {
                        (
                            states
                                .get(*i)
                                .expect("Missing state index for Tick (global untimed)"),
                            handles
                                .get(*i)
                                .expect("Missing handle index for Tick (global untimed)"),
                        )
                    })
                    .collect();

                self.store
                    .process_untimed(self.time, untimed, EventContext::Track(&global_ctx[..]))
                    .await;
            }

            if let Some(fired) = self.awaiting_tick.get_mut(&evt) {
                fired.clear();
            }
        }
    }
}

// Local patch: regression tests for handlers that return an event from `act`.
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    struct Counter {
        calls: Arc<AtomicUsize>,
        ret: Option<Event>,
    }

    #[async_trait]
    impl EventHandler for Counter {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.ret
        }
    }

    async fn fire_twice(ret: Option<Event>) -> usize {
        let event = Event::Track(TrackEvent::End);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut store = EventStore::new_local();
        store.add_event(
            EventData::new(
                event,
                Counter {
                    calls: calls.clone(),
                    ret,
                },
            ),
            Duration::ZERO,
        );

        for _ in 0..2 {
            store
                .process_untimed(
                    Duration::ZERO,
                    TrackEvent::End.into(),
                    EventContext::Track(&[]),
                )
                .await;
        }

        calls.load(Ordering::Relaxed)
    }

    struct Panicker {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl EventHandler for Panicker {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            panic!("handler panic for the test");
        }
    }

    // Local patch: a panicking handler neither kills the caller nor is dropped.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn panicking_handler_is_kept() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut store = EventStore::new_local();
        store.add_event(
            EventData::new(
                Event::Track(TrackEvent::End),
                Panicker {
                    calls: calls.clone(),
                },
            ),
            Duration::ZERO,
        );

        for _ in 0..2 {
            store
                .process_untimed(
                    Duration::ZERO,
                    TrackEvent::End.into(),
                    EventContext::Track(&[]),
                )
                .await;
        }

        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn handler_returning_none_is_kept() {
        assert_eq!(fire_twice(None).await, 2);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn handler_returning_same_event_is_kept() {
        assert_eq!(fire_twice(Some(Event::Track(TrackEvent::End))).await, 2);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn handler_returning_cancel_is_removed() {
        assert_eq!(fire_twice(Some(Event::Cancel)).await, 1);
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn handler_returning_other_event_moves() {
        assert_eq!(fire_twice(Some(Event::Track(TrackEvent::Play))).await, 1);
    }
}
