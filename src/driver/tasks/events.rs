use super::message::*;
use crate::{
    events::{EventContext, EventStore, GlobalEvents, TrackEvent},
    tracks::{PlayMode, ReadyState, TrackHandle, TrackState},
};
use flume::{Receiver, WeakSender};
use futures::FutureExt;
use std::{panic::AssertUnwindSafe, sync::Arc, time::Duration};
use tokio::{sync::Mutex as AsyncMutex, time::timeout};
use tracing::{debug, error, info, instrument, trace, warn};
use uuid::Uuid;

/// Local patch: how long a (re)started event task waits for the shared global handlers.
/// A task is only restarted once the previous one has stopped, so this normally takes no
/// time; the limit keeps a wedged previous task from stopping all events.
const GLOBAL_EVENTS_LOCK_TIMEOUT: Duration = Duration::from_secs(5);

/// Local patch: the event task's handlers and track list, shared with the `Interconnect`
/// so that a task restarted after the previous one died keeps the global handlers and the
/// handlers of each track.
#[derive(Debug, Default)]
pub(crate) struct EventTaskState {
    pub(crate) global: GlobalEvents,
    events: Vec<EventStore>,
    states: Vec<TrackState>,
    handles: Vec<TrackHandle>,
}

/// Local patch: a track the event task knew, set aside until the mixer resends its track list.
struct Orphan {
    store: EventStore,
    /// The state the event task last knew.
    state: TrackState,
    handle: TrackHandle,
}

/// Local patch: what the event task keeps while its track list is out of step with the mixer's.
///
/// The track list is out of step after a panic while handling a message (a desynchronised
/// track index) and in a task restarted after the previous one died, as messages were lost
/// meanwhile. Until the mixer resends its whole list (`EventMessage::Resync`), messages naming a
/// track by index are dropped, and tracks added meanwhile are set aside with the known ones.
/// The resent list then gives each track its handlers back, fires the state changes it
/// missed, and fires the end of tracks which ended meanwhile.
#[derive(Default)]
struct Recovery {
    /// Whether the track list is out of step with the mixer's.
    resyncing: bool,
    orphans: Vec<Orphan>,
    /// Track events which were waiting for a tick, by track.
    pending: Vec<(Uuid, TrackEvent)>,
}

impl Recovery {
    /// Sets the track list aside, with the track events waiting for a tick.
    fn take_tracks(&mut self, task: &mut EventTaskState) {
        for (event, indices) in &mut task.global.awaiting_tick {
            for index in indices.drain(..) {
                if let Some(handle) = task.handles.get(index) {
                    self.pending.push((handle.uuid(), *event));
                }
            }
        }

        // The three lists are always changed together, so they have the same length.
        let tracks = task
            .events
            .drain(..)
            .zip(task.states.drain(..))
            .zip(task.handles.drain(..));
        for ((store, state), handle) in tracks {
            self.orphans.push(Orphan {
                store,
                state,
                handle,
            });
        }
    }

    fn take_orphan(&mut self, id: Uuid) -> Option<Orphan> {
        let at = self
            .orphans
            .iter()
            .position(|orphan| orphan.handle.uuid() == id)?;
        Some(self.orphans.swap_remove(at))
    }

    fn take_pending(&mut self, id: Uuid) -> Vec<TrackEvent> {
        let mut taken = vec![];
        self.pending.retain(|(track, event)| {
            let matches = *track == id;
            if matches {
                taken.push(*event);
            }
            !matches
        });
        taken
    }

    fn clear(&mut self) {
        self.orphans.clear();
        self.pending.clear();
    }

    /// Rebuilds the track list from the mixer's (`EventMessage::Resync`).
    async fn resync(
        &mut self,
        task: &mut EventTaskState,
        tracks: Vec<(EventStore, TrackState, TrackHandle)>,
        ended: Vec<EndedTrack>,
    ) {
        // The resent list replaces the current one, whether or not it was out of step.
        self.take_tracks(task);

        for (store, state, handle) in tracks {
            let id = handle.uuid();
            // The handlers the task already had, else those which never reached it.
            let (store, known) = match self.take_orphan(id) {
                Some(orphan) => (orphan.store, Some(orphan.state)),
                None => (store, None),
            };
            let mut state = state;
            // The end of a track which has ended but not been removed yet is fired when the
            // mixer removes it, as normal: a done track would also be dropped by the next
            // tick, out of step with the mixer.
            if state.playing.is_done() {
                state.playing = known
                    .as_ref()
                    .map(|known| known.playing.clone())
                    .filter(|playing| !playing.is_done())
                    .unwrap_or(PlayMode::Play);
            }
            let missed = missed_events(known.as_ref(), &state, self.take_pending(id));

            let index = task.events.len();
            task.events.push(store);
            task.states.push(state);
            task.handles.push(handle);
            for event in missed {
                task.global.fire_track_event(event, index);
            }
        }

        for ended in ended {
            let id = ended.handle.uuid();
            let pending = self.take_pending(id);
            // A track whose end fired and which was then dropped is no longer known, and has
            // no handlers here. One the task knew has ended may only have part of it left.
            let (store, events) = match self.take_orphan(id) {
                Some(orphan) => {
                    let events = unfired_end(&orphan.state, &ended.state.playing, &pending);
                    (Some(orphan.store), events)
                },
                None => (ended.store, end_events(&ended.state.playing)),
            };
            if let (Some(mut store), false) = (store, events.is_empty()) {
                info!("Firing the end of a track which ended while events were lost.");
                fire_now(
                    &mut task.global,
                    &mut store,
                    &ended.state,
                    &ended.handle,
                    &events,
                )
                .await;
            }
        }

        // Tracks the mixer no longer has, without a record of their end (e.g. replaced).
        for mut orphan in std::mem::take(&mut self.orphans) {
            if orphan.state.playing.is_done() {
                let pending = self.take_pending(orphan.handle.uuid());
                let events = unfired_end(&orphan.state, &orphan.state.playing, &pending);
                if !events.is_empty() {
                    fire_now(
                        &mut task.global,
                        &mut orphan.store,
                        &orphan.state,
                        &orphan.handle,
                        &events,
                    )
                    .await;
                }
            } else {
                debug!("Dropping the handlers of a track the mixer no longer has.");
            }
        }

        self.clear();
        self.resyncing = false;
    }
}

/// Local patch: the end events still to fire for a track the event task knew, which ended.
///
/// If the task had not seen the end (`known` is not done), all the events of the final mode
/// (`last`). If it had, the tick fired them, except those still waiting for one (`pending`):
/// a tick takes each event off the waiting list once it fired, so firing those alone fires
/// each end once.
fn unfired_end(known: &TrackState, last: &PlayMode, pending: &[TrackEvent]) -> Vec<TrackEvent> {
    if known.playing.is_done() {
        end_events(&known.playing)
            .into_iter()
            .filter(|event| pending.contains(event))
            .collect()
    } else {
        end_events(last)
    }
}

/// Local patch: the events of a mode, as the event task fires them on a change of mode.
fn end_events(playing: &PlayMode) -> Vec<TrackEvent> {
    let mut events = vec![playing.as_track_event()];
    events.extend(playing.also_fired_track_events().unwrap_or_default());
    events
}

/// Local patch: the track events a recovering event task missed for one track.
///
/// These are the events which were waiting for a tick, and the changes of readiness and
/// mode between the state the task knew and the mixer's (as `ChangeState` fires them).
/// Each event is listed once.
fn missed_events(
    known: Option<&TrackState>,
    state: &TrackState,
    pending: Vec<TrackEvent>,
) -> Vec<TrackEvent> {
    let mut missed = pending;
    if let Some(known) = known {
        if known.ready != state.ready {
            match state.ready {
                ReadyState::Playable => missed.push(TrackEvent::Playable),
                ReadyState::Preparing => missed.push(TrackEvent::Preparing),
                ReadyState::Uninitialised => {},
            }
        }
        if known.playing != state.playing {
            missed.extend(end_events(&state.playing));
        }
    }

    let mut unique = Vec::with_capacity(missed.len());
    for event in missed {
        if !unique.contains(&event) {
            unique.push(event);
        }
    }
    unique
}

/// Local patch: fires track events for a track outside the track list, at once.
async fn fire_now(
    global: &mut GlobalEvents,
    store: &mut EventStore,
    state: &TrackState,
    handle: &TrackHandle,
    events: &[TrackEvent],
) {
    for event in events {
        let untimed = (*event).into();
        store
            .process_untimed(
                state.position,
                untimed,
                EventContext::Track(&[(state, handle)]),
            )
            .await;
        global
            .store
            .process_untimed(
                global.time,
                untimed,
                EventContext::Track(&[(state, handle)]),
            )
            .await;
    }
}

/// Local patch: the task's state is shared with the `Interconnect`, so a task restarted
/// after this one died keeps the global and per-track handlers. The lock is taken once for
/// the task's lifetime (no per-message cost); a dead task releases it, including when it
/// panicked.
///
/// A panic while handling a message (e.g. a track index out of step with the mixer) no
/// longer ends the task, which would lose the messages queued for it: the task asks the
/// mixer (`mixer`) to resend its track list, and goes on. A task restarted after the
/// previous one died (`restarted`) waits for the list too, which the mixer sends once it
/// learns of the new task.
#[instrument(skip(evt_rx, shared, mixer))]
pub(crate) async fn runner(
    evt_rx: Receiver<EventMessage>,
    shared: Arc<AsyncMutex<EventTaskState>>,
    mixer: WeakSender<MixerMessage>,
    restarted: bool,
) {
    let mut guard = timeout(GLOBAL_EVENTS_LOCK_TIMEOUT, shared.lock_owned())
        .await
        .ok();
    let mut local = EventTaskState::default();
    let task = if let Some(guard) = guard.as_deref_mut() {
        guard
    } else {
        error!("Global event handlers are held by a stuck event task; starting without them.");
        &mut local
    };

    let mut recovery = Recovery::default();
    if restarted {
        // Track indices from a previous task refer to its own track list, which is rebuilt.
        recovery.take_tracks(task);
        recovery.resyncing = true;
    }

    loop {
        let served = AssertUnwindSafe(serve(&evt_rx, task, &mut recovery))
            .catch_unwind()
            .await;
        if served.is_ok() {
            break;
        }

        error!("Event task panicked; asking the mixer for its track list.");
        recovery.take_tracks(task);
        recovery.resyncing = true;
        let asked = mixer
            .upgrade()
            .is_some_and(|mixer| mixer.send(MixerMessage::ResyncEvents).is_ok());
        if !asked {
            warn!("The mixer is gone; track events stay unavailable.");
        }
    }

    trace!("Event thread exited.");
}

/// Handles messages until the channel closes or the task is poisoned.
async fn serve(
    evt_rx: &Receiver<EventMessage>,
    task: &mut EventTaskState,
    recovery: &mut Recovery,
) {
    while let Ok(msg) = evt_rx.recv_async().await {
        match msg {
            EventMessage::AddGlobalEvent(data) => {
                info!("Global event added.");
                task.global.add_event(data);
            },
            EventMessage::AddTrackEvent(i, _) if recovery.resyncing => {
                warn!("Dropping an event for track {} while resynchronising.", i);
            },
            EventMessage::AddTrackEvent(i, data) => {
                info!("Adding event to track {}.", i);

                let event_store = task
                    .events
                    .get_mut(i)
                    .expect("Event thread was given an illegal store index for AddTrackEvent.");
                let state = task
                    .states
                    .get_mut(i)
                    .expect("Event thread was given an illegal state index for AddTrackEvent.");

                event_store.add_event(data, state.position);
            },
            EventMessage::FireCoreEvent(ctx) => {
                let ctx = ctx.to_user_context();
                let evt = ctx
                    .to_core_event()
                    .expect("Event thread was passed a non-core event in FireCoreEvent.");

                trace!("Firing core event {:?}.", evt);

                task.global.fire_core_event(evt, ctx).await;
            },
            EventMessage::RemoveGlobalEvents => {
                task.global.remove_handlers();
            },
            EventMessage::AddTrack(store, state, handle) if recovery.resyncing => {
                // Local patch: set aside until the mixer resends its track list, which has it.
                recovery.orphans.push(Orphan {
                    store,
                    state,
                    handle,
                });
            },
            EventMessage::AddTrack(store, state, handle) => {
                task.events.push(store);
                task.states.push(state);
                task.handles.push(handle);

                info!("Event state for track {} added", task.events.len());
            },
            EventMessage::ChangeState(i, change) if recovery.resyncing => {
                debug!(
                    "Dropping a state change for track {} while resynchronising: {:?}",
                    i, change
                );
            },
            EventMessage::ChangeState(i, change) => {
                let max_states = task.states.len();
                debug!(
                    "Changing state for track {} of {}: {:?}",
                    i, max_states, change
                );

                let state = task
                    .states
                    .get_mut(i)
                    .expect("Event thread was given an illegal state index for ChangeState.");

                match change {
                    TrackStateChange::Mode(mut mode) => {
                        std::mem::swap(&mut state.playing, &mut mode);
                        if state.playing != mode {
                            task.global
                                .fire_track_event(state.playing.as_track_event(), i);
                            if let Some(other_evts) = state.playing.also_fired_track_events() {
                                for evt in other_evts {
                                    task.global.fire_track_event(evt, i);
                                }
                            }
                        }
                    },
                    TrackStateChange::Volume(vol) => {
                        state.volume = vol;
                    },
                    TrackStateChange::Position(pos) => {
                        // Currently, only Tick should fire time events.
                        state.position = pos;
                    },
                    TrackStateChange::Loops(loops, user_set) => {
                        state.loops = loops;
                        if !user_set {
                            task.global.fire_track_event(TrackEvent::Loop, i);
                        }
                    },
                    TrackStateChange::Total(new) => {
                        // Massive, unprecedented state changes.
                        *state = new;
                    },
                    TrackStateChange::Ready(ready_state) => {
                        state.ready = ready_state;

                        match ready_state {
                            ReadyState::Playable => {
                                task.global.fire_track_event(TrackEvent::Playable, i);
                            },
                            ReadyState::Preparing => {
                                task.global.fire_track_event(TrackEvent::Preparing, i);
                            },
                            ReadyState::Uninitialised => {},
                        }
                    },
                }
            },
            EventMessage::RemoveAllTracks => {
                info!("Event state for all tracks removed.");

                recovery.clear();
                task.events.clear();
                task.states.clear();
                task.handles.clear();
            },
            EventMessage::Resync(tracks, ended) => {
                info!(
                    "Event state rebuilt from the mixer's {} tracks.",
                    tracks.len()
                );

                recovery.resync(task, tracks, ended).await;
            },
            EventMessage::Tick => {
                // NOTE: this should fire saved up blocks of state change evts.
                // While resynchronising the track list is empty, so this only drives the
                // global timed events.
                task.global
                    .tick(&mut task.events, &mut task.states, &mut task.handles)
                    .await;

                let mut i = 0;
                while i < task.states.len() {
                    if task.states[i].playing.is_done() {
                        info!(
                            "Event state for track {} of {} removed.",
                            i,
                            task.events.len()
                        );

                        task.events.swap_remove(i);
                        task.states.swap_remove(i);
                        task.handles.swap_remove(i);
                    } else {
                        i += 1;
                    }
                }
            },
            EventMessage::Poison => break,
        }
    }
}

// Local patch: global and per-track handlers survive a restart of the event task.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        events::{CoreContext, CoreEvent, Event, EventContext, EventData, EventHandler},
        model::{id::UserId, payload::ClientDisconnect},
        tracks::PlayMode,
    };
    use async_trait::async_trait;
    use flume::Sender;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counter(Arc<AtomicUsize>);

    #[async_trait]
    impl EventHandler for Counter {
        async fn act(&self, _ctx: &EventContext<'_>) -> Option<Event> {
            self.0.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    fn client_disconnect() -> EventMessage {
        EventMessage::FireCoreEvent(CoreContext::ClientDisconnect(ClientDisconnect {
            user_id: UserId(1),
        }))
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn restarted_task_keeps_global_handlers() {
        let global = Arc::<AsyncMutex<EventTaskState>>::default();
        let calls = Arc::new(AtomicUsize::new(0));

        let (tx, rx) = flume::unbounded();
        let (_mixer, weak, _mixer_rx) = mixer();
        let first = tokio::spawn(runner(rx, global.clone(), weak.clone(), false));
        tx.send(EventMessage::AddGlobalEvent(EventData::new(
            Event::Core(CoreEvent::ClientDisconnect),
            Counter(calls.clone()),
        )))
        .unwrap();
        tx.send(client_disconnect()).unwrap();
        tx.send(EventMessage::Poison).unwrap();
        first.await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        // A new task on the same shared store, as `restart_volatile_internals` does.
        let (tx, rx) = flume::unbounded();
        let second = tokio::spawn(runner(rx, global, weak, true));
        tx.send(client_disconnect()).unwrap();
        tx.send(EventMessage::Poison).unwrap();
        second.await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    fn mixer() -> (
        Sender<MixerMessage>,
        WeakSender<MixerMessage>,
        Receiver<MixerMessage>,
    ) {
        let (tx, rx) = flume::unbounded();
        let weak = tx.downgrade();
        (tx, weak, rx)
    }

    fn counted_end(calls: &Arc<AtomicUsize>) -> EventStore {
        let mut store = EventStore::new_local();
        store.add_event(
            EventData::new(Event::Track(TrackEvent::End), Counter(calls.clone())),
            Duration::ZERO,
        );
        store
    }

    fn new_handle() -> TrackHandle {
        let (cmd_tx, _cmd_rx) = flume::unbounded();
        TrackHandle::new(cmd_tx, Uuid::new_v4(), Arc::new(()))
    }

    fn playing() -> TrackState {
        TrackState {
            playing: PlayMode::Play,
            ..TrackState::default()
        }
    }

    // Local patch: a panic (here, a desynchronised track index) does not end the task. It
    // asks the mixer for its track list, and the track keeps its handlers.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn panicked_task_asks_for_tracks_and_keeps_track_handlers() {
        let shared = Arc::<AsyncMutex<EventTaskState>>::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = new_handle();
        let (_mixer, weak, mixer_rx) = mixer();

        let (tx, rx) = flume::unbounded();
        let task = tokio::spawn(runner(rx, shared, weak, false));
        tx.send(EventMessage::AddTrack(
            counted_end(&calls),
            playing(),
            handle.clone(),
        ))
        .unwrap();
        tx.send(EventMessage::ChangeState(1, TrackStateChange::Volume(1.0)))
            .unwrap();
        assert!(matches!(
            mixer_rx.recv_async().await,
            Ok(MixerMessage::ResyncEvents)
        ));

        // Dropped while the list is out of step.
        tx.send(EventMessage::ChangeState(0, TrackStateChange::Volume(1.0)))
            .unwrap();
        tx.send(EventMessage::Resync(
            vec![(EventStore::default(), playing(), handle)],
            vec![],
        ))
        .unwrap();
        tx.send(EventMessage::ChangeState(
            0,
            TrackStateChange::Mode(PlayMode::End),
        ))
        .unwrap();
        tx.send(EventMessage::Tick).unwrap();
        tx.send(EventMessage::Poison).unwrap();
        task.await.unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    // Local patch: per-track handlers survive the event task dying. The mixer resends its
    // tracks with empty stores after a restart, so they come from the previous task.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn restarted_task_keeps_track_handlers() {
        let shared = Arc::<AsyncMutex<EventTaskState>>::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = new_handle();
        let (_mixer, weak, _mixer_rx) = mixer();

        let (tx, rx) = flume::unbounded();
        let first = tokio::spawn(runner(rx, shared.clone(), weak.clone(), false));
        tx.send(EventMessage::AddTrack(
            counted_end(&calls),
            playing(),
            handle.clone(),
        ))
        .unwrap();
        tx.send(EventMessage::Poison).unwrap();
        first.await.unwrap();

        let (tx, rx) = flume::unbounded();
        let second = tokio::spawn(runner(rx, shared, weak, true));
        tx.send(EventMessage::Resync(
            vec![(EventStore::default(), playing(), handle)],
            vec![],
        ))
        .unwrap();
        tx.send(EventMessage::ChangeState(
            0,
            TrackStateChange::Mode(PlayMode::End),
        ))
        .unwrap();
        tx.send(EventMessage::Tick).unwrap();
        tx.send(EventMessage::Poison).unwrap();
        second.await.unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    // Local patch: a track which ended while the event task was restarting (its change of
    // mode was lost) fires its end from the mixer's record, once.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn track_ended_during_restart_fires_end_once() {
        let shared = Arc::<AsyncMutex<EventTaskState>>::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = new_handle();
        let (_mixer, weak, _mixer_rx) = mixer();
        let ended = || EndedTrack {
            handle: handle.clone(),
            state: TrackState {
                playing: PlayMode::Stop,
                ..TrackState::default()
            },
            store: None,
        };

        let (tx, rx) = flume::unbounded();
        let first = tokio::spawn(runner(rx, shared.clone(), weak.clone(), false));
        tx.send(EventMessage::AddTrack(
            counted_end(&calls),
            playing(),
            handle.clone(),
        ))
        .unwrap();
        tx.send(EventMessage::Poison).unwrap();
        first.await.unwrap();

        let (tx, rx) = flume::unbounded();
        let second = tokio::spawn(runner(rx, shared, weak, true));
        tx.send(EventMessage::Resync(vec![], vec![ended()]))
            .unwrap();
        // A later list still remembers the track: its end is not fired again.
        tx.send(EventMessage::Resync(vec![], vec![ended()]))
            .unwrap();
        tx.send(EventMessage::Poison).unwrap();
        second.await.unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// Runs a task whose only track has ended and waits for its tick with `awaiting`, on a
    /// list in which a later index is out of step, so that the tick panics. The mixer then
    /// resends its list, which remembers the track as ended. Returns how often `End` fired.
    async fn end_count_after_panicking_tick(awaiting: &[(TrackEvent, &[usize])]) -> usize {
        let shared = Arc::<AsyncMutex<EventTaskState>>::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = new_handle();
        let ended = TrackState {
            playing: PlayMode::End,
            ..TrackState::default()
        };
        {
            let mut task = shared.lock().await;
            task.events.push(counted_end(&calls));
            task.states.push(ended.clone());
            task.handles.push(handle.clone());
            for (event, indices) in awaiting {
                task.global.awaiting_tick.insert(*event, indices.to_vec());
            }
        }
        let (_mixer, weak, mixer_rx) = mixer();

        let (tx, rx) = flume::unbounded();
        let task = tokio::spawn(runner(rx, shared, weak, false));
        tx.send(EventMessage::Tick).unwrap();
        assert!(matches!(
            mixer_rx.recv_async().await,
            Ok(MixerMessage::ResyncEvents)
        ));
        tx.send(EventMessage::Resync(
            vec![],
            vec![EndedTrack {
                handle,
                state: ended,
                store: None,
            }],
        ))
        .unwrap();
        tx.send(EventMessage::Poison).unwrap();
        task.await.unwrap();

        calls.load(Ordering::Relaxed)
    }

    /// An index the task's track list does not have.
    const OUT_OF_STEP: usize = 5;

    // Local patch: a tick which panics part way does not leave an end it already fired
    // waiting, to be fired again from the mixer's record of the ended track.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn end_fired_before_a_panicking_tick_is_not_fired_again() {
        // The end of track 0 is handled before the panic on the next index.
        let count = end_count_after_panicking_tick(&[(TrackEvent::End, &[0, OUT_OF_STEP])]).await;
        assert_eq!(count, 1);
    }

    // Local patch: as above, with the out-of-step index on another event, whichever event
    // the tick handles first.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn end_waiting_with_an_out_of_step_event_fires_once() {
        let count = end_count_after_panicking_tick(&[
            (TrackEvent::End, &[0]),
            (TrackEvent::Play, &[OUT_OF_STEP]),
        ])
        .await;
        assert_eq!(count, 1);
    }

    // Local patch: a resent list fires the changes the task missed, once each.
    #[test]
    fn missed_events_lists_each_change_once() {
        let known = TrackState {
            playing: PlayMode::Pause,
            ..TrackState::default()
        };
        let state = TrackState {
            playing: PlayMode::Play,
            ready: ReadyState::Playable,
            ..TrackState::default()
        };

        let missed = missed_events(Some(&known), &state, vec![TrackEvent::Playable]);
        assert_eq!(missed, vec![TrackEvent::Playable, TrackEvent::Play]);
        assert!(missed_events(Some(&state), &state, vec![]).is_empty());
        assert!(missed_events(None, &state, vec![]).is_empty());
    }

    async fn wait_for_calls(calls: &AtomicUsize, expected: usize) {
        while calls.load(Ordering::Relaxed) != expected {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // Local patch: messages sent while the event task is dead restart it and are not lost,
    // so a removal is not undone by the restart and later messages still arrive in order.
    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn sending_to_a_dead_event_task_restarts_it() {
        let (core, _core_rx) = flume::unbounded();
        let (mixer, _mixer_rx) = flume::unbounded();
        let (events, dead_rx) = flume::unbounded();
        drop(dead_rx);
        let mut interconnect = Interconnect {
            core,
            events,
            mixer,
            dave_tx_stats: Arc::default(),
            global_events: Arc::default(),
        };

        let calls = Arc::new(AtomicUsize::new(0));
        interconnect
            .global_events
            .lock()
            .await
            .global
            .add_event(EventData::new(
                Event::Core(CoreEvent::ClientDisconnect),
                Counter(calls.clone()),
            ));

        interconnect.send_event(client_disconnect());
        wait_for_calls(&calls, 1).await;

        // The removal reaches the restarted task before the next event.
        interconnect.send_event(EventMessage::RemoveGlobalEvents);
        interconnect.send_event(client_disconnect());
        interconnect.send_event(EventMessage::AddGlobalEvent(EventData::new(
            Event::Core(CoreEvent::ClientDisconnect),
            Counter(calls.clone()),
        )));
        interconnect.send_event(client_disconnect());
        wait_for_calls(&calls, 2).await;

        // Had the removal been lost, the old handler would also have fired (3 calls).
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }
}
