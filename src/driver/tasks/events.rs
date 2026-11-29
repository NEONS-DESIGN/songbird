use super::message::*;
use crate::{
    events::{EventStore, GlobalEvents, TrackEvent},
    tracks::{ReadyState, TrackHandle, TrackState},
};
use flume::Receiver;
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex as AsyncMutex, time::timeout};
use tracing::{debug, error, info, instrument, trace};

/// Local patch: how long a (re)started event task waits for the shared global handlers.
/// A task is only restarted once the previous one has stopped, so this normally takes no
/// time; the limit keeps a wedged previous task from stopping all events.
const GLOBAL_EVENTS_LOCK_TIMEOUT: Duration = Duration::from_secs(5);

/// Local patch: `global` is shared with the `Interconnect`, so a task restarted after this
/// one died keeps the global handlers. The lock is taken once for the task's lifetime (no
/// per-message cost); a dead task releases it, including when it panicked.
#[instrument(skip(evt_rx, global))]
pub(crate) async fn runner(evt_rx: Receiver<EventMessage>, global: Arc<AsyncMutex<GlobalEvents>>) {
    let mut guard = timeout(GLOBAL_EVENTS_LOCK_TIMEOUT, global.lock_owned())
        .await
        .ok();
    let mut local = GlobalEvents::default();
    let global: &mut GlobalEvents = if let Some(guard) = guard.as_deref_mut() {
        guard
    } else {
        error!("Global event handlers are held by a stuck event task; starting without them.");
        &mut local
    };
    // Track indices from a previous task refer to its own track list, which is rebuilt.
    global.awaiting_tick.clear();

    let mut events: Vec<EventStore> = vec![];
    let mut states: Vec<TrackState> = vec![];
    let mut handles: Vec<TrackHandle> = vec![];

    while let Ok(msg) = evt_rx.recv_async().await {
        match msg {
            EventMessage::AddGlobalEvent(data) => {
                info!("Global event added.");
                global.add_event(data);
            },
            EventMessage::AddTrackEvent(i, data) => {
                info!("Adding event to track {}.", i);

                let event_store = events
                    .get_mut(i)
                    .expect("Event thread was given an illegal store index for AddTrackEvent.");
                let state = states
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

                global.fire_core_event(evt, ctx).await;
            },
            EventMessage::RemoveGlobalEvents => {
                global.remove_handlers();
            },
            EventMessage::AddTrack(store, state, handle) => {
                events.push(store);
                states.push(state);
                handles.push(handle);

                info!("Event state for track {} added", events.len());
            },
            EventMessage::ChangeState(i, change) => {
                let max_states = states.len();
                debug!(
                    "Changing state for track {} of {}: {:?}",
                    i, max_states, change
                );

                let state = states
                    .get_mut(i)
                    .expect("Event thread was given an illegal state index for ChangeState.");

                match change {
                    TrackStateChange::Mode(mut mode) => {
                        std::mem::swap(&mut state.playing, &mut mode);
                        if state.playing != mode {
                            global.fire_track_event(state.playing.as_track_event(), i);
                            if let Some(other_evts) = state.playing.also_fired_track_events() {
                                for evt in other_evts {
                                    global.fire_track_event(evt, i);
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
                            global.fire_track_event(TrackEvent::Loop, i);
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
                                global.fire_track_event(TrackEvent::Playable, i);
                            },
                            ReadyState::Preparing => {
                                global.fire_track_event(TrackEvent::Preparing, i);
                            },
                            ReadyState::Uninitialised => {},
                        }
                    },
                }
            },
            EventMessage::RemoveAllTracks => {
                info!("Event state for all tracks removed.");

                events.clear();
                states.clear();
                handles.clear();
            },
            EventMessage::Tick => {
                // NOTE: this should fire saved up blocks of state change evts.
                global.tick(&mut events, &mut states, &mut handles).await;

                let mut i = 0;
                while i < states.len() {
                    if states[i].playing.is_done() {
                        info!("Event state for track {} of {} removed.", i, events.len());

                        events.swap_remove(i);
                        states.swap_remove(i);
                        handles.swap_remove(i);
                    } else {
                        i += 1;
                    }
                }
            },
            EventMessage::Poison => break,
        }
    }

    trace!("Event thread exited.");
}

// Local patch: global handlers survive a restart of the event task.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        events::{CoreContext, CoreEvent, Event, EventContext, EventData, EventHandler},
        model::{id::UserId, payload::ClientDisconnect},
    };
    use async_trait::async_trait;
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
        let global = Arc::<AsyncMutex<GlobalEvents>>::default();
        let calls = Arc::new(AtomicUsize::new(0));

        let (tx, rx) = flume::unbounded();
        let first = tokio::spawn(runner(rx, global.clone()));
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
        let second = tokio::spawn(runner(rx, global));
        tx.send(client_disconnect()).unwrap();
        tx.send(EventMessage::Poison).unwrap();
        second.await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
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
