use super::message::*;
use crate::{
    events::{EventStore, GlobalEvents, TrackEvent},
    tracks::{ReadyState, TrackHandle, TrackState},
};
use flume::Receiver;
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info, instrument, trace};

/// Local patch: `global` is shared with the `Interconnect`, so a task restarted after this
/// one died keeps the global handlers. The lock is taken once for the task's lifetime (no
/// per-message cost); a dead task releases it, including when it panicked.
#[instrument(skip(evt_rx, global))]
pub(crate) async fn runner(evt_rx: Receiver<EventMessage>, global: Arc<AsyncMutex<GlobalEvents>>) {
    let mut global = global.lock_owned().await;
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
}
