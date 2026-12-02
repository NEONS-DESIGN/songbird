#![allow(missing_docs)]

pub(crate) mod disposal;
pub mod error;
mod events;
pub mod message;
pub mod mixer;
#[cfg(feature = "receive")]
pub(crate) mod udp_rx;
pub(crate) mod ws;

use super::connection::{error::Error as ConnectionError, Connection};
use crate::{
    events::{
        context_data::{DisconnectKind, DisconnectReason},
        internal_data::{InternalConnect, InternalDisconnect},
        CoreContext,
    },
    Config,
    ConnectionInfo,
    FloatDuration,
};
use flume::{Receiver, Sender};
use message::*;
use tokio::{spawn, time::sleep as tsleep};
use tracing::{debug, instrument, trace, warn};

use super::dave_stats::DaveTxStats;
use std::sync::{Arc, RwLock, RwLockWriteGuard};

pub(crate) fn start(
    config: Config,
    rx: Receiver<CoreMessage>,
    tx: Sender<CoreMessage>,
    dave_tx_stats: Arc<DaveTxStats>,
) {
    spawn(async move {
        trace!("Driver started.");
        runner(config, rx, tx, dave_tx_stats).await;
        trace!("Driver finished.");
    });
}

fn start_internals(
    core: Sender<CoreMessage>,
    config: &Config,
    dave_tx_stats: Arc<DaveTxStats>,
) -> Interconnect {
    let (evt_tx, evt_rx) = flume::unbounded();
    let (mix_tx, mix_rx) = flume::unbounded();
    let global_events = Arc::default();

    let task_global_events = Arc::clone(&global_events);
    let task_mixer = mix_tx.downgrade();
    spawn(async move {
        trace!("Event processor started.");
        events::runner(evt_rx, task_global_events, task_mixer, false).await;
        trace!("Event processor finished.");
    });

    let ic = Interconnect {
        core,
        events: evt_tx,
        mixer: mix_tx,
        dave_tx_stats,
        global_events,
    };

    config.get_scheduler().new_mixer(config, ic.clone(), mix_rx);
    ic
}

#[instrument(skip(rx, tx, dave_tx_stats))]
async fn runner(
    mut config: Config,
    rx: Receiver<CoreMessage>,
    tx: Sender<CoreMessage>,
    dave_tx_stats: Arc<DaveTxStats>,
) {
    let mut next_config: Option<Config> = None;
    let mut connection: Option<Connection> = None;
    let mut interconnect = start_internals(tx, &config, dave_tx_stats);
    let mut retrying = None;
    let mut attempt_idx = 0;

    while let Ok(msg) = rx.recv_async().await {
        match msg {
            CoreMessage::ConnectWithResult(info, tx) => {
                config = if let Some(new_config) = next_config.take() {
                    drop(
                        interconnect
                            .mixer
                            .send(MixerMessage::SetConfig(new_config.clone())),
                    );
                    new_config
                } else {
                    config
                };

                if connection.as_ref().is_none_or(|conn| conn.info != info) {
                    // Only *actually* reconnect if the conn info changed, or we don't have an
                    // active connection.
                    // This allows the gateway component to keep sending join requests independent
                    // of driver failures.
                    connection = ConnectionRetryData::connect(tx, info, &mut attempt_idx)
                        .attempt(&mut retrying, &mut interconnect, &config)
                        .await;
                } else {
                    // No reconnection was attempted as there's a valid, identical connection;
                    // tell the outside listener that the operation was a success.
                    drop(tx.send(Ok(())));
                }
            },
            CoreMessage::RetryConnect(retry_idx) => {
                debug!("Retrying idx: {} (vs. {})", retry_idx, attempt_idx);
                if retry_idx == attempt_idx {
                    if let Some(progress) = retrying.take() {
                        connection = progress
                            .attempt(&mut retrying, &mut interconnect, &config)
                            .await;
                    }
                }
            },
            CoreMessage::Disconnect => {
                let last_conn = connection.take();
                drop(interconnect.mixer.send(MixerMessage::DropConn));
                drop(interconnect.mixer.send(MixerMessage::RebuildEncoder));

                if let Some(conn) = last_conn {
                    interconnect.send_event(EventMessage::FireCoreEvent(
                        CoreContext::DriverDisconnect(InternalDisconnect {
                            kind: DisconnectKind::Runtime,
                            reason: Some(DisconnectReason::Requested),
                            info: conn.info.clone(),
                        }),
                    ));
                }
            },
            CoreMessage::SignalWsClosure(ws_idx, ws_info, mut reason) => {
                // if idx is not a match, quash reason
                // (i.e., prevent users from mistakenly trying to reconnect for an *old* dead conn).
                // if it *is* a match, the conn needs to die!
                // (as the WS channel has truly given up the ghost).
                let conn = if ws_idx == attempt_idx {
                    drop(interconnect.mixer.send(MixerMessage::DropConn));
                    drop(interconnect.mixer.send(MixerMessage::RebuildEncoder));
                    connection.take()
                } else {
                    reason = None;
                    None
                };

                // Conn may have been unset earlier (i.e., in a deliberate disconnect).
                // If so, do not repropagate/repeat the disconnect event.
                if conn.is_some() {
                    interconnect.send_event(EventMessage::FireCoreEvent(
                        CoreContext::DriverDisconnect(InternalDisconnect {
                            kind: DisconnectKind::Runtime,
                            reason,
                            info: ws_info,
                        }),
                    ));
                }
            },
            CoreMessage::SetTrack(s) => {
                drop(interconnect.mixer.send(MixerMessage::SetTrack(s)));
            },
            CoreMessage::AddTrack(s) => {
                drop(interconnect.mixer.send(MixerMessage::AddTrack(s)));
            },
            CoreMessage::SetBitrate(b) => {
                drop(interconnect.mixer.send(MixerMessage::SetBitrate(b)));
            },
            CoreMessage::SetConfig(mut new_config) => {
                next_config = Some(new_config.clone());

                new_config.make_safe(&config, connection.is_some());

                drop(interconnect.mixer.send(MixerMessage::SetConfig(new_config)));
            },
            CoreMessage::AddEvent(evt) => {
                interconnect.send_event(EventMessage::AddGlobalEvent(evt));
            },
            CoreMessage::RemoveGlobalEvents => {
                interconnect.send_event(EventMessage::RemoveGlobalEvents);
            },
            CoreMessage::Mute(m) => {
                drop(interconnect.mixer.send(MixerMessage::SetMute(m)));
            },
            // Local patch: only resume for the current connection's WS task. A request
            // from an older one would otherwise resume (and replace the socket of) the
            // current connection.
            CoreMessage::Reconnect(ws_idx) if ws_idx != attempt_idx => {
                debug!(
                    "Ignoring reconnect from WS idx {} (vs. {})",
                    ws_idx, attempt_idx
                );
            },
            CoreMessage::Reconnect(_) => {
                if let Some(mut conn) = connection.take() {
                    // try once: if interconnect, try again.
                    // if still issue, full connect.
                    let info = conn.info.clone();

                    let full_connect = match conn.reconnect(&config).await {
                        Ok(()) => {
                            connection = Some(conn);
                            false
                        },
                        // Local patch: a resume only fails to reach the WS task. Restarting
                        // the event task would not revive it, and would drop every global
                        // event handler (e.g. DriverDisconnect), so do a full reconnect.
                        _ => true,
                    };

                    if full_connect {
                        connection = ConnectionRetryData::reconnect(info, &mut attempt_idx)
                            .attempt(&mut retrying, &mut interconnect, &config)
                            .await;
                    } else if let Some(ref connection) = &connection {
                        interconnect.send_event(EventMessage::FireCoreEvent(
                            CoreContext::DriverReconnect(InternalConnect {
                                info: connection.info.clone(),
                                ssrc: connection.ssrc,
                            }),
                        ));
                    }
                }
            },
            CoreMessage::FullReconnect =>
                if let Some(conn) = connection.take() {
                    let info = conn.info.clone();

                    connection = ConnectionRetryData::reconnect(info, &mut attempt_idx)
                        .attempt(&mut retrying, &mut interconnect, &config)
                        .await;
                },
            CoreMessage::RebuildInterconnect => {
                interconnect.restart_volatile_internals();
            },
            CoreMessage::Poison => break,
        }
    }

    trace!("Main thread exited");
    interconnect.poison_all();
}

struct ConnectionRetryData {
    flavour: ConnectionFlavour,
    attempts: u8,
    last_wait: Option<FloatDuration>,
    info: ConnectionInfo,
    idx: usize,
}

impl ConnectionRetryData {
    fn connect(
        tx: Sender<Result<(), ConnectionError>>,
        info: ConnectionInfo,
        idx_src: &mut usize,
    ) -> Self {
        Self::base(ConnectionFlavour::Connect(tx), info, idx_src)
    }

    fn reconnect(info: ConnectionInfo, idx_src: &mut usize) -> Self {
        Self::base(ConnectionFlavour::Reconnect, info, idx_src)
    }

    fn base(flavour: ConnectionFlavour, info: ConnectionInfo, idx_src: &mut usize) -> Self {
        *idx_src = idx_src.wrapping_add(1);

        Self {
            flavour,
            attempts: 0,
            last_wait: None,
            info,
            idx: *idx_src,
        }
    }

    async fn attempt(
        mut self,
        attempt_slot: &mut Option<Self>,
        interconnect: &mut Interconnect,
        config: &Config,
    ) -> Option<Connection> {
        match Connection::new(self.info.clone(), interconnect, config, self.idx).await {
            Ok(connection) => {
                match self.flavour {
                    ConnectionFlavour::Connect(tx) => {
                        // Other side may not be listening: this is fine.
                        drop(tx.send(Ok(())));

                        interconnect.send_event(EventMessage::FireCoreEvent(
                            CoreContext::DriverConnect(InternalConnect {
                                info: connection.info.clone(),
                                ssrc: connection.ssrc,
                            }),
                        ));
                    },
                    ConnectionFlavour::Reconnect => {
                        interconnect.send_event(EventMessage::FireCoreEvent(
                            CoreContext::DriverReconnect(InternalConnect {
                                info: connection.info.clone(),
                                ssrc: connection.ssrc,
                            }),
                        ));
                    },
                }

                Some(connection)
            },
            Err(why) => {
                debug!("Failed to connect for {:?}: {}", self.info.guild_id, why);
                if let Some(t) = config.driver_retry.retry_in(self.last_wait, self.attempts) {
                    let remote_ic = interconnect.clone();
                    let idx = self.idx;

                    spawn(async move {
                        tsleep(t.into()).await;
                        drop(remote_ic.core.send(CoreMessage::RetryConnect(idx)));
                    });

                    self.attempts += 1;
                    self.last_wait = Some(t);

                    debug!(
                        "Retrying connection for {:?} in {}s ({}/{:?})",
                        self.info.guild_id,
                        t.as_secs_f32(),
                        self.attempts,
                        config.driver_retry.retry_limit
                    );

                    *attempt_slot = Some(self);
                } else {
                    let reason = Some(DisconnectReason::from(&why));

                    // Local patch: giving up leaves no connection, but the mixer still
                    // held the old one (and the old WS task's sender, which kept that
                    // task alive), and kept mixing into it. Drop both, as a disconnect does.
                    drop(interconnect.mixer.send(MixerMessage::DropConn));
                    drop(interconnect.mixer.send(MixerMessage::Ws(None)));

                    match self.flavour {
                        ConnectionFlavour::Connect(tx) => {
                            // See above.
                            drop(tx.send(Err(why)));

                            interconnect.send_event(EventMessage::FireCoreEvent(
                                CoreContext::DriverDisconnect(InternalDisconnect {
                                    kind: DisconnectKind::Connect,
                                    reason,
                                    info: self.info,
                                }),
                            ));
                        },
                        ConnectionFlavour::Reconnect => {
                            interconnect.send_event(EventMessage::FireCoreEvent(
                                CoreContext::DriverDisconnect(InternalDisconnect {
                                    kind: DisconnectKind::Reconnect,
                                    reason,
                                    info: self.info,
                                }),
                            ));
                        },
                    }
                }

                None
            },
        }
    }
}

enum ConnectionFlavour {
    Connect(Sender<Result<(), ConnectionError>>),
    Reconnect,
}

/// Locks the shared DAVE session for writing, and returns whether it was destroyed.
///
/// Local patch: a panic elsewhere while holding the lock poisons it, and the
/// session may then hold half-updated MLS state. Instead of panicking with
/// `unwrap()` or reusing it, destroy the session (fail closed: with a non-zero
/// protocol version and no session, frames are withheld) and clear the poison.
/// Shared by the WS task, the mixer and the receive task so that all of them
/// follow the same policy; the WS task then recreates the session.
pub(crate) fn write_dave_session(
    dave_session: &RwLock<Option<davey::DaveSession>>,
) -> (RwLockWriteGuard<'_, Option<davey::DaveSession>>, bool) {
    match dave_session.write() {
        Ok(guard) => (guard, false),
        Err(poisoned) => {
            warn!("DAVE session lock was poisoned; destroying the session");
            let mut guard = poisoned.into_inner();
            *guard = None;
            dave_session.clear_poison();
            (guard, true)
        },
    }
}

// Local patch: tests for the driver's core.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        driver::{dave_stats::DaveTxStats, retry::Retry},
        id::{ChannelId, GuildId, UserId},
    };
    use std::num::NonZeroU8;

    const CHANNEL_ID: u64 = 1;
    const GUILD_ID: u64 = 2;
    const USER_ID: u64 = 3;
    const RETRY_LIMIT: NonZeroU8 = NonZeroU8::MIN;

    /// Connection info whose endpoint is not a valid host, so connecting fails at once.
    fn unreachable_info() -> ConnectionInfo {
        ConnectionInfo {
            channel_id: ChannelId::new(CHANNEL_ID),
            endpoint: "not a host".into(),
            guild_id: GuildId::new(GUILD_ID),
            session_id: "session".into(),
            token: "token".into(),
            user_id: UserId::new(USER_ID),
        }
    }

    /// Builds an `Interconnect` whose channels the test can observe.
    fn interconnect() -> (
        Interconnect,
        Receiver<CoreMessage>,
        Receiver<EventMessage>,
        Receiver<MixerMessage>,
    ) {
        let (core, core_rx) = flume::unbounded();
        let (events, events_rx) = flume::unbounded();
        let (mixer, mixer_rx) = flume::unbounded();

        let interconnect = Interconnect {
            core,
            events,
            mixer,
            dave_tx_stats: Arc::new(DaveTxStats::default()),
            global_events: Arc::default(),
        };

        (interconnect, core_rx, events_rx, mixer_rx)
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn giving_up_reconnecting_drops_the_mixer_connection() {
        let (mut interconnect, _core_rx, _events_rx, mixer_rx) = interconnect();
        let config = Config::default().driver_retry(Retry {
            retry_limit: Some(RETRY_LIMIT),
            ..Default::default()
        });
        let mut attempt_idx = 0;
        let mut retrying = None;

        // The last retry allowed.
        let mut progress = ConnectionRetryData::reconnect(unreachable_info(), &mut attempt_idx);
        progress.attempts = RETRY_LIMIT.get();

        let connection = progress
            .attempt(&mut retrying, &mut interconnect, &config)
            .await;

        assert!(connection.is_none());
        assert!(retrying.is_none());
        assert!(matches!(mixer_rx.try_recv(), Ok(MixerMessage::DropConn)));
        assert!(matches!(mixer_rx.try_recv(), Ok(MixerMessage::Ws(None))));
        assert!(mixer_rx.is_empty());
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn retrying_keeps_the_mixer_connection() {
        let (mut interconnect, _core_rx, _events_rx, mixer_rx) = interconnect();
        let config = Config::default().driver_retry(Retry {
            retry_limit: Some(RETRY_LIMIT),
            ..Default::default()
        });
        let mut attempt_idx = 0;
        let mut retrying = None;

        let connection = ConnectionRetryData::reconnect(unreachable_info(), &mut attempt_idx)
            .attempt(&mut retrying, &mut interconnect, &config)
            .await;

        assert!(connection.is_none());
        assert!(retrying.is_some());
        assert!(mixer_rx.is_empty());
    }
}
