use super::{message::*, write_dave_session};
use crate::{
    driver::tasks::error::DaveReinitError,
    events::{context_data::DisconnectReason, CoreContext},
    model::{
        payload::{Heartbeat, Speaking},
        CloseCode as VoiceCloseCode,
        Event as GatewayEvent,
        FromPrimitive,
        SpeakingState,
    },
    ws::{Error as WsError, WsStream},
    ConnectionInfo,
};
use flume::{Receiver, Sender};
use futures::FutureExt;
use rand::{distr::Uniform, RngExt};
use serenity_voice_model::{
    id::UserId,
    payload::{
        DaveMlsCommitWelcome,
        DaveMlsInvalidCommitWelcome,
        DaveMlsKeyPackage,
        DaveMlsProposalsOperationType,
        DaveTransitionReady,
    },
};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    num::NonZeroU16,
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc,
        RwLock,
        RwLockWriteGuard,
    },
    time::Duration,
};
use tokio::{
    select,
    time::{sleep_until, timeout, Instant},
};
#[cfg(feature = "tungstenite")]
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tracing::{debug, info, instrument, trace, warn};

/// Local patch: heartbeats in a row left without an ACK before the socket is
/// treated as dead and resumed.
const MAX_MISSED_HEARTBEAT_ACKS: u32 = 2;

/// Local patch: the voice heartbeat interval Discord documents, used when the
/// gateway sends a zero or invalid one.
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(41_250);

const MILLIS_PER_SEC: f64 = 1000.0;

pub(crate) struct AuxNetwork {
    rx: Receiver<WsMessage>,
    ws_client: WsStream,
    dont_send: bool,

    ssrc: u32,
    heartbeat_interval: Duration,

    speaking: SpeakingState,
    // Local patch: the speaking state last sent successfully, i.e. the one the voice
    // gateway knows. A change made while the socket was dead differs from it.
    announced_speaking: SpeakingState,
    last_heartbeat_nonce: Option<u64>,
    // Local patch: heartbeats in a row sent while the previous one was unacked.
    missed_acks: u32,

    attempt_idx: usize,
    info: ConnectionInfo,

    // Local patch: the DAVE state and its handling live in `DaveState`, which
    // queues its replies in `outbox` for this task to send.
    dave: DaveState,
    outbox: Vec<Outgoing>,

    #[cfg(feature = "receive")]
    ssrc_signalling: Arc<SsrcTracker>,
}

impl AuxNetwork {
    pub(crate) fn new(
        evt_rx: Receiver<WsMessage>,
        ws_client: WsStream,
        ssrc: u32,
        heartbeat_interval: f64,
        attempt_idx: usize,
        info: ConnectionInfo,
        dave_session: Arc<RwLock<Option<davey::DaveSession>>>,
        dave_protocol_version: Arc<AtomicU16>,
        #[cfg(feature = "receive")] ssrc_signalling: Arc<SsrcTracker>,
    ) -> Self {
        let dave = DaveState::new(
            dave_session,
            dave_protocol_version,
            info.user_id.get(),
            info.channel_id.get(),
        );

        Self {
            rx: evt_rx,
            ws_client,
            dont_send: false,

            ssrc,
            heartbeat_interval: heartbeat_interval_from_millis(heartbeat_interval),

            speaking: SpeakingState::empty(),
            announced_speaking: SpeakingState::empty(),
            last_heartbeat_nonce: None,
            missed_acks: 0,

            attempt_idx,
            info,

            dave,
            outbox: Vec::new(),

            #[cfg(feature = "receive")]
            ssrc_signalling,
        }
    }

    #[instrument(skip(self))]
    async fn run(&mut self, interconnect: &mut Interconnect) {
        let mut next_heartbeat = Instant::now() + self.heartbeat_interval;

        loop {
            let mut ws_error = false;
            let mut should_reconnect = false;
            let mut ws_reason = None;

            let hb = sleep_until(next_heartbeat);

            select! {
                // Biased polling (polling from top to bottom) is needed to process WebSocket events
                // queued in the initial handshake (messages before SessionDescription). One of the
                // events queued is ClientsConnect, which is needed to correctly keep track of
                // recognized_user_ids and to correctly process DaveMlsProposals.
                biased;

                () = hb => {
                    ws_error = match self.send_heartbeat().await {
                        Err(e) => {
                            should_reconnect = ws_error_is_not_final(&e);
                            ws_reason = Some((&e).into());
                            true
                        },
                        _ => false,
                    };

                    // Local patch: notice a DAVE session the mixer destroyed even when no
                    // DAVE event arrives, as frames are withheld until it is replaced.
                    if !ws_error && self.dave.recover_lost_session(&mut self.outbox) {
                        ws_error = match self.flush_outbox().await {
                            Err(e) => {
                                should_reconnect = ws_error_is_not_final(&e);
                                ws_reason = Some((&e).into());
                                true
                            },
                            _ => false,
                        };
                    }

                    next_heartbeat = self.next_heartbeat();
                }
                inner_msg = self.rx.recv_async() => {
                    match inner_msg {
                        Ok(WsMessage::Ws(data)) => {
                            self.ws_client = *data;
                            next_heartbeat = self.next_heartbeat();
                            self.dont_send = false;
                            // Local patch: the old socket's heartbeat can no longer be acked.
                            self.last_heartbeat_nonce = None;
                            self.missed_acks = 0;

                            // Local patch: send the replies held while the old socket was dead.
                            ws_error |= match self.flush_outbox().await {
                                Err(e) => {
                                    should_reconnect = ws_error_is_not_final(&e);
                                    ws_reason = Some((&e).into());
                                    true
                                },
                                _ => false,
                            };

                            // Local patch: a change made while the old socket was dead was
                            // only recorded, so tell the new socket we are speaking, or that
                            // we stopped if the gateway was last told we were speaking.
                            let unannounced = self.speaking != self.announced_speaking;
                            if !ws_error && (!self.speaking.is_empty() || unannounced) {
                                ws_error |= match self.send_speaking().await {
                                    Err(e) => {
                                        should_reconnect = ws_error_is_not_final(&e);
                                        ws_reason = Some((&e).into());
                                        true
                                    },
                                    _ => false,
                                };
                            }
                        },
                        Ok(WsMessage::ReplaceInterconnect(i)) => {
                            *interconnect = i;
                        },
                        Ok(WsMessage::SetKeepalive(keepalive)) => {
                            self.heartbeat_interval = heartbeat_interval_from_millis(keepalive);
                            next_heartbeat = self.next_heartbeat();
                        },
                        Ok(WsMessage::Speaking(is_speaking)) => {
                            // Local patch: always record the wanted state, even while the
                            // socket is dead; it is sent once a new socket is installed.
                            let changed = self.speaking.contains(SpeakingState::MICROPHONE) != is_speaking;

                            if changed {
                                self.speaking.set(SpeakingState::MICROPHONE, is_speaking);
                                info!("Changing to {:?}", self.speaking);
                            }

                            if changed && !self.dont_send {
                                let ssu_status = self.send_speaking().await;

                                ws_error |= match ssu_status {
                                    Err(e) => {
                                        should_reconnect = ws_error_is_not_final(&e);
                                        ws_reason = Some((&e).into());
                                        true
                                    },
                                    _ => false,
                                }
                            }
                        },
                        Ok(WsMessage::Deliver(msg)) => {
                            ws_error |= match self.process_ws(interconnect, msg).await {
                                Err(e) => {
                                    should_reconnect = ws_error_is_not_final(&e);
                                    ws_reason = Some((&e).into());
                                    true
                                }
                                _ => false,
                            }
                        },
                        Err(flume::RecvError::Disconnected) => {
                            break;
                        },
                    }
                }
                ws_msg = self.ws_client.recv_event_no_timeout(), if !self.dont_send => {
                    ws_error = match ws_msg {
                        Err(e) => {
                            should_reconnect = ws_error_is_not_final(&e);
                            ws_reason = Some((&e).into());
                            true
                        },
                        Ok(Some(msg)) => {
                            match self.process_ws(interconnect, msg).await {
                                Err(e) => {
                                    should_reconnect = ws_error_is_not_final(&e);
                                    ws_reason = Some((&e).into());
                                    true
                                },
                                _ => false
                            }
                        },
                        _ => false,
                    };
                }
            }

            if ws_error {
                self.dont_send = true;

                if should_reconnect {
                    drop(
                        interconnect
                            .core
                            .send(CoreMessage::Reconnect(self.attempt_idx)),
                    );
                } else {
                    drop(interconnect.core.send(CoreMessage::SignalWsClosure(
                        self.attempt_idx,
                        self.info.clone(),
                        ws_reason,
                    )));
                    break;
                }
            }
        }
    }

    /// Local patch: sends the current speaking state, shared by changes and by a
    /// socket swap.
    async fn send_speaking(&mut self) -> Result<(), WsError> {
        let event = GatewayEvent::from(Speaking {
            delay: Some(0),
            speaking: self.speaking,
            ssrc: self.ssrc,
            user_id: None,
        });

        send_within(self.heartbeat_interval, self.ws_client.send_json(&event)).await?;
        self.announced_speaking = self.speaking;

        Ok(())
    }

    fn next_heartbeat(&self) -> Instant {
        Instant::now() + self.heartbeat_interval
    }

    async fn send_heartbeat(&mut self) -> Result<(), WsError> {
        // Discord have suddenly, mysteriously, started rejecting
        // ints-as-strings. Keep JS happy here, I suppose...
        const JS_MAX_INT: u64 = (1u64 << 53) - 1;

        // Local patch: nothing is sent on a dead socket, so no ACK can be missed.
        if self.dont_send {
            return Ok(());
        }

        // Local patch: a socket that stopped answering heartbeats is dead even if it
        // was never closed, so resume instead of waiting forever.
        if let Some(nonce) = self.last_heartbeat_nonce {
            self.missed_acks += 1;

            if self.missed_acks >= MAX_MISSED_HEARTBEAT_ACKS {
                warn!(
                    "No ACK for {} heartbeats in a row (last nonce {nonce}); reconnecting.",
                    self.missed_acks
                );
                return Err(WsError::WsClosed(None));
            }
        }

        let nonce_range =
            Uniform::new(0, JS_MAX_INT).expect("uniform range is finite and nonempty");
        let nonce = rand::rng().sample(nonce_range);

        trace!("Sent heartbeat {:?}", self.speaking);

        let heartbeat = GatewayEvent::from(Heartbeat { nonce });
        send_within(
            self.heartbeat_interval,
            self.ws_client.send_json(&heartbeat),
        )
        .await?;

        // Local patch: only a heartbeat actually sent awaits an ACK.
        self.last_heartbeat_nonce = Some(nonce);

        Ok(())
    }

    async fn process_ws(
        &mut self,
        interconnect: &Interconnect,
        value: GatewayEvent,
    ) -> Result<(), WsError> {
        match value {
            GatewayEvent::Speaking(ev) => {
                #[cfg(feature = "receive")]
                if let Some(user_id) = &ev.user_id {
                    self.ssrc_signalling.user_ssrc_map.insert(*user_id, ev.ssrc);
                    self.ssrc_signalling.ssrc_user_map.insert(ev.ssrc, *user_id);
                }

                drop(interconnect.events.send(EventMessage::FireCoreEvent(
                    CoreContext::SpeakingStateUpdate(ev),
                )));
            },
            GatewayEvent::ClientConnect(ev) => {
                debug!("Received discontinued ClientConnect: {:?}", ev);
            },
            GatewayEvent::ClientDisconnect(ev) => {
                #[cfg(feature = "receive")]
                {
                    self.ssrc_signalling.disconnected_users.insert(ev.user_id);
                }

                self.dave.forget_user(ev.user_id);

                drop(interconnect.events.send(EventMessage::FireCoreEvent(
                    CoreContext::ClientDisconnect(ev),
                )));
            },
            GatewayEvent::ClientsConnect(ev) => {
                self.dave.recognize_users(&ev.user_ids);
            },
            GatewayEvent::HeartbeatAck(ev) => {
                // Local patch: any ACK shows the socket is alive.
                self.missed_acks = 0;

                if let Some(nonce) = self.last_heartbeat_nonce.take() {
                    if ev.nonce == nonce {
                        trace!("Heartbeat ACK received.");
                    } else {
                        warn!(
                            "Heartbeat nonce mismatch! Expected {}, saw {}.",
                            nonce, ev.nonce
                        );
                    }
                }
            },
            other => {
                // Local patch: DAVE events are handled synchronously by `DaveState`,
                // whose replies are sent below.
                if let Some(other) = self.dave.process_event(other, &mut self.outbox) {
                    trace!("Received other websocket data: {:?}", other);
                }
            },
        }

        self.flush_outbox().await
    }

    /// Sends the replies queued by the DAVE handling.
    ///
    /// Local patch: while the socket is dead (`dont_send`), e.g. for events delivered
    /// during a resume, replies are held until the new socket is installed instead
    /// of being lost on the dead one. A reply that failed to send stays queued.
    async fn flush_outbox(&mut self) -> Result<(), WsError> {
        if self.dont_send {
            return Ok(());
        }

        let mut sent = 0;
        let mut result = Ok(());
        let limit = self.heartbeat_interval;

        for message in &self.outbox {
            let status = match message {
                Outgoing::Json(event) => send_within(limit, self.ws_client.send_json(event)).await,
                Outgoing::Binary(event) =>
                    send_within(limit, self.ws_client.send_binary(event)).await,
            };

            match status {
                Ok(()) => sent += 1,
                // Not a socket failure: retrying would never succeed.
                Err(e @ (WsError::Json(_) | WsError::Binary(_))) => {
                    warn!(error = ?e, "dropping a reply that could not be serialised");
                    sent += 1;
                },
                Err(e) => {
                    result = Err(e);
                    break;
                },
            }
        }

        self.outbox.drain(..sent);

        result
    }
}

/// A message to send to the voice gateway.
///
/// Local patch: lets the DAVE handling queue its replies instead of sending them,
/// so it runs (and can be tested) without a websocket.
#[derive(Debug)]
pub(crate) enum Outgoing {
    Json(GatewayEvent),
    Binary(GatewayEvent),
}

/// The DAVE (E2EE) state of one voice connection.
///
/// Local patch: split out of `AuxNetwork` so the handling of DAVE events is
/// synchronous and testable. Replies are pushed to an outbox.
pub(crate) struct DaveState {
    session: Arc<RwLock<Option<davey::DaveSession>>>,
    protocol_version: Arc<AtomicU16>,
    // Local patch: the version being negotiated, which the session is built for.
    // The first epoch (opcode 24) only changes this one: the shared
    // `protocol_version`, which the mixer reads to choose between plaintext and
    // E2EE, changes once a transition is executed (opcode 22). Until then frames are
    // sent as before, instead of being withheld for want of a key.
    negotiated_version: u16,
    pending_transitions: HashMap<u16, u16>,
    recognized_user_ids: HashSet<UserId>,
    user_id: u64,
    channel_id: u64,
    // Local patch: set when the session was destroyed because its lock was poisoned.
    session_lost: bool,
    // Local patch: the last external sender (opcode 25), kept even without a session.
    // `DaveSession::new` starts without one (only `reinit` keeps it), so a session
    // created later (on the first epoch, or to replace a destroyed one) gets it from
    // here. Otherwise every welcome fails with `NoExternalSender` and no key is found.
    external_sender: Option<Vec<u8>>,
}

impl DaveState {
    pub(crate) fn new(
        session: Arc<RwLock<Option<davey::DaveSession>>>,
        protocol_version: Arc<AtomicU16>,
        user_id: u64,
        channel_id: u64,
    ) -> Self {
        let mut recognized_user_ids = HashSet::new();

        recognized_user_ids.insert(UserId(user_id));
        let negotiated_version = protocol_version.load(Ordering::Relaxed);

        Self {
            session,
            protocol_version,
            negotiated_version,
            pending_transitions: HashMap::new(),
            recognized_user_ids,
            user_id,
            channel_id,
            session_lost: false,
            external_sender: None,
        }
    }

    fn recognize_users(&mut self, user_ids: &[UserId]) {
        self.recognized_user_ids.extend(user_ids);
    }

    fn forget_user(&mut self, user_id: UserId) {
        self.recognized_user_ids.remove(&user_id);
    }

    /// Handles a DAVE event, pushing any replies to `outbox`.
    ///
    /// Returns the event back if it is not one handled here.
    pub(crate) fn process_event(
        &mut self,
        value: GatewayEvent,
        outbox: &mut Vec<Outgoing>,
    ) -> Option<GatewayEvent> {
        // Local patch: a panic elsewhere may leave the session half-updated. Once it
        // has been destroyed, start over instead of acting on this event, and drop
        // any reply that was based on the destroyed session. The first epoch starts
        // over by itself.
        let starts_over = matches!(&value, GatewayEvent::DavePrepareEpoch(ev) if ev.epoch == 1);
        if !starts_over && self.recover_lost_session(outbox) {
            return None;
        }

        let queued = outbox.len();
        let rest = self.handle_event(value, outbox);

        if self.session_lost {
            outbox.truncate(queued);
            self.replace_lost_session(outbox);
        }

        rest
    }

    fn handle_event(
        &mut self,
        value: GatewayEvent,
        outbox: &mut Vec<Outgoing>,
    ) -> Option<GatewayEvent> {
        match value {
            GatewayEvent::DavePrepareTransition(ev) => {
                // Local patch: on failure we would keep the old key while others
                // switch, so report it and start over instead of saying we are ready.
                // Only a prepared transition is registered.
                if !self.prepare_transition(ev.transition_id, ev.protocol_version) {
                    self.reject_transition(ev.transition_id, outbox);
                    return None;
                }

                self.pending_transitions
                    .insert(ev.transition_id, ev.protocol_version);

                if ev.transition_id == 0 {
                    // davey applies transition 0 while preparing it.
                    self.execute_transition(ev.transition_id);
                } else {
                    if ev.protocol_version == 0 {
                        if let Some(ref mut dave_session) = *self.write_session() {
                            dave_session.set_passthrough_mode(true, Some(120));
                        }
                    }

                    outbox.push(Outgoing::Json(GatewayEvent::from(DaveTransitionReady {
                        transition_id: ev.transition_id,
                        protocol_version: ev.protocol_version,
                    })));
                }
            },
            GatewayEvent::DaveExecuteTransition(ev) => {
                self.execute_transition(ev.transition_id);
            },
            GatewayEvent::DavePrepareEpoch(ev) if ev.epoch == 1 => {
                // Local patch: the shared version only changes on execution.
                self.negotiated_version = ev.protocol_version;
                if let Err(e) = self.reinit(outbox) {
                    warn!(error = ?e, "failed to reinitialize DAVE session");
                }
            },
            GatewayEvent::DaveMlsExternalSender(ev) => {
                if let Some(ref mut dave_session) = *self.write_session() {
                    if let Err(e) = dave_session.set_external_sender(&ev.external_sender) {
                        warn!(error = ?e, "error setting MLS external sender");
                    }
                }

                // Local patch: also kept for a session created later.
                self.external_sender = Some(ev.external_sender);
            },
            GatewayEvent::DaveMlsProposals(ev) => {
                let operation_type = match ev.operation_type {
                    DaveMlsProposalsOperationType::Append => davey::ProposalsOperationType::APPEND,
                    DaveMlsProposalsOperationType::Revoke => davey::ProposalsOperationType::REVOKE,
                };
                let recognized_user_ids = self.recognized_user_id_list();
                let result = if let Some(ref mut dave_session) = *self.write_session() {
                    match dave_session.process_proposals(
                        operation_type,
                        &ev.proposals,
                        Some(&recognized_user_ids),
                    ) {
                        Ok(result) => result,
                        Err(e) => {
                            warn!(error = ?e, "error processing MLS proposals");
                            None
                        },
                    }
                } else {
                    None
                };

                if let Some(commit_welcome) = result {
                    outbox.push(Outgoing::Binary(GatewayEvent::from(DaveMlsCommitWelcome {
                        commit: commit_welcome.commit,
                        welcome: commit_welcome.welcome,
                    })));
                }
            },
            GatewayEvent::DaveMlsAnnounceCommitTransition(ev) => {
                match self.process_commit(&ev.commit_message) {
                    Some(Ok(true)) => {
                        self.prepare_joined_transition(ev.transition_id, outbox);
                    },
                    Some(Ok(false)) => {
                        debug!("MLS commit ignored (transition ID: {})", ev.transition_id);
                    },
                    Some(Err(e)) => {
                        warn!("MLS commit errored: {e:?}");
                        self.reject_transition(ev.transition_id, outbox);
                    },
                    None => {},
                }
            },
            GatewayEvent::DaveMlsWelcome(ev) => match self.process_welcome(&ev.welcome) {
                Some(Ok(())) => {
                    self.prepare_joined_transition(ev.transition_id, outbox);
                },

                Some(Err(e)) => {
                    warn!("MLS welcome errored: {e:?}");
                    self.reject_transition(ev.transition_id, outbox);
                },
                None => {},
            },
            other => return Some(other),
        }

        None
    }

    /// Locks the session for writing, noting whether it had to be destroyed.
    fn write_session(&mut self) -> RwLockWriteGuard<'_, Option<davey::DaveSession>> {
        let (guard, lost) = write_dave_session(&self.session);
        self.session_lost |= lost;
        guard
    }

    /// Local patch: starts over if the session was destroyed, here or by the mixer
    /// (which sets it to `None` and clears the poison). A missing session while the
    /// negotiated protocol version is not 0 therefore counts as destroyed too.
    /// Returns whether it started over.
    pub(crate) fn recover_lost_session(&mut self, outbox: &mut Vec<Outgoing>) -> bool {
        let missing = self.write_session().is_none();

        if missing && self.negotiated_version != 0 {
            self.session_lost = true;
        }

        if !self.session_lost {
            return false;
        }

        self.replace_lost_session(outbox);
        true
    }

    /// Local patch: starts over after the session was destroyed, with a fresh one
    /// and key package. The protocol version is kept on purpose: with a non-zero
    /// version and no key, frames are withheld, while version 0 means plaintext.
    fn replace_lost_session(&mut self, outbox: &mut Vec<Outgoing>) {
        self.session_lost = false;

        if let Err(e) = self.reinit(outbox) {
            warn!(error = ?e, "failed to replace the destroyed DAVE session");
        }
    }

    /// Includes our own ID, which is added when this state is created.
    fn recognized_user_id_list(&self) -> Vec<u64> {
        self.recognized_user_ids.iter().map(|u| u.0).collect()
    }

    /// Returns `Some(Ok(true))` if the transition should be prepared, or
    /// `Some(Ok(false))` if davey ignored the commit.
    fn process_commit(
        &mut self,
        commit_message: &[u8],
    ) -> Option<Result<bool, davey::errors::ProcessCommitError>> {
        let mut dave_session_lock = self.write_session();
        let dave_session = (*dave_session_lock).as_mut()?;

        Some(dave_session.process_commit(commit_message))
    }

    fn process_welcome(
        &mut self,
        welcome: &[u8],
    ) -> Option<Result<(), davey::errors::ProcessWelcomeError>> {
        let recognized_user_ids = self.recognized_user_id_list();

        let mut dave_session_lock = self.write_session();
        let dave_session = (*dave_session_lock).as_mut()?;

        Some(dave_session.process_welcome(welcome, Some(&recognized_user_ids)))
    }

    /// Prepares a transition in the DAVE session, logging any failure.
    ///
    /// The encryption key only changes once the transition is executed
    /// (immediately for transition ID 0).
    ///
    /// Local patch: returns whether it succeeded (or there is no session to prepare).
    fn prepare_transition(&mut self, transition_id: u16, protocol_version: u16) -> bool {
        if let Some(ref mut dave_session) = *self.write_session() {
            if let Err(e) = dave_session.prepare_transition(transition_id, protocol_version) {
                warn!(error = ?e, "failed to prepare DAVE transition {transition_id}");
                return false;
            }
        }

        true
    }

    /// Local patch: reports a commit, welcome or transition we could not apply
    /// (opcode 31), so the voice gateway re-adds us, and starts over with a fresh
    /// key package.
    fn reject_transition(&mut self, transition_id: u16, outbox: &mut Vec<Outgoing>) {
        // Local patch: the rejected transition must not be executed later.
        self.pending_transitions.remove(&transition_id);

        outbox.push(Outgoing::Json(GatewayEvent::from(
            DaveMlsInvalidCommitWelcome { transition_id },
        )));

        if let Err(e) = self.reinit(outbox) {
            warn!(error = ?e, "failed to reinitialize DAVE session");
        }
    }

    /// Prepares the transition announced with a commit or welcome we accepted,
    /// and tells the voice gateway we are ready for it (unless its ID is 0).
    fn prepare_joined_transition(&mut self, transition_id: u16, outbox: &mut Vec<Outgoing>) {
        // Local patch: the group joined is the one of the negotiated version.
        let protocol_version = self.negotiated_version;

        // Local patch: never say we are ready for a transition we failed to prepare.
        if !self.prepare_transition(transition_id, protocol_version) {
            self.reject_transition(transition_id, outbox);
            return;
        }

        if transition_id != 0 {
            self.pending_transitions
                .insert(transition_id, protocol_version);
            outbox.push(Outgoing::Json(GatewayEvent::from(DaveTransitionReady {
                transition_id,
                protocol_version,
            })));
        }
    }

    fn reinit(&mut self, outbox: &mut Vec<Outgoing>) -> Result<(), DaveReinitError> {
        // Local patch: drop transitions to version 0 prepared for the old group: a
        // stale `(id, 0)` executed later would set version 0, which means plaintext.
        // Keep upgrades: dropping one would leave version 0 when the gateway expects
        // E2EE, while executing it sets a non-zero version, and with no usable key
        // yet frames are withheld (fail closed).
        self.pending_transitions.retain(|_, version| *version != 0);

        // Local patch: build the session for the version being negotiated.
        let protocol_version = self.negotiated_version;

        if let Some(dave_protocol_version) = NonZeroU16::new(protocol_version) {
            let key_package = reinit_or_create_dave_session(
                &self.session,
                dave_protocol_version,
                self.user_id,
                self.channel_id,
                self.external_sender.as_deref(),
            )?;

            outbox.push(Outgoing::Binary(GatewayEvent::DaveMlsKeyPackage(
                DaveMlsKeyPackage { key_package },
            )));
        } else if let Some(ref mut dave_session) = *self.write_session() {
            dave_session.reset()?;
            dave_session.set_passthrough_mode(true, Some(10));
        }

        Ok(())
    }

    fn execute_transition(&mut self, transition_id: u16) {
        let Some(new_version) = self.pending_transitions.get(&transition_id).copied() else {
            warn!("Received DaveExecuteTransition for unknown transition ID {transition_id}");
            self.adopt_negotiated_upgrade();
            return;
        };
        let old_version = self.protocol_version.load(Ordering::Relaxed);

        self.protocol_version.store(new_version, Ordering::Relaxed);
        self.negotiated_version = new_version;

        if let Some(ref mut dave_session) = *self.write_session() {
            // davey already applied transition 0 while preparing it.
            if transition_id > 0 {
                match dave_session.execute_transition(transition_id) {
                    Ok(true) => {},
                    // Local patch: davey had nothing prepared, so the key did not change.
                    Ok(false) => {
                        warn!("DAVE transition {transition_id} was not prepared in the session");
                    },
                    Err(e) => {
                        warn!(error = ?e, "failed to execute DAVE transition {transition_id}");
                    },
                }
            }

            // Upgraded from transport-only encryption
            // Local patch: `false` keeps accepting unencrypted frames only for the expiry
            // (10 s), as libdave does. With `true` davey ignores the expiry, so received
            // plaintext stayed accepted for good after the upgrade.
            if transition_id > 0 && old_version == 0 && new_version != 0 {
                dave_session.set_passthrough_mode(false, Some(10));
            }
        }

        self.pending_transitions.remove(&transition_id);
    }

    /// Local patch: on the execution of a transition we did not prepare (e.g. we
    /// rejected its commit) while a non-zero version is being negotiated, the others
    /// have moved to that version without us. Use it anyway, so that frames are
    /// withheld until we are added back (fail closed) instead of sent in plaintext.
    fn adopt_negotiated_upgrade(&mut self) {
        let current_version = self.protocol_version.load(Ordering::Relaxed);

        if self.negotiated_version != 0 && self.negotiated_version != current_version {
            warn!(
                "Using DAVE protocol version {} without a key until added back",
                self.negotiated_version
            );
            self.protocol_version
                .store(self.negotiated_version, Ordering::Relaxed);
        }
    }
}

#[instrument(skip(interconnect, aux))]
pub(crate) async fn runner(mut interconnect: Interconnect, mut aux: AuxNetwork) {
    trace!("WS thread started.");
    // Local patch: the driver's core keeps the same sender for the life of the driver.
    let core = interconnect.core.clone();
    let attempt_idx = aux.attempt_idx;
    let info = aux.info.clone();

    report_panic(aux.run(&mut interconnect), &core, attempt_idx, info).await;
    trace!("WS thread finished.");
}

/// Runs the WS task's loop, reporting a panic in it to the driver's core.
///
/// Local patch: nobody awaits the WS task, so a panic used to end it silently while
/// the connection looked alive. It is reported as a closure of this attempt, like a
/// final close code, so the driver drops the connection and fires a disconnect
/// (`DisconnectReason::Internal`). The core ignores it for an older attempt.
async fn report_panic(
    run: impl Future<Output = ()>,
    core: &Sender<CoreMessage>,
    attempt_idx: usize,
    info: ConnectionInfo,
) {
    if AssertUnwindSafe(run).catch_unwind().await.is_err() {
        warn!("WS task panicked; signalling the connection as closed.");
        drop(core.send(CoreMessage::SignalWsClosure(
            attempt_idx,
            info,
            Some(DisconnectReason::Internal),
        )));
    }
}

/// Waits for a send on the websocket for at most `limit`.
///
/// Local patch: a send on a half-dead TCP connection may never complete, which
/// stopped the WS task, and with it the detection of missed heartbeat ACKs. A send
/// that takes longer than a heartbeat interval (the `limit` passed by the WS task)
/// is treated as a closure without a status, which resumes the connection.
async fn send_within(
    limit: Duration,
    send: impl Future<Output = Result<(), WsError>>,
) -> Result<(), WsError> {
    timeout(limit, send).await.unwrap_or_else(|_| {
        warn!("Websocket send did not complete within {limit:?}; treating it as closed.");
        Err(WsError::WsClosed(None))
    })
}

/// Converts the heartbeat interval sent by the voice gateway (in milliseconds).
///
/// Local patch: `Duration::from_secs_f64` panics on a negative or non-finite value,
/// and a zero interval would send heartbeats in a hot loop.
fn heartbeat_interval_from_millis(millis: f64) -> Duration {
    match Duration::try_from_secs_f64(millis / MILLIS_PER_SEC) {
        Ok(interval) if !interval.is_zero() => interval,
        _ => {
            warn!(
                "Invalid heartbeat interval {millis}ms; using {:?}.",
                DEFAULT_HEARTBEAT_INTERVAL
            );
            DEFAULT_HEARTBEAT_INTERVAL
        },
    }
}

fn ws_error_is_not_final(err: &WsError) -> bool {
    match err {
        #[cfg(feature = "tungstenite")]
        WsError::WsClosed(Some(frame)) => match frame.code {
            CloseCode::Library(l) =>
                if let Some(code) = VoiceCloseCode::from_u16(l) {
                    code.should_resume()
                } else {
                    true
                },
            _ => true,
        },
        #[cfg(feature = "tws")]
        WsError::WsClosed(Some(code)) => match (*code).into() {
            code @ 4000..=4999_u16 =>
                if let Some(code) = VoiceCloseCode::from_u16(code) {
                    code.should_resume()
                } else {
                    true
                },
            _ => true,
        },
        e => {
            debug!("Error sending/receiving ws {:?}.", e);
            true
        },
    }
}

/// Reinitialises the shared DAVE session, or creates it if there is none, and
/// returns a fresh key package to announce.
///
/// Local patch: a created session is given `external_sender` (the payload of the
/// last opcode 25), which `reinit` keeps by itself but `DaveSession::new` does not.
fn reinit_or_create_dave_session(
    dave_session: &RwLock<Option<davey::DaveSession>>,
    dave_protocol_version: NonZeroU16,
    user_id: u64,
    channel_id: u64,
    external_sender: Option<&[u8]>,
) -> Result<Vec<u8>, DaveReinitError> {
    // Local patch: take the write lock once. The guard of an `if let` scrutinee
    // lives until the end of its `else` block, so locking again there deadlocked.
    let (mut guard, _) = write_dave_session(dave_session);

    if let Some(ref mut session) = *guard {
        session.reinit(dave_protocol_version, user_id, channel_id, None)?;
        Ok(session.create_key_package()?)
    } else {
        let mut session =
            davey::DaveSession::new(dave_protocol_version, user_id, channel_id, None)?;

        // Local patch: without it, a welcome into this session cannot be processed.
        // A failure is only logged: the key package is still announced, and a later
        // opcode 25 sets the external sender again.
        if let Some(external_sender) = external_sender {
            if let Err(e) = session.set_external_sender(external_sender) {
                warn!(error = ?e, "failed to set the MLS external sender on a new DAVE session");
            }
        }

        let key_package = session.create_key_package()?;

        *guard = Some(session);

        Ok(key_package)
    }
}

// Local patch: tests that need a real MLS group.
#[cfg(test)]
mod dave_group_tests;
// Local patch: tests that need a local WebSocket server.
#[cfg(all(test, feature = "tungstenite"))]
mod socket_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serenity_voice_model::payload::{
        DaveExecuteTransition,
        DaveMlsWelcome,
        DavePrepareEpoch,
        DavePrepareTransition,
    };

    const USER_ID: u64 = 1;
    const CHANNEL_ID: u64 = 2;

    fn protocol_version() -> NonZeroU16 {
        NonZeroU16::new(davey::DAVE_PROTOCOL_VERSION).unwrap()
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn reinit_creates_missing_dave_session() {
        let dave_session = RwLock::new(None);

        let key_package = reinit_or_create_dave_session(
            &dave_session,
            protocol_version(),
            USER_ID,
            CHANNEL_ID,
            None,
        )
        .unwrap();

        assert!(!key_package.is_empty());
        assert!(dave_session.read().unwrap().is_some());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn reinit_reuses_existing_dave_session() {
        let session =
            davey::DaveSession::new(protocol_version(), USER_ID, CHANNEL_ID, None).unwrap();
        let dave_session = RwLock::new(Some(session));

        let key_package = reinit_or_create_dave_session(
            &dave_session,
            protocol_version(),
            USER_ID,
            CHANNEL_ID,
            None,
        )
        .unwrap();

        assert!(!key_package.is_empty());
        assert!(dave_session.read().unwrap().is_some());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn reinit_error_keeps_the_cause() {
        const UNSUPPORTED_VERSION: NonZeroU16 = NonZeroU16::MAX;

        let dave_session = RwLock::new(None);

        let result = reinit_or_create_dave_session(
            &dave_session,
            UNSUPPORTED_VERSION,
            USER_ID,
            CHANNEL_ID,
            None,
        );

        assert!(matches!(
            result,
            Err(DaveReinitError::Init(
                davey::errors::InitError::UnsupportedProtocolVersion(_)
            ))
        ));
    }

    // Local patch: tests for `DaveState`, which runs without a websocket.

    const TRANSITION_ID: u16 = 7;
    const UNKNOWN_TRANSITION_ID: u16 = 9;
    const INVALID_MLS_MESSAGE: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF];

    fn new_session() -> davey::DaveSession {
        davey::DaveSession::new(protocol_version(), USER_ID, CHANNEL_ID, None).unwrap()
    }

    fn dave_state(session: Option<davey::DaveSession>, version: u16) -> DaveState {
        DaveState::new(
            Arc::new(RwLock::new(session)),
            Arc::new(AtomicU16::new(version)),
            USER_ID,
            CHANNEL_ID,
        )
    }

    fn current_version(state: &DaveState) -> u16 {
        state.protocol_version.load(Ordering::Relaxed)
    }

    fn process(state: &mut DaveState, event: GatewayEvent) -> Vec<Outgoing> {
        let mut outbox = Vec::new();
        assert!(state.process_event(event, &mut outbox).is_none());
        outbox
    }

    fn is_key_package(message: &Outgoing) -> bool {
        matches!(
            message,
            Outgoing::Binary(GatewayEvent::DaveMlsKeyPackage(p)) if !p.key_package.is_empty()
        )
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn prepare_transition_zero_applies_at_once() {
        let mut state = dave_state(Some(new_session()), 0);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareTransition {
                protocol_version: davey::DAVE_PROTOCOL_VERSION,
                transition_id: 0,
            }),
        );

        assert!(outbox.is_empty());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);
        assert!(state.pending_transitions.is_empty());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn prepared_transition_is_executed() {
        let mut state = dave_state(Some(new_session()), 0);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareTransition {
                protocol_version: davey::DAVE_PROTOCOL_VERSION,
                transition_id: TRANSITION_ID,
            }),
        );

        assert!(matches!(
            outbox.as_slice(),
            [Outgoing::Json(GatewayEvent::DaveTransitionReady(r))]
                if r.transition_id == TRANSITION_ID
                    && r.protocol_version == davey::DAVE_PROTOCOL_VERSION
        ));
        assert_eq!(current_version(&state), 0);
        assert!(state.pending_transitions.contains_key(&TRANSITION_ID));

        let outbox = process(
            &mut state,
            GatewayEvent::from(DaveExecuteTransition {
                transition_id: TRANSITION_ID,
            }),
        );

        assert!(outbox.is_empty());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);
        assert!(state.pending_transitions.is_empty());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn unknown_transition_keeps_version() {
        let mut state = dave_state(Some(new_session()), davey::DAVE_PROTOCOL_VERSION);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DaveExecuteTransition {
                transition_id: UNKNOWN_TRANSITION_ID,
            }),
        );

        assert!(outbox.is_empty());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn first_epoch_creates_session_and_sends_key_package() {
        let mut state = dave_state(None, 0);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareEpoch {
                protocol_version: davey::DAVE_PROTOCOL_VERSION,
                epoch: 1,
            }),
        );

        assert!(matches!(outbox.as_slice(), [m] if is_key_package(m)));
        // Local patch: frames stay plaintext until the transition is executed.
        assert_eq!(current_version(&state), 0);
        assert_eq!(state.negotiated_version, davey::DAVE_PROTOCOL_VERSION);
        assert!(state.session.read().unwrap().is_some());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn invalid_welcome_is_reported_then_reinits() {
        let mut state = dave_state(Some(new_session()), davey::DAVE_PROTOCOL_VERSION);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DaveMlsWelcome {
                transition_id: TRANSITION_ID,
                welcome: INVALID_MLS_MESSAGE.to_vec(),
            }),
        );

        assert!(matches!(
            outbox.as_slice(),
            [Outgoing::Json(GatewayEvent::DaveMlsInvalidCommitWelcome(r)), m]
                if r.transition_id == TRANSITION_ID && is_key_package(m)
        ));
        assert!(!state.pending_transitions.contains_key(&TRANSITION_ID));
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn other_events_are_returned() {
        let mut state = dave_state(None, 0);
        let mut outbox = Vec::new();

        let rest = state.process_event(GatewayEvent::Resumed, &mut outbox);

        assert!(matches!(rest, Some(GatewayEvent::Resumed)));
        assert!(outbox.is_empty());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn poisoned_session_is_replaced_without_acting() {
        let mut state = dave_state(Some(new_session()), davey::DAVE_PROTOCOL_VERSION);
        let session = state.session.clone();

        let poisoner = std::thread::spawn(move || {
            let _guard = session.write();
            panic!("poison the DAVE session lock");
        });
        assert!(poisoner.join().is_err());
        assert!(state.session.is_poisoned());

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareTransition {
                protocol_version: davey::DAVE_PROTOCOL_VERSION,
                transition_id: TRANSITION_ID,
            }),
        );

        assert!(matches!(outbox.as_slice(), [m] if is_key_package(m)));
        assert!(!state.session.is_poisoned());
        assert!(state.session.read().unwrap().is_some());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);
        assert!(state.pending_transitions.is_empty());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn first_epoch_drops_stale_transitions() {
        let mut state = dave_state(Some(new_session()), davey::DAVE_PROTOCOL_VERSION);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareTransition {
                protocol_version: 0,
                transition_id: TRANSITION_ID,
            }),
        );
        assert_eq!(outbox.len(), 1);
        assert!(state.pending_transitions.contains_key(&TRANSITION_ID));

        // An upgrade must survive: dropping it would leave version 0 (plaintext).
        let upgrade_transition_id: u16 = 8;
        state
            .pending_transitions
            .insert(upgrade_transition_id, davey::DAVE_PROTOCOL_VERSION);

        let outbox = process(
            &mut state,
            GatewayEvent::from(DavePrepareEpoch {
                protocol_version: davey::DAVE_PROTOCOL_VERSION,
                epoch: 1,
            }),
        );
        assert!(matches!(outbox.as_slice(), [m] if is_key_package(m)));
        assert!(!state.pending_transitions.contains_key(&TRANSITION_ID));
        assert!(state
            .pending_transitions
            .contains_key(&upgrade_transition_id));

        // The stale downgrade to version 0 (plaintext) must not apply any more.
        let outbox = process(
            &mut state,
            GatewayEvent::from(DaveExecuteTransition {
                transition_id: TRANSITION_ID,
            }),
        );
        assert!(outbox.is_empty());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);
    }

    fn info() -> ConnectionInfo {
        use crate::id::{ChannelId, GuildId, UserId};

        const GUILD_ID: u64 = 3;

        ConnectionInfo {
            channel_id: ChannelId::new(CHANNEL_ID),
            endpoint: String::new(),
            guild_id: GuildId::new(GUILD_ID),
            session_id: String::new(),
            token: String::new(),
            user_id: UserId::new(USER_ID),
        }
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn panic_is_signalled_as_closure() {
        const ATTEMPT_IDX: usize = 4;

        let (core, core_rx) = flume::unbounded();

        report_panic(
            async { panic!("a bug in the WS task") },
            &core,
            ATTEMPT_IDX,
            info(),
        )
        .await;

        assert!(matches!(
            core_rx.try_recv(),
            Ok(CoreMessage::SignalWsClosure(
                ATTEMPT_IDX,
                _,
                Some(DisconnectReason::Internal)
            ))
        ));
        assert!(core_rx.is_empty());
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn normal_end_is_not_signalled() {
        let (core, core_rx) = flume::unbounded();

        report_panic(async {}, &core, 0, info()).await;

        assert!(core_rx.is_empty());
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn stalled_send_is_a_closure() {
        const LIMIT: Duration = Duration::from_millis(10);

        let result = send_within(LIMIT, std::future::pending()).await;

        assert!(matches!(result, Err(WsError::WsClosed(None))));
        assert!(ws_error_is_not_final(&result.unwrap_err()));
    }

    #[tokio::test]
    #[ntest::timeout(10_000)]
    async fn send_result_is_kept_within_limit() {
        const LIMIT: Duration = Duration::from_secs(5);

        assert!(send_within(LIMIT, async { Ok(()) }).await.is_ok());
    }

    #[test]
    fn heartbeat_interval_is_converted_from_millis() {
        const HELLO_INTERVAL_MS: f64 = 13_750.0;

        assert_eq!(
            heartbeat_interval_from_millis(HELLO_INTERVAL_MS),
            Duration::from_millis(13_750)
        );
    }

    #[test]
    fn invalid_heartbeat_interval_falls_back_to_default() {
        for millis in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::MAX] {
            assert_eq!(
                heartbeat_interval_from_millis(millis),
                DEFAULT_HEARTBEAT_INTERVAL
            );
        }
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn session_dropped_elsewhere_is_replaced() {
        // The mixer drops a poisoned session and clears the poison itself.
        let mut state = dave_state(None, davey::DAVE_PROTOCOL_VERSION);
        let mut outbox = Vec::new();

        assert!(state.recover_lost_session(&mut outbox));

        assert!(matches!(outbox.as_slice(), [m] if is_key_package(m)));
        assert!(state.session.read().unwrap().is_some());
        assert_eq!(current_version(&state), davey::DAVE_PROTOCOL_VERSION);

        outbox.clear();
        assert!(!state.recover_lost_session(&mut outbox));
        assert!(outbox.is_empty());
    }

    #[test]
    #[ntest::timeout(10_000)]
    fn missing_session_without_dave_is_kept() {
        let mut state = dave_state(None, 0);
        let mut outbox = Vec::new();

        assert!(!state.recover_lost_session(&mut outbox));

        assert!(outbox.is_empty());
        assert!(state.session.read().unwrap().is_none());
    }
}
