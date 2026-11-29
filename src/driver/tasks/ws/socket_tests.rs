//! Local patch: tests for the WS task against a local WebSocket server: replies
//! held while the socket is dead, missed heartbeat ACKs, the speaking state after
//! a socket swap (including a stop made while the socket was dead), and closures
//! that resume instead of ending the task.

use super::{runner, AuxNetwork};
use crate::{
    driver::{dave_stats::DaveTxStats, tasks::message::*},
    id::{ChannelId, GuildId, UserId},
    model::{
        payload::{DaveMlsWelcome, HeartbeatAck},
        Event as GatewayEvent,
        SpeakingState,
    },
    ws::{Error as WsError, WsStream},
    ConnectionInfo,
};
use flume::Receiver;
use futures::{SinkExt, StreamExt};
use std::{
    net::Ipv4Addr,
    num::NonZeroU16,
    sync::{atomic::AtomicU16, Arc, RwLock},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{
        protocol::{frame::coding::CloseCode, CloseFrame},
        Message,
    },
    WebSocketStream,
};
use url::Url;

type ServerSocket = WebSocketStream<TcpStream>;

const USER_ID: u64 = 1;
const CHANNEL_ID: u64 = 2;
const GUILD_ID: u64 = 3;
const SSRC: u32 = 42;
const ATTEMPT_IDX: usize = 1;
const TRANSITION_ID: u16 = 7;
const INVALID_MLS_MESSAGE: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF];
/// The binary opcode of a DAVE key package.
const KEY_PACKAGE_OPCODE: u8 = 26;
/// The voice close code for a disconnection, which does not resume.
const DISCONNECTED_CLOSE_CODE: u16 = 4014;

/// Long enough that no heartbeat is sent in a test that is not about them.
const IDLE_HEARTBEAT_MS: f64 = 60_000.0;
/// Short, but far longer than a round trip on the loopback interface.
const SHORT_HEARTBEAT_MS: f64 = 100.0;
/// The most a test waits for something that should happen.
const WAIT: Duration = Duration::from_secs(5);
/// How long a test waits to show that nothing (more) happens.
const QUIET: Duration = Duration::from_millis(250);

/// The test's ends of a running WS task.
struct Task {
    tx: flume::Sender<WsMessage>,
    core_rx: Receiver<CoreMessage>,
    _events_rx: Receiver<EventMessage>,
    _mixer_rx: Receiver<MixerMessage>,
    handle: JoinHandle<()>,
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

fn info() -> ConnectionInfo {
    ConnectionInfo {
        channel_id: ChannelId::new(CHANNEL_ID),
        endpoint: Ipv4Addr::LOCALHOST.to_string(),
        guild_id: GuildId::new(GUILD_ID),
        session_id: "session".into(),
        token: "token".into(),
        user_id: UserId::new(USER_ID),
    }
}

fn dave_session() -> davey::DaveSession {
    let version = NonZeroU16::new(davey::DAVE_PROTOCOL_VERSION).unwrap();
    davey::DaveSession::new(version, USER_ID, CHANNEL_ID, None).unwrap()
}

/// Starts the WS task on `client`, with DAVE enabled.
fn spawn_task(client: WsStream, heartbeat_interval_ms: f64) -> Task {
    let (interconnect, core_rx, events_rx, mixer_rx) = interconnect();
    let (tx, rx) = flume::unbounded();

    let aux = AuxNetwork::new(
        rx,
        client,
        SSRC,
        heartbeat_interval_ms,
        ATTEMPT_IDX,
        info(),
        Arc::new(RwLock::new(Some(dave_session()))),
        Arc::new(AtomicU16::new(davey::DAVE_PROTOCOL_VERSION)),
        #[cfg(feature = "receive")]
        Arc::new(SsrcTracker::default()),
    );

    Task {
        tx,
        core_rx,
        _events_rx: events_rx,
        _mixer_rx: mixer_rx,
        handle: tokio::spawn(runner(interconnect, aux)),
    }
}

/// Connects a `WsStream` to a local server, returning both ends.
async fn socket_pair() -> (WsStream, ServerSocket) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = Url::parse(&format!("ws://{}", listener.local_addr().unwrap())).unwrap();

    let (client, server) = tokio::join!(WsStream::connect(url), async {
        let (tcp, _) = listener.accept().await.unwrap();
        accept_async(tcp).await.unwrap()
    });

    (client.unwrap(), server)
}

/// A message the server received from the WS task.
#[derive(Debug)]
enum Received {
    Json(GatewayEvent),
    Binary(Vec<u8>),
}

async fn recv(server: &mut ServerSocket) -> Received {
    loop {
        let message = timeout(WAIT, server.next())
            .await
            .expect("the server received nothing")
            .expect("the client closed the stream")
            .expect("the server failed to read");

        match message {
            Message::Text(text) => return Received::Json(serde_json::from_str(&text).unwrap()),
            Message::Binary(bytes) => return Received::Binary(bytes.to_vec()),
            _ => {},
        }
    }
}

async fn recv_heartbeat_nonce(server: &mut ServerSocket) -> u64 {
    match recv(server).await {
        Received::Json(GatewayEvent::Heartbeat(heartbeat)) => heartbeat.nonce,
        other => panic!("expected a heartbeat, got {other:?}"),
    }
}

async fn assert_silent(server: &mut ServerSocket) {
    if let Ok(message) = timeout(QUIET, server.next()).await {
        panic!("expected nothing, got {message:?}");
    }
}

async fn send_event(server: &mut ServerSocket, event: GatewayEvent) {
    let text = serde_json::to_string(&event).unwrap();
    server.send(Message::text(text)).await.unwrap();
}

async fn next_core(task: &Task) -> CoreMessage {
    timeout(WAIT, task.core_rx.recv_async())
        .await
        .expect("the WS task sent nothing to the driver")
        .expect("the WS task dropped its interconnect")
}

/// Waits for the reconnect the WS task asks for once its socket dies.
async fn expect_reconnect(task: &Task) {
    assert!(matches!(
        next_core(task).await,
        CoreMessage::Reconnect(ATTEMPT_IDX)
    ));
}

/// Hands the WS task a new socket, as a resume does, and returns its server end.
async fn swap_socket(task: &Task) -> ServerSocket {
    let (client, server) = socket_pair().await;

    task.tx
        .send(WsMessage::SetKeepalive(IDLE_HEARTBEAT_MS))
        .unwrap();
    task.tx.send(WsMessage::Ws(Box::new(client))).unwrap();

    server
}

fn is_speaking(received: &Received, state: SpeakingState) -> bool {
    matches!(
        received,
        Received::Json(GatewayEvent::Speaking(s)) if s.speaking == state && s.ssrc == SSRC
    )
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn replies_held_while_dead_are_sent_on_new_socket() {
    let (client, mut old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    old_server.close(None).await.unwrap();
    expect_reconnect(&task).await;

    // Delivered during the resume: the replies must wait for the new socket.
    task.tx
        .send(WsMessage::Deliver(GatewayEvent::from(DaveMlsWelcome {
            transition_id: TRANSITION_ID,
            welcome: INVALID_MLS_MESSAGE.to_vec(),
        })))
        .unwrap();
    let mut server = swap_socket(&task).await;

    assert!(matches!(
        recv(&mut server).await,
        Received::Json(GatewayEvent::DaveMlsInvalidCommitWelcome(r))
            if r.transition_id == TRANSITION_ID
    ));
    assert!(matches!(
        recv(&mut server).await,
        Received::Binary(bytes) if bytes.len() > 1 && bytes[0] == KEY_PACKAGE_OPCODE
    ));
    assert_silent(&mut server).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn missed_heartbeat_acks_reconnect() {
    let (client, mut server) = socket_pair().await;
    let task = spawn_task(client, SHORT_HEARTBEAT_MS);

    // The second heartbeat is sent with one ACK missing, the third tick gives up.
    recv_heartbeat_nonce(&mut server).await;
    recv_heartbeat_nonce(&mut server).await;
    expect_reconnect(&task).await;

    // No more heartbeats on the dead socket, and no more reconnects.
    assert_silent(&mut server).await;
    assert!(task.core_rx.is_empty());
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn heartbeat_ack_resets_missed_count() {
    const HEARTBEATS: usize = 6;

    let (client, mut server) = socket_pair().await;
    let task = spawn_task(client, SHORT_HEARTBEAT_MS);

    // Every other heartbeat is acked, each time with one ACK missing. Without the
    // reset, the fourth tick would count two misses and reconnect instead.
    for sent in 1..=HEARTBEATS {
        let nonce = recv_heartbeat_nonce(&mut server).await;

        if sent % 2 == 0 {
            send_event(&mut server, GatewayEvent::from(HeartbeatAck { nonce })).await;
        }
    }

    assert!(task.core_rx.is_empty());
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn speaking_changed_while_dead_is_resent() {
    let (client, mut old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    old_server.close(None).await.unwrap();
    expect_reconnect(&task).await;

    task.tx.send(WsMessage::Speaking(true)).unwrap();
    let mut server = swap_socket(&task).await;

    assert!(is_speaking(
        &recv(&mut server).await,
        SpeakingState::MICROPHONE
    ));
    assert_silent(&mut server).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn speaking_stopped_while_dead_is_resent_once() {
    let (client, mut old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    task.tx.send(WsMessage::Speaking(true)).unwrap();
    assert!(is_speaking(
        &recv(&mut old_server).await,
        SpeakingState::MICROPHONE
    ));

    old_server.close(None).await.unwrap();
    expect_reconnect(&task).await;

    // Stopped while dead, then "stopped" again: the gateway was last told we were
    // speaking, so the new socket is told we stopped, once.
    task.tx.send(WsMessage::Speaking(false)).unwrap();
    task.tx.send(WsMessage::Speaking(false)).unwrap();
    let mut server = swap_socket(&task).await;

    assert!(is_speaking(
        &recv(&mut server).await,
        SpeakingState::empty()
    ));
    assert_silent(&mut server).await;

    task.tx.send(WsMessage::Speaking(true)).unwrap();
    assert!(is_speaking(
        &recv(&mut server).await,
        SpeakingState::MICROPHONE
    ));

    // Unchanged, so not sent again.
    task.tx.send(WsMessage::Speaking(true)).unwrap();
    assert_silent(&mut server).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn unannounced_silence_is_not_resent() {
    let (client, old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    drop(old_server);
    expect_reconnect(&task).await;

    // Never spoke, and "stopped" while dead: nothing to tell the new socket.
    task.tx.send(WsMessage::Speaking(false)).unwrap();
    let mut server = swap_socket(&task).await;

    assert_silent(&mut server).await;
}

// The current-thread runtime makes a WS task that spins without yielding hang
// the test (and fail its timeout) instead of passing unnoticed.
#[tokio::test(flavor = "current_thread")]
#[ntest::timeout(10_000)]
async fn close_without_status_reconnects_without_spinning() {
    let (client, mut old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    old_server.close(None).await.unwrap();
    expect_reconnect(&task).await;

    sleep(QUIET).await;
    assert!(task.core_rx.is_empty());
    assert!(!task.handle.is_finished());

    // The task serves the socket of the resume.
    let mut server = swap_socket(&task).await;
    task.tx.send(WsMessage::Speaking(true)).unwrap();
    assert!(is_speaking(
        &recv(&mut server).await,
        SpeakingState::MICROPHONE
    ));
}

#[tokio::test(flavor = "current_thread")]
#[ntest::timeout(10_000)]
async fn stream_end_reconnects_without_spinning() {
    let (client, old_server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    // The connection ends without a close frame.
    drop(old_server);
    expect_reconnect(&task).await;

    sleep(QUIET).await;
    assert!(task.core_rx.is_empty());
    assert!(!task.handle.is_finished());
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn ended_stream_stays_a_closure() {
    let (mut client, mut server) = socket_pair().await;

    server.close(None).await.unwrap();
    // Completes the closing handshake, then drops the connection.
    let server = tokio::spawn(async move { while server.next().await.is_some() {} });

    assert!(matches!(
        client.recv_event_no_timeout().await,
        Err(WsError::WsClosed(None))
    ));

    // Reading again sends our closing reply, after which the stream has ended. It
    // must not look like an empty message, or a caller looping on `Ok(None)` would
    // spin.
    assert!(matches!(
        client.recv_event_no_timeout().await,
        Err(WsError::WsClosed(None))
    ));
    timeout(WAIT, server).await.unwrap().unwrap();
    assert!(matches!(
        client.recv_event().await,
        Err(WsError::WsClosed(None))
    ));
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn final_close_code_signals_closure() {
    let (client, mut server) = socket_pair().await;
    let task = spawn_task(client, IDLE_HEARTBEAT_MS);

    server
        .close(Some(CloseFrame {
            code: CloseCode::from(DISCONNECTED_CLOSE_CODE),
            reason: "".into(),
        }))
        .await
        .unwrap();

    assert!(matches!(
        next_core(&task).await,
        CoreMessage::SignalWsClosure(ATTEMPT_IDX, _, Some(_))
    ));
    timeout(WAIT, task.handle)
        .await
        .expect("the WS task should end")
        .unwrap();
}
