//! Local patch: tests for the handling of commits (opcode 29) and welcomes
//! (opcode 30) by `DaveState` with a real MLS group, built with openmls as in
//! davey's own tests: an accepted commit or welcome is prepared, reported as
//! ready and later executed, while a failed commit is reported (opcode 31) and
//! never left pending. A session created after the external sender (opcode 25)
//! arrived, or to replace a destroyed one, can still be welcomed.

use super::{DaveState, Outgoing};
use crate::model::Event as GatewayEvent;
use openmls::prelude::{tls_codec::Serialize, *};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use serenity_voice_model::{
    id::UserId,
    payload::{
        DaveExecuteTransition,
        DaveMlsAnnounceCommitTransition,
        DaveMlsExternalSender,
        DaveMlsProposals,
        DaveMlsProposalsOperationType,
        DaveMlsWelcome,
        DavePrepareEpoch,
    },
};
use std::{
    num::NonZeroU16,
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc,
        RwLock,
    },
};

const USER_ID: u64 = 1;
const CHANNEL_ID: u64 = 2;
const OTHER_USER_ID: u64 = 3;
const RIVAL_USER_ID: u64 = 4;
const TRANSITION_ID: u16 = 7;
/// The epoch of a group that has just been created.
const INITIAL_EPOCH: u64 = 0;
/// The credential identity of the voice gateway's external sender.
const EXTERNAL_SENDER_IDENTITY: [u8; 4] = [0x00, 0x01, 0x01, 0x00];

fn protocol_version() -> u16 {
    davey::DAVE_PROTOCOL_VERSION
}

/// Plays the role of the voice gateway's external sender.
struct TestExternalSender {
    provider: OpenMlsRustCrypto,
    group_id: GroupId,
    signer: SignatureKeyPair,
    external_sender: ExternalSender,
}

impl TestExternalSender {
    fn new(group_id: u64) -> Self {
        let ciphersuite = Ciphersuite::MLS_128_DHKEMP256_AES128GCM_SHA256_P256;
        let signer = SignatureKeyPair::new(ciphersuite.signature_algorithm()).unwrap();
        let external_sender = ExternalSender::new(
            signer.public().into(),
            BasicCredential::new(EXTERNAL_SENDER_IDENTITY.to_vec()).into(),
        );

        Self {
            provider: OpenMlsRustCrypto::default(),
            group_id: GroupId::from_slice(&group_id.to_be_bytes()),
            signer,
            external_sender,
        }
    }

    /// The payload of opcode 25.
    fn marshalled(&self) -> Vec<u8> {
        self.external_sender.tls_serialize_detached().unwrap()
    }

    /// The payload of an append opcode 27 proposing to add the owner of `key_package`.
    fn propose_add(&self, epoch: u64, key_package: &[u8]) -> Vec<u8> {
        let key_package = KeyPackageIn::tls_deserialize_exact_bytes(key_package)
            .unwrap()
            .validate(self.provider.crypto(), ProtocolVersion::Mls10)
            .unwrap();

        let message = ExternalProposal::new_add::<OpenMlsRustCrypto>(
            key_package,
            self.group_id.clone(),
            GroupEpoch::from(epoch),
            &self.signer,
            SenderExtensionIndex::new(0),
        )
        .unwrap();

        VLBytes::new(message.tls_serialize_detached().unwrap())
            .tls_serialize_detached()
            .unwrap()
    }
}

/// Another member's session, which knows the external sender.
fn member_session(sender: &TestExternalSender, user_id: u64) -> davey::DaveSession {
    let version = NonZeroU16::new(protocol_version()).unwrap();
    let mut session = davey::DaveSession::new(version, user_id, CHANNEL_ID, None).unwrap();
    session.set_external_sender(&sender.marshalled()).unwrap();
    session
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

fn is_ready_for(outbox: &[Outgoing], transition_id: u16) -> bool {
    matches!(
        outbox,
        [Outgoing::Json(GatewayEvent::DaveTransitionReady(r))]
            if r.transition_id == transition_id && r.protocol_version == protocol_version()
    )
}

fn current_version(state: &DaveState) -> u16 {
    state.protocol_version.load(Ordering::Relaxed)
}

fn can_encrypt(state: &DaveState) -> bool {
    state
        .session
        .read()
        .unwrap()
        .as_ref()
        .is_some_and(davey::DaveSession::can_encrypt)
}

fn epoch_authenticator(session: &davey::DaveSession) -> Vec<u8> {
    session
        .get_epoch_authenticator()
        .expect("the session should have a group")
        .as_slice()
        .to_vec()
}

/// A `DaveState` after the first epoch (opcode 24) and the external sender
/// (opcode 25), as the voice gateway sends them on joining, with the key package
/// it announced.
fn joined_state(sender: &TestExternalSender) -> (DaveState, Vec<u8>) {
    let mut state = DaveState::new(
        Arc::new(RwLock::new(None)),
        Arc::new(AtomicU16::new(0)),
        USER_ID,
        CHANNEL_ID,
    );

    let outbox = process(
        &mut state,
        GatewayEvent::from(DavePrepareEpoch {
            protocol_version: protocol_version(),
            epoch: 1,
        }),
    );
    let [Outgoing::Binary(GatewayEvent::DaveMlsKeyPackage(package))] = outbox.as_slice() else {
        panic!("expected a key package, got {outbox:?}");
    };
    let key_package = package.key_package.clone();

    let outbox = process(
        &mut state,
        GatewayEvent::DaveMlsExternalSender(DaveMlsExternalSender {
            external_sender: sender.marshalled(),
        }),
    );
    assert!(outbox.is_empty());

    (state, key_package)
}

fn append(proposals: Vec<u8>) -> GatewayEvent {
    GatewayEvent::DaveMlsProposals(DaveMlsProposals {
        operation_type: DaveMlsProposalsOperationType::Append,
        proposals,
    })
}

fn announce_commit(commit_message: Vec<u8>) -> GatewayEvent {
    GatewayEvent::from(DaveMlsAnnounceCommitTransition {
        transition_id: TRANSITION_ID,
        commit_message,
    })
}

fn execute() -> GatewayEvent {
    GatewayEvent::from(DaveExecuteTransition {
        transition_id: TRANSITION_ID,
    })
}

#[test]
#[ntest::timeout(10_000)]
fn own_commit_is_prepared_then_executed() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, _) = joined_state(&sender);
    let mut other = member_session(&sender, OTHER_USER_ID);
    let other_key_package = other.create_key_package().unwrap();
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    let outbox = process(
        &mut state,
        append(sender.propose_add(INITIAL_EPOCH, &other_key_package)),
    );
    let [Outgoing::Binary(GatewayEvent::DaveMlsCommitWelcome(commit_welcome))] = outbox.as_slice()
    else {
        panic!("expected a commit, got {outbox:?}");
    };
    let commit = commit_welcome.commit.clone();
    let welcome = commit_welcome
        .welcome
        .clone()
        .expect("adding a member should produce a welcome");

    let outbox = process(&mut state, announce_commit(commit));

    assert!(is_ready_for(&outbox, TRANSITION_ID), "got {outbox:?}");
    assert_eq!(
        state.pending_transitions.get(&TRANSITION_ID),
        Some(&protocol_version())
    );
    // The key only changes once the transition is executed.
    assert!(!can_encrypt(&state));

    // The commit is real: the member it added joins the same group.
    other
        .process_welcome(&welcome, Some(&[USER_ID, OTHER_USER_ID]))
        .unwrap();
    {
        let session = state.session.read().unwrap();
        assert_eq!(
            epoch_authenticator(session.as_ref().unwrap()),
            epoch_authenticator(&other)
        );
    }

    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert!(state.pending_transitions.is_empty());
    assert_eq!(current_version(&state), protocol_version());
    assert!(can_encrypt(&state));
}

#[test]
#[ntest::timeout(10_000)]
fn failed_commit_is_rejected_and_not_pending() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, _) = joined_state(&sender);
    let mut other = member_session(&sender, OTHER_USER_ID);
    let mut rival = member_session(&sender, RIVAL_USER_ID);
    let proposals = sender.propose_add(INITIAL_EPOCH, &other.create_key_package().unwrap());
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    // Both we and a rival commit the same proposal, and the rival's commit wins.
    assert_eq!(process(&mut state, append(proposals.clone())).len(), 1);
    let rival_commit = rival
        .process_proposals(
            davey::ProposalsOperationType::APPEND,
            &proposals,
            Some(&[RIVAL_USER_ID, OTHER_USER_ID]),
        )
        .unwrap()
        .expect("the rival should produce a commit")
        .commit;

    // davey rejects a commit for a group we were not welcomed into.
    let outbox = process(&mut state, announce_commit(rival_commit));

    assert!(
        matches!(
            outbox.as_slice(),
            [Outgoing::Json(GatewayEvent::DaveMlsInvalidCommitWelcome(r)), m]
                if r.transition_id == TRANSITION_ID && is_key_package(m)
        ),
        "got {outbox:?}"
    );
    assert!(!state.pending_transitions.contains_key(&TRANSITION_ID));
    assert_eq!(current_version(&state), 0);

    // A late execution of the rejected transition gives no key. The others now use
    // the negotiated version, so it is used too, and frames are withheld instead of
    // sent in plaintext.
    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert_eq!(current_version(&state), protocol_version());
    assert!(!can_encrypt(&state));
}

#[test]
#[ntest::timeout(10_000)]
fn commit_without_proposals_is_ignored() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, _) = joined_state(&sender);
    let mut other = member_session(&sender, OTHER_USER_ID);
    let mut rival = member_session(&sender, RIVAL_USER_ID);
    let proposals = sender.propose_add(INITIAL_EPOCH, &other.create_key_package().unwrap());
    let rival_commit = rival
        .process_proposals(
            davey::ProposalsOperationType::APPEND,
            &proposals,
            Some(&[RIVAL_USER_ID, OTHER_USER_ID]),
        )
        .unwrap()
        .expect("the rival should produce a commit")
        .commit;

    // Our pending group has no proposals, so davey ignores the commit.
    let outbox = process(&mut state, announce_commit(rival_commit));

    assert!(outbox.is_empty(), "got {outbox:?}");
    assert!(state.pending_transitions.is_empty());
}

#[test]
#[ntest::timeout(10_000)]
fn welcome_is_prepared_then_executed() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, key_package) = joined_state(&sender);
    let mut creator = member_session(&sender, OTHER_USER_ID);
    let commit_welcome = creator
        .process_proposals(
            davey::ProposalsOperationType::APPEND,
            &sender.propose_add(INITIAL_EPOCH, &key_package),
            Some(&[OTHER_USER_ID, USER_ID]),
        )
        .unwrap()
        .expect("the creator should produce a commit");
    assert!(creator.process_commit(&commit_welcome.commit).unwrap());
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    let outbox = process(
        &mut state,
        GatewayEvent::from(DaveMlsWelcome {
            transition_id: TRANSITION_ID,
            welcome: commit_welcome
                .welcome
                .expect("adding a member should produce a welcome"),
        }),
    );

    assert!(is_ready_for(&outbox, TRANSITION_ID), "got {outbox:?}");
    assert_eq!(
        state.pending_transitions.get(&TRANSITION_ID),
        Some(&protocol_version())
    );
    assert!(!can_encrypt(&state));
    {
        let session = state.session.read().unwrap();
        assert_eq!(
            epoch_authenticator(session.as_ref().unwrap()),
            epoch_authenticator(&creator)
        );
    }

    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert!(state.pending_transitions.is_empty());
    assert!(can_encrypt(&state));
}

/// The welcome (opcode 30) of a group that another member created and added the
/// owner of `key_package` to.
fn welcome_from_creator(sender: &TestExternalSender, key_package: &[u8]) -> GatewayEvent {
    let mut creator = member_session(sender, OTHER_USER_ID);
    let commit_welcome = creator
        .process_proposals(
            davey::ProposalsOperationType::APPEND,
            &sender.propose_add(INITIAL_EPOCH, key_package),
            Some(&[OTHER_USER_ID, USER_ID]),
        )
        .unwrap()
        .expect("the creator should produce a commit");
    assert!(creator.process_commit(&commit_welcome.commit).unwrap());

    GatewayEvent::from(DaveMlsWelcome {
        transition_id: TRANSITION_ID,
        welcome: commit_welcome
            .welcome
            .expect("adding a member should produce a welcome"),
    })
}

fn only_key_package(outbox: &[Outgoing]) -> Vec<u8> {
    let [Outgoing::Binary(GatewayEvent::DaveMlsKeyPackage(package))] = outbox else {
        panic!("expected a key package, got {outbox:?}");
    };
    package.key_package.clone()
}

#[test]
#[ntest::timeout(10_000)]
fn replaced_session_keeps_external_sender() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, _) = joined_state(&sender);
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    // The mixer destroys a poisoned session (and clears the poison).
    *state.session.write().unwrap() = None;
    let mut outbox = Vec::new();
    assert!(state.recover_lost_session(&mut outbox));
    let key_package = only_key_package(&outbox);
    assert_eq!(current_version(&state), 0);

    // The new session knows the external sender, so it can be welcomed.
    let outbox = process(&mut state, welcome_from_creator(&sender, &key_package));

    assert!(is_ready_for(&outbox, TRANSITION_ID), "got {outbox:?}");

    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert!(can_encrypt(&state));
}

#[test]
#[ntest::timeout(10_000)]
fn external_sender_before_first_session_is_used() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    // The session description said version 0, so there is no session yet.
    let mut state = DaveState::new(
        Arc::new(RwLock::new(None)),
        Arc::new(AtomicU16::new(0)),
        USER_ID,
        CHANNEL_ID,
    );
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    let outbox = process(
        &mut state,
        GatewayEvent::DaveMlsExternalSender(DaveMlsExternalSender {
            external_sender: sender.marshalled(),
        }),
    );
    assert!(outbox.is_empty());
    assert!(state.session.read().unwrap().is_none());

    let outbox = process(
        &mut state,
        GatewayEvent::from(DavePrepareEpoch {
            protocol_version: protocol_version(),
            epoch: 1,
        }),
    );
    let key_package = only_key_package(&outbox);

    let outbox = process(&mut state, welcome_from_creator(&sender, &key_package));

    assert!(is_ready_for(&outbox, TRANSITION_ID), "got {outbox:?}");

    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert_eq!(current_version(&state), protocol_version());
    assert!(can_encrypt(&state));
}

#[test]
#[ntest::timeout(10_000)]
fn upgrade_stays_plaintext_until_executed() {
    let sender = TestExternalSender::new(CHANNEL_ID);
    let (mut state, key_package) = joined_state(&sender);
    state.recognize_users(&[UserId(OTHER_USER_ID)]);

    // The first epoch (opcode 24) leaves the version the mixer reads at 0.
    assert_eq!(current_version(&state), 0);

    let outbox = process(&mut state, welcome_from_creator(&sender, &key_package));

    assert!(is_ready_for(&outbox, TRANSITION_ID), "got {outbox:?}");
    assert_eq!(current_version(&state), 0);

    let outbox = process(&mut state, execute());

    assert!(outbox.is_empty());
    assert_eq!(current_version(&state), protocol_version());
    assert!(can_encrypt(&state));
}
