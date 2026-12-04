use rusqlite::Connection;
use serde_json::{Value, json};
use spora_cli::{
    http::{HttpTransport, validate_endpoint},
    lab::*,
};
use spora_core::{
    relay::{LocalRelay, Relay},
    *,
};
use spora_synthetic::SyntheticProvider;
use std::{
    cell::Cell,
    path::PathBuf,
    process::{Command, Stdio},
    sync::{Arc, Barrier},
    time::Duration,
};
use tempfile::TempDir;

const NOW: i64 = 1_800_000_000_000;
#[path = "support/review.rs"]
mod review;
struct Lab {
    _temp: TempDir,
    root: PathBuf,
    relay: LocalRelay,
    conversation: String,
    queues: Vec<QueueAccess>,
}
impl Lab {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let config = init_relay(&root.join("relay")).unwrap();
        let relay = LocalRelay {
            path: root.join("relay/relay.db"),
        };
        let alice_owner = new_id();
        let bob_owner = new_id();
        let mut clients = vec![
            Client::create(&root.join("alice"), "Alice", Some(&alice_owner), true).unwrap(),
            Client::create(&root.join("bob1"), "Bob phone", Some(&bob_owner), true).unwrap(),
            Client::create(&root.join("bob2"), "Bob laptop", Some(&bob_owner), true).unwrap(),
            Client::create(&root.join("sync"), "Alice sync", Some(&alice_owner), true).unwrap(),
        ];
        let mut queues = Vec::new();
        for c in &mut clients {
            queues.push(
                queue_for(c, &config.service_id, "http://127.0.0.1:7780", |q| {
                    Relay::open(&relay.path)?.provision(&config.provisioning_token, q)
                })
                .unwrap(),
            );
        }
        let conversation = new_id();
        for i in 1..4 {
            let (first, remaining) = clients.split_at_mut(i);
            install_pair(
                &mut first[0],
                &mut remaining[0],
                &queues[0],
                &queues[i],
                &conversation,
                i == 3,
            )
            .unwrap();
        }
        Self {
            _temp: temp,
            root,
            relay,
            conversation,
            queues,
        }
    }
    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }
    fn open(&self, name: &str) -> Client {
        Client::open(&self.path(name)).unwrap()
    }
    fn send(&self) -> String {
        self.open("alice")
            .send_text(
                &SyntheticProvider,
                &new_id(),
                &self.conversation,
                "synthetic hello",
                NOW + 3_600_000,
                NOW,
                &NoFaults,
            )
            .unwrap()
    }
    fn dispatch(&self, name: &str) {
        let report = self
            .open(name)
            .dispatch(&self.relay, NOW, 100, &NoFaults)
            .unwrap();
        assert_eq!(report.deferred + report.stopped, 0);
    }
    fn apply_all(&self, name: &str) {
        let mut c = self.open(name);
        c.fetch(&self.relay, NOW, 100, &NoFaults).unwrap();
        c.consume(&self.relay, NOW, 100, &NoFaults).unwrap();
        let r = c.apply(&SyntheticProvider, NOW, 100, &NoFaults).unwrap();
        assert_eq!(r.deferred + r.stopped, 0);
    }
    fn status(&self, name: &str) -> Value {
        self.open(name).snapshot().unwrap()
    }
    fn sql(&self, name: &str) -> Connection {
        Connection::open(self.path(name).join("profile.db")).unwrap()
    }
    fn count(&self, name: &str, table: &str) -> i64 {
        self.sql(name)
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    fn payload(&self, target: usize) -> (String, MessagePut, Route) {
        let db = self.sql("alice");
        let raw: (String, String, String) = db
            .query_row(
                "SELECT delivery_id,payload,route FROM outbox WHERE destination=?1",
                [&self
                    .open(["alice", "bob1", "bob2", "sync"][target])
                    .profile()
                    .device_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        (
            raw.0,
            serde_json::from_str(&raw.1).unwrap(),
            serde_json::from_str(&raw.2).unwrap(),
        )
    }
    fn cli(&self, name: &str, args: &[&str]) -> std::process::Output {
        let mut c = command();
        c.args(args).arg("--profile").arg(self.path(name));
        c.output().unwrap()
    }
}
fn command() -> Command {
    let c = Command::new(env!("CARGO_BIN_EXE_spora"));
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let mut c = c;
        c.creation_flags(0x08000000);
        return c;
    }
    #[cfg(not(windows))]
    c
}
fn incoming(status: &Value) -> usize {
    status["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["direction"] == "incoming")
        .count()
}
fn outgoing(status: &Value) -> &Value {
    status["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["direction"] == "outgoing")
        .unwrap()
}

#[test]
fn explicit_test_profile_and_missing_key_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let profile = temp.path().join("p");
    assert!(matches!(
        Client::create(&profile, "no", None, false),
        Err(Error::TestProfileRequired)
    ));
    assert!(!profile.exists());
    let c = Client::create(&profile, "test", None, true).unwrap();
    drop(c);
    std::fs::rename(
        profile.join("test-keystore.json"),
        profile.join("saved-key.json"),
    )
    .unwrap();
    assert!(matches!(
        Client::open(&profile),
        Err(Error::ProfileLocked(_))
    ));
    assert!(!profile.join("test-keystore.json").exists());
    std::fs::rename(
        profile.join("saved-key.json"),
        profile.join("test-keystore.json"),
    )
    .unwrap();
    Client::open(&profile).unwrap().lock_restore().unwrap();
    assert!(matches!(
        Client::open(&profile),
        Err(Error::ProfileLocked(_))
    ));
}

#[test]
fn request_retry_returns_same_message_and_conflict_never_mutates_state() {
    let lab = Lab::new();
    let request = new_id();
    let mut c = lab.open("alice");
    let id = c
        .send_text(
            &SyntheticProvider,
            &request,
            &lab.conversation,
            "hello",
            NOW + 600_000,
            NOW,
            &NoFaults,
        )
        .unwrap();
    let states: Vec<_> = c
        .sessions(&lab.conversation)
        .unwrap()
        .iter()
        .map(|s| s.state.clone())
        .collect();
    drop(c);
    let mut c = lab.open("alice");
    assert_eq!(
        id,
        c.send_text(
            &SyntheticProvider,
            &request,
            &lab.conversation,
            "hello",
            NOW + 600_000,
            NOW + 100,
            &NoFaults
        )
        .unwrap()
    );
    assert!(matches!(
        c.send_text(
            &SyntheticProvider,
            &request,
            &lab.conversation,
            "changed",
            NOW + 600_000,
            NOW,
            &NoFaults
        ),
        Err(Error::Conflict)
    ));
    assert_eq!(
        states,
        c.sessions(&lab.conversation)
            .unwrap()
            .iter()
            .map(|s| s.state.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(lab.count("alice", "outbox"), 3);
}

#[test]
fn queued_restart_and_relay_ack_are_not_device_delivery() {
    let lab = Lab::new();
    lab.send();
    assert_eq!(lab.count("alice", "outbox"), 3);
    lab.dispatch("alice");
    let status = lab.status("alice");
    let m = outgoing(&status);
    assert_eq!(m["any_peer_applied"], false);
    for r in m["recipients"].as_array().unwrap() {
        assert_eq!(r["relay_stored_copies"], 1);
        assert_eq!(r["device_applied"], false);
    }
    assert_eq!(
        Relay::open(&lab.relay.path).unwrap().stats().unwrap()["live_payloads"],
        3
    );
}

#[test]
fn queue_capabilities_and_device_generations_do_not_cross_boundaries() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    let (delivery, _, route) = lab.payload(1);
    let mut relay = Relay::open(&lab.relay.path).unwrap();
    assert!(matches!(
        relay.consume(
            &route.queue_id,
            &route.generation,
            &delivery,
            &lab.queues[1].write_token
        ),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        relay.consume(
            &route.queue_id,
            &route.generation,
            &delivery,
            &lab.queues[2].source.read_token
        ),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        relay.consume(
            &route.queue_id,
            &new_id(),
            &delivery,
            &lab.queues[1].source.read_token
        ),
        Err(Error::Generation)
    ));
    assert!(relay.payload_exists(&route.queue_id, &delivery).unwrap());
    relay
        .consume(
            &route.queue_id,
            &route.generation,
            &delivery,
            &lab.queues[1].source.read_token,
        )
        .unwrap();
    let (other, _, other_route) = lab.payload(2);
    assert!(relay.payload_exists(&other_route.queue_id, &other).unwrap());
}

#[test]
fn malformed_page_does_not_advance_cursor_or_create_consume_jobs() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    let source = &lab.queues[1].source;
    let mut page = lab.relay.fetch(source, 0, 50, NOW).unwrap();
    page.items[0].receipt.generation = new_id();
    let mut c = lab.open("bob1");
    assert!(matches!(
        c.ingest_page(source, 0, &page, &NoFaults),
        Err(Error::Binding)
    ));
    assert_eq!(c.sources().unwrap()[0].2, 0);
    assert_eq!(lab.count("bob1", "inbox"), 0);
    assert_eq!(lab.count("bob1", "consume_jobs"), 0);
}

#[test]
fn forged_application_receipt_cannot_mark_a_message_delivered() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    let bob = lab.open("bob1");
    let session = bob.sessions(&lab.conversation).unwrap().remove(0);
    let route = &session.routes[0];
    let op = Operation {
        message_id: new_id(),
        conversation_id: lab.conversation.clone(),
        sender_device: bob.profile().device_id.clone(),
        device_generation: bob.profile().device_generation.clone(),
        sender_seq: 1,
        deliver_before_ms: NOW + 60_000,
        content: Content::Receipt {
            original_message_id: new_id(),
            read: false,
        },
    };
    let prepared = SyntheticProvider
        .prepare_encrypt(&session, &encode_operation(&op).unwrap())
        .unwrap();
    let bytes = SyntheticProvider
        .wrap(&session, route, &prepared.bytes)
        .unwrap();
    lab.relay
        .put(
            route,
            &new_id(),
            &MessagePut {
                generation: route.generation.clone(),
                envelope_b64url: to_b64(&bytes),
                envelope_sha256: digest(&bytes),
                expires_at_ms: op.deliver_before_ms,
            },
            NOW,
        )
        .unwrap();
    lab.apply_all("alice");
    let status = lab.status("alice");
    assert_eq!(outgoing(&status)["any_peer_applied"], false);
    assert_eq!(status["inbox_rejected"], 1);
}

#[test]
fn sessions_and_ciphertexts_are_independent_for_each_device() {
    let lab = Lab::new();
    let sender = lab.open("alice");
    let sessions = sender.sessions(&lab.conversation).unwrap();
    assert_eq!(sessions.len(), 3);
    assert_ne!(sessions[0].state, sessions[1].state);
    let op = b"same synthetic operation";
    let a = SyntheticProvider.prepare_encrypt(&sessions[0], op).unwrap();
    let b = SyntheticProvider.prepare_encrypt(&sessions[1], op).unwrap();
    assert_ne!(a.bytes, b.bytes);
    assert!(matches!(
        SyntheticProvider.prepare_decrypt(&sessions[1], &a.bytes),
        Err(Error::InvalidCiphertext)
    ));
    let mut wrong = sessions[0].routes[0].clone();
    wrong.destination_device = sessions[1].peer_device.clone();
    assert!(matches!(
        SyntheticProvider.wrap(&sessions[0], &wrong, &a.bytes),
        Err(Error::Binding)
    ));
}

#[test]
fn one_cas_conflict_rolls_back_all_devices_and_sender_sequence() {
    let lab = Lab::new();
    let mut c = lab.open("alice");
    let sessions = c.sessions(&lab.conversation).unwrap();
    let plan = c
        .prepare_text(
            &SyntheticProvider,
            &new_id(),
            &lab.conversation,
            "race",
            NOW + 60_000,
            NOW,
        )
        .unwrap();
    lab.sql("alice")
        .execute(
            "UPDATE sessions SET revision=revision+1 WHERE session_id=?1",
            [&sessions[1].session_id],
        )
        .unwrap();
    assert!(matches!(
        c.commit_send(plan, &NoFaults),
        Err(Error::CasConflict)
    ));
    assert_eq!(lab.count("alice", "outbox"), 0);
    assert_eq!(lab.count("alice", "requests"), 0);
    let after = c.sessions(&lab.conversation).unwrap();
    for (old, new) in sessions.iter().zip(&after) {
        assert_eq!(old.state, new.state);
    }
    assert_eq!(
        lab.sql("alice")
            .query_row("SELECT next_seq FROM sender_streams", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn concurrent_same_request_has_one_commit_and_three_jobs() {
    let lab = Lab::new();
    let barrier = Arc::new(Barrier::new(2));
    let request = new_id();
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let path = lab.path("alice");
            let conversation = lab.conversation.clone();
            let request = request.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let mut c = Client::open(&path).unwrap();
                let plan = c
                    .prepare_text(
                        &SyntheticProvider,
                        &request,
                        &conversation,
                        "concurrent",
                        NOW + 60_000,
                        NOW,
                    )
                    .unwrap();
                barrier.wait();
                c.commit_send(plan, &NoFaults).unwrap()
            })
        })
        .collect();
    let ids: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(ids[0], ids[1]);
    assert_eq!(lab.count("alice", "messages"), 1);
    assert_eq!(lab.count("alice", "outbox"), 3);
}

#[test]
fn fetch_commit_recovers_without_get_and_before_consume() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    lab.open("bob1")
        .fetch(&lab.relay, NOW, 50, &NoFaults)
        .unwrap();
    let (delivery, _, route) = lab.payload(1);
    assert!(
        Relay::open(&lab.relay.path)
            .unwrap()
            .payload_exists(&route.queue_id, &delivery)
            .unwrap()
    );
    // A newly opened process/store needs neither the old response nor another fetch.
    let mut receiver = lab.open("bob1");
    assert_eq!(receiver.sources().unwrap()[0].2, 1);
    receiver.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
    receiver
        .apply(&SyntheticProvider, NOW, 50, &NoFaults)
        .unwrap();
    assert_eq!(incoming(&receiver.snapshot().unwrap()), 1);
}

struct FailDecrypt {
    kind: &'static str,
}
impl CryptoProvider for FailDecrypt {
    fn id(&self) -> &'static str {
        TEST_SUITE
    }
    fn prepare_encrypt(&self, s: &Session, o: &[u8]) -> Result<PreparedCrypto> {
        SyntheticProvider.prepare_encrypt(s, o)
    }
    fn wrap(&self, s: &Session, r: &Route, c: &[u8]) -> Result<Vec<u8>> {
        SyntheticProvider.wrap(s, r, c)
    }
    fn session_hint(&self, e: &[u8]) -> Result<String> {
        SyntheticProvider.session_hint(e)
    }
    fn unwrap(&self, s: &Session, q: &Source, e: &[u8]) -> Result<Vec<u8>> {
        SyntheticProvider.unwrap(s, q, e)
    }
    fn prepare_decrypt(&self, _: &Session, _: &[u8]) -> Result<PreparedCrypto> {
        Err(match self.kind {
            "temporary" => Error::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock)),
            "key" => Error::NeedKey,
            "suite" => Error::UnsupportedSuite,
            "constraint" => Error::Sql(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE),
                None,
            )),
            "corrupt" => Error::Sql(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                None,
            )),
            _ => Error::Internal,
        })
    }
}

#[test]
fn deleted_server_payload_survives_storage_error_and_receiver_restart() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    {
        let mut c = lab.open("bob1");
        c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
        c.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
        assert_eq!(
            c.apply(&FailDecrypt { kind: "temporary" }, NOW, 50, &NoFaults)
                .unwrap()
                .deferred,
            1
        );
    }
    let (delivery, _, route) = lab.payload(1);
    assert!(
        !Relay::open(&lab.relay.path)
            .unwrap()
            .payload_exists(&route.queue_id, &delivery)
            .unwrap()
    );
    // Take the relay fully out of service. Apply has no transport argument.
    let offline = lab.root.join("relay-offline");
    std::fs::rename(lab.root.join("relay"), &offline).unwrap();
    let mut c = lab.open("bob1");
    assert_eq!(c.snapshot().unwrap()["inbox_live"], 1);
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    assert_eq!(incoming(&c.snapshot().unwrap()), 1);
    assert_eq!(lab.count("bob1", "outbox"), 1);
}

#[test]
fn unknown_error_quarantines_without_eviction_and_needs_explicit_retry() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    let mut c = lab.open("bob1");
    c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
    c.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
    c.apply(&FailDecrypt { kind: "unknown" }, NOW, 50, &NoFaults)
        .unwrap();
    assert_eq!(c.snapshot().unwrap()["inbox_quarantine"], 1);
    assert_eq!(lab.count("bob1", "outbox"), 0);
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    assert_eq!(incoming(&c.snapshot().unwrap()), 0);
    c.retry_quarantine().unwrap();
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    assert_eq!(incoming(&c.snapshot().unwrap()), 1);
}

#[test]
fn pending_key_and_unsupported_suite_survive_consume_expiry_and_gc() {
    for kind in ["key", "suite"] {
        let lab = Lab::new();
        lab.send();
        lab.dispatch("alice");
        let mut c = lab.open("bob1");
        c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
        c.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
        assert_eq!(
            c.apply(&FailDecrypt { kind }, NOW, 50, &NoFaults)
                .unwrap()
                .deferred,
            1
        );
        c.maintenance(NOW + 10 * RETENTION_MS).unwrap();
        assert_eq!(c.snapshot().unwrap()["inbox_live"], 1);
        assert_eq!(lab.count("bob1", "outbox"), 0);
    }
}

#[test]
fn two_peer_devices_and_own_sync_have_independent_facts_and_queues() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    lab.apply_all("sync");
    lab.dispatch("sync");
    lab.apply_all("alice");
    let status = lab.status("alice");
    let message = outgoing(&status);
    assert_eq!(message["any_peer_applied"], false);
    assert!(
        message["recipients"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["own_sync"] == true && r["device_applied"] == true)
    );
    lab.apply_all("bob1");
    lab.dispatch("bob1");
    lab.apply_all("alice");
    let status = lab.status("alice");
    let message = outgoing(&status);
    assert_eq!(message["any_peer_applied"], true);
    assert_eq!(
        message["recipients"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["own_sync"] == false && r["device_applied"] == true)
            .count(),
        1
    );
    let (id, _, route) = lab.payload(2);
    assert!(
        Relay::open(&lab.relay.path)
            .unwrap()
            .payload_exists(&route.queue_id, &id)
            .unwrap()
    );
    lab.apply_all("bob2");
    lab.dispatch("bob2");
    lab.apply_all("alice");
    assert!(
        outgoing(&lab.status("alice"))["recipients"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["device_applied"] == true)
    );
}

#[test]
fn admission_rejects_whole_page_and_never_evicts_consumed_pending() {
    let lab = Lab::new();
    lab.send();
    lab.send();
    lab.dispatch("alice");
    let mut c = lab.open("bob1");
    c.set_limits(Limits {
        inbox_rows: 1,
        ..Limits::default()
    })
    .unwrap();
    assert_eq!(c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap().deferred, 1);
    assert_eq!(c.sources().unwrap()[0].2, 0);
    assert_eq!(lab.count("bob1", "consume_jobs"), 0);
    assert_eq!(
        c.fetch(&lab.relay, NOW + 30_001, 1, &NoFaults)
            .unwrap()
            .saved,
        1
    );
    c.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
    assert_eq!(
        c.fetch(&lab.relay, NOW + 30_001, 1, &NoFaults)
            .unwrap()
            .deferred,
        1
    );
    assert_eq!(c.snapshot().unwrap()["inbox_live"], 1);
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    assert_eq!(
        c.fetch(&lab.relay, NOW + 60_002, 1, &NoFaults)
            .unwrap()
            .saved,
        1
    );
}

#[test]
fn outbox_admission_cannot_commit_half_a_multidevice_send() {
    let lab = Lab::new();
    let mut c = lab.open("alice");
    c.set_limits(Limits {
        outbox_rows: 2,
        ..Limits::default()
    })
    .unwrap();
    assert!(matches!(
        c.send_text(
            &SyntheticProvider,
            &new_id(),
            &lab.conversation,
            "no space",
            NOW + 60_000,
            NOW,
            &NoFaults
        ),
        Err(Error::Quota)
    ));
    assert_eq!(lab.count("alice", "outbox"), 0);
    assert!(
        c.sessions(&lab.conversation)
            .unwrap()
            .iter()
            .all(|s| s.revision == 0)
    );
}

#[test]
fn duplicate_ciphertext_applies_once_and_uses_original_receipt() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    let (_, payload, route) = lab.payload(1);
    lab.relay.put(&route, &new_id(), &payload, NOW).unwrap();
    lab.apply_all("bob1");
    assert_eq!(incoming(&lab.status("bob1")), 1);
    assert_eq!(lab.count("bob1", "outbox"), 1);
    assert_eq!(lab.count("bob1", "digest_cache"), 1);
    lab.dispatch("bob1");
    let original: String = lab
        .sql("bob1")
        .query_row("SELECT delivery_id FROM outbox", [], |r| r.get(0))
        .unwrap();
    for i in 0..12 {
        lab.relay
            .put(&route, &new_id(), &payload, NOW + 2000 + i * 2000)
            .unwrap();
        let mut c = lab.open("bob1");
        c.fetch(&lab.relay, NOW + 2000 + i * 2000, 100, &NoFaults)
            .unwrap();
        c.apply(&SyntheticProvider, NOW + 2000 + i * 2000, 100, &NoFaults)
            .unwrap();
        c.dispatch(&lab.relay, NOW + 2000 + i * 2000, 100, &NoFaults)
            .unwrap();
    }
    assert_eq!(lab.count("bob1", "outbox"), 1);
    assert_eq!(
        lab.sql("bob1")
            .query_row("SELECT delivery_id FROM outbox", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        original
    );
    assert!(
        lab.sql("bob1")
            .query_row("SELECT attempts FROM outbox", [], |r| r.get::<_, i64>(0))
            .unwrap()
            <= 8
    );
}

#[test]
fn authenticated_invalid_application_commits_state_without_message_or_receipt() {
    let lab = Lab::new();
    let sender = lab.open("alice");
    let target = lab.open("bob1").profile().device_id.clone();
    let session = sender
        .sessions(&lab.conversation)
        .unwrap()
        .into_iter()
        .find(|s| s.peer_device == target)
        .unwrap();
    let encrypted = SyntheticProvider
        .prepare_encrypt(&session, b"not valid CBOR")
        .unwrap();
    let route = &session.routes[0];
    let envelope = SyntheticProvider
        .wrap(&session, route, &encrypted.bytes)
        .unwrap();
    lab.relay
        .put(
            route,
            &new_id(),
            &MessagePut {
                generation: route.generation.clone(),
                envelope_b64url: to_b64(&envelope),
                envelope_sha256: digest(&envelope),
                expires_at_ms: NOW + 60_000,
            },
            NOW,
        )
        .unwrap();
    lab.apply_all("bob1");
    assert_eq!(lab.status("bob1")["inbox_rejected"], 1);
    assert_eq!(lab.count("bob1", "outbox"), 0);
    assert_eq!(lab.count("bob1", "logical_dedup"), 0);
    assert_eq!(
        lab.open("bob1")
            .session(&session.session_id)
            .unwrap()
            .revision,
        1
    );
    // A cache hit for rejected authenticated content must stay rejected, not applied.
    lab.relay
        .put(
            route,
            &new_id(),
            &MessagePut {
                generation: route.generation.clone(),
                envelope_b64url: to_b64(&envelope),
                envelope_sha256: digest(&envelope),
                expires_at_ms: NOW + 60_000,
            },
            NOW,
        )
        .unwrap();
    lab.apply_all("bob1");
    assert_eq!(lab.status("bob1")["inbox_rejected"], 2);
    assert_eq!(lab.status("bob1")["inbox_applied"], 0);
    assert_eq!(
        lab.open("bob1")
            .session(&session.session_id)
            .unwrap()
            .revision,
        1
    );
}

#[test]
fn unauthenticated_ciphertext_never_advances_session() {
    let lab = Lab::new();
    lab.send();
    let (_, mut payload, route) = lab.payload(1);
    let mut envelope: Value =
        serde_json::from_slice(&from_b64(&payload.envelope_b64url).unwrap()).unwrap();
    envelope["tag"] = json!("00".repeat(32));
    let bytes = serde_json::to_vec(&envelope).unwrap();
    payload.envelope_sha256 = digest(&bytes);
    payload.envelope_b64url = to_b64(&bytes);
    lab.relay.put(&route, &new_id(), &payload, NOW).unwrap();
    let mut c = lab.open("bob1");
    c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
    assert_eq!(
        c.apply(&SyntheticProvider, NOW, 50, &NoFaults)
            .unwrap()
            .stopped,
        1
    );
    assert_eq!(c.sessions(&lab.conversation).unwrap()[0].revision, 0);
    assert_eq!(lab.count("bob1", "outbox"), 0);
}

struct LostAck<'a> {
    inner: &'a LocalRelay,
    lose_put: Cell<bool>,
    lose_consume: Cell<bool>,
}
impl Transport for LostAck<'_> {
    fn put(&self, r: &Route, id: &str, p: &MessagePut, n: i64) -> Result<StorageReceipt> {
        let result = self.inner.put(r, id, p, n)?;
        if self.lose_put.replace(false) {
            Err(Error::Transport)
        } else {
            Ok(result)
        }
    }
    fn fetch(&self, s: &Source, a: u64, l: usize, n: i64) -> Result<MessagePage> {
        self.inner.fetch(s, a, l, n)
    }
    fn consume(&self, s: &Source, id: &str, n: i64) -> Result<()> {
        self.inner.consume(s, id, n)?;
        if self.lose_consume.replace(false) {
            Err(Error::Transport)
        } else {
            Ok(())
        }
    }
}

#[test]
fn lost_put_and_consume_responses_retry_same_id_without_loss() {
    let lab = Lab::new();
    lab.send();
    let lost = LostAck {
        inner: &lab.relay,
        lose_put: Cell::new(true),
        lose_consume: Cell::new(false),
    };
    assert_eq!(
        lab.open("alice")
            .dispatch(&lost, NOW, 1, &NoFaults)
            .unwrap()
            .deferred,
        1
    );
    lab.open("alice")
        .dispatch(&lab.relay, NOW + 1001, 100, &NoFaults)
        .unwrap();
    assert_eq!(
        Relay::open(&lab.relay.path).unwrap().stats().unwrap()["records"],
        3
    );
    let lost = LostAck {
        inner: &lab.relay,
        lose_put: Cell::new(false),
        lose_consume: Cell::new(true),
    };
    let mut c = lab.open("bob1");
    c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
    assert_eq!(c.consume(&lost, NOW, 50, &NoFaults).unwrap().deferred, 1);
    drop(c);
    let mut c = lab.open("bob1");
    c.consume(&lab.relay, NOW + 1001, 50, &NoFaults).unwrap();
    c.apply(&SyntheticProvider, NOW + 1001, 50, &NoFaults)
        .unwrap();
    assert_eq!(incoming(&c.snapshot().unwrap()), 1);
}

#[test]
fn late_device_receipt_updates_fact_without_restarting_cancelled_send() {
    let lab = Lab::new();
    let id = lab.send();
    lab.dispatch("alice");
    lab.apply_all("bob1");
    lab.open("alice").cancel_send(&id).unwrap();
    lab.dispatch("bob1");
    lab.apply_all("alice");
    let status = lab.status("alice");
    let message = outgoing(&status);
    assert_eq!(message["local_state"], "cancelled");
    assert_eq!(message["any_peer_applied"], true);
    assert_eq!(status["outbox_pending"], 0);
}

#[test]
fn outgoing_ttl_has_no_incoming_clock_allowance_and_retry_never_extends_it() {
    let lab = Lab::new();
    let mut c = lab.open("alice");
    assert!(matches!(
        c.send_text(
            &SyntheticProvider,
            &new_id(),
            &lab.conversation,
            "late",
            NOW + RETENTION_MS + 1,
            NOW,
            &NoFaults
        ),
        Err(Error::RetentionLimit)
    ));
    c.send_text(
        &SyntheticProvider,
        &new_id(),
        &lab.conversation,
        "short",
        NOW + 10,
        NOW,
        &NoFaults,
    )
    .unwrap();
    c.dispatch(&lab.relay, NOW + 11, 100, &NoFaults).unwrap();
    assert_eq!(outgoing(&c.snapshot().unwrap())["local_state"], "expired");
    assert_eq!(
        Relay::open(&lab.relay.path).unwrap().stats().unwrap()["records"],
        0
    );
}

#[test]
fn process_crashes_before_and_after_send_commit_have_atomic_results() {
    for (point, expected) in [("before-send-commit", 0), ("after-send-commit", 3)] {
        let lab = Lab::new();
        let request = new_id();
        let output = lab.cli(
            "alice",
            &[
                "send",
                "--conversation",
                &lab.conversation,
                "--text",
                "crash",
                "--request-id",
                &request,
                "--now-ms",
                &NOW.to_string(),
                "--expires-at-ms",
                &(NOW + 60_000).to_string(),
                "--crash-at",
                point,
            ],
        );
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(lab.count("alice", "outbox"), expected);
        let id = lab
            .open("alice")
            .send_text(
                &SyntheticProvider,
                &request,
                &lab.conversation,
                "crash",
                NOW + 60_000,
                NOW,
                &NoFaults,
            )
            .unwrap();
        assert!(valid_id(&id));
        assert_eq!(lab.count("alice", "outbox"), 3);
    }
}

#[test]
fn process_crashes_around_inbox_commit_do_not_consume_early() {
    for (point, saved) in [("before-inbox-commit", 0), ("after-inbox-commit", 1)] {
        let lab = Lab::new();
        lab.send();
        lab.dispatch("alice");
        let output = lab.cli(
            "bob1",
            &[
                "step",
                "fetch",
                "--relay-db",
                lab.relay.path.to_str().unwrap(),
                "--now-ms",
                &NOW.to_string(),
                "--crash-at",
                point,
            ],
        );
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(lab.count("bob1", "inbox"), saved);
        assert_eq!(lab.count("bob1", "consume_jobs"), saved);
        let (id, _, r) = lab.payload(1);
        assert!(
            Relay::open(&lab.relay.path)
                .unwrap()
                .payload_exists(&r.queue_id, &id)
                .unwrap()
        );
    }
}

#[test]
fn process_crash_after_consume_ack_recovers_apply_and_consume_separately() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    lab.open("bob1")
        .fetch(&lab.relay, NOW, 50, &NoFaults)
        .unwrap();
    let output = lab.cli(
        "bob1",
        &[
            "step",
            "consume",
            "--relay-db",
            lab.relay.path.to_str().unwrap(),
            "--now-ms",
            &NOW.to_string(),
            "--crash-at",
            "after-consume-ack",
        ],
    );
    assert_eq!(output.status.code(), Some(86));
    let (id, _, r) = lab.payload(1);
    assert!(
        !Relay::open(&lab.relay.path)
            .unwrap()
            .payload_exists(&r.queue_id, &id)
            .unwrap()
    );
    assert_eq!(lab.status("bob1")["inbox_live"], 1);
    let mut c = lab.open("bob1");
    c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
    c.consume(&lab.relay, NOW + LEASE_MS + 1, 50, &NoFaults)
        .unwrap();
    assert_eq!(incoming(&c.snapshot().unwrap()), 1);
    assert_eq!(c.snapshot().unwrap()["consume_pending"], 0);
}

#[test]
fn process_crashes_around_apply_commit_leave_one_projection_and_receipt() {
    for (point, applied) in [("before-apply-commit", 0), ("after-apply-commit", 1)] {
        let lab = Lab::new();
        lab.send();
        lab.dispatch("alice");
        let mut c = lab.open("bob1");
        c.fetch(&lab.relay, NOW, 50, &NoFaults).unwrap();
        c.consume(&lab.relay, NOW, 50, &NoFaults).unwrap();
        drop(c);
        let output = lab.cli(
            "bob1",
            &[
                "step",
                "apply",
                "--now-ms",
                &NOW.to_string(),
                "--crash-at",
                point,
            ],
        );
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(incoming(&lab.status("bob1")), applied);
        let mut c = lab.open("bob1");
        c.apply(&SyntheticProvider, NOW, 50, &NoFaults).unwrap();
        assert_eq!(incoming(&c.snapshot().unwrap()), 1);
        assert_eq!(lab.count("bob1", "outbox"), 1);
    }
}

#[test]
fn cbor_golden_vector_and_noncanonical_or_invalid_utf8_inputs() {
    let op = Operation {
        message_id: "00".repeat(16),
        conversation_id: "11".repeat(16),
        sender_device: "22".repeat(16),
        device_generation: "33".repeat(16),
        sender_seq: 1,
        deliver_before_ms: 1000,
        content: Content::Text("hi".into()),
    };
    let expected = format!(
        "a9000101010250{}0350{}0450{}0550{}0601071903e808626869",
        "00".repeat(16),
        "11".repeat(16),
        "22".repeat(16),
        "33".repeat(16)
    );
    let bytes = encode_operation(&op).unwrap();
    assert_eq!(hex_string(&bytes), expected);
    assert_eq!(decode_operation(&bytes).unwrap(), op);
    for sender_seq in [0, u64::MAX] {
        let boundary = Operation {
            sender_seq,
            ..op.clone()
        };
        assert_eq!(
            decode_operation(&encode_operation(&boundary).unwrap()).unwrap(),
            boundary
        );
    }
    let mut invalid = bytes.clone();
    let n = invalid.len();
    invalid[n - 2] = 0xff;
    assert!(decode_operation(&invalid).is_err());
    let mut nonminimal = bytes.clone();
    nonminimal.splice(1..2, [0x18, 0x00]);
    assert!(decode_operation(&nonminimal).is_err());
    let mut duplicate = bytes.clone();
    duplicate[3] = 0;
    assert!(decode_operation(&duplicate).is_err());
}
fn hex_string(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn read_only_status_does_not_create_read_receipts_and_journal_gap_is_explicit() {
    let lab = Lab::new();
    lab.send();
    let before = lab.count("alice", "events");
    lab.status("alice");
    lab.status("alice");
    assert_eq!(lab.count("alice", "events"), before);
    lab.sql("alice").execute_batch("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<1005) INSERT INTO events(kind) SELECT 'test-event' FROM n;").unwrap();
    let mut c = lab.open("alice");
    c.maintenance(NOW).unwrap();
    assert!(matches!(c.events(0), Err(Error::JournalRangeLost)));
    assert!(c.snapshot().unwrap()["journal_base_seq"].as_u64().unwrap() > 1);
    let snapshot = c.snapshot().unwrap();
    let base = snapshot["journal_base_seq"].as_u64().unwrap();
    assert_eq!(
        c.events(base - 1).unwrap()["journal_base_seq"],
        snapshot["journal_base_seq"]
    );
}

struct Server(std::process::Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn cli_http_roundtrip_over_real_loopback_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let config = init_relay(&root.join("relay")).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut process = command();
    process
        .args(["relay-serve", "--directory"])
        .arg(root.join("relay"))
        .arg("--listen")
        .arg(address.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _server = Server(process.spawn().unwrap());
    let endpoint = format!("http://{address}");
    let http = HttpTransport::new().unwrap();
    let mut ready = false;
    for _ in 0..50 {
        if http.service_id(&endpoint).is_ok() {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(ready, "test relay did not start");
    let mut a = Client::create(&root.join("a"), "A", None, true).unwrap();
    let mut b = Client::create(&root.join("b"), "B", None, true).unwrap();
    let qa = queue_for(&mut a, &config.service_id, &endpoint, |q| {
        http.provision(&endpoint, &config.provisioning_token, q)
    })
    .unwrap();
    let qb = queue_for(&mut b, &config.service_id, &endpoint, |q| {
        http.provision(&endpoint, &config.provisioning_token, q)
    })
    .unwrap();
    let conv = new_id();
    install_pair(&mut a, &mut b, &qa, &qb, &conv, false).unwrap();
    let now = now_ms();
    a.send_text(
        &SyntheticProvider,
        &new_id(),
        &conv,
        "HTTP hello",
        now + 60_000,
        now,
        &NoFaults,
    )
    .unwrap();
    assert_eq!(a.dispatch(&http, now, 50, &NoFaults).unwrap().succeeded, 1);
    b.fetch(&http, now, 50, &NoFaults).unwrap();
    b.consume(&http, now, 50, &NoFaults).unwrap();
    drop(b);
    let output = command()
        .args(["step", "apply", "--profile"])
        .arg(root.join("b"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut b = Client::open(&root.join("b")).unwrap();
    b.dispatch(&http, now_ms(), 50, &NoFaults).unwrap();
    a.fetch(&http, now_ms(), 50, &NoFaults).unwrap();
    a.apply(&SyntheticProvider, now_ms(), 50, &NoFaults)
        .unwrap();
    assert_eq!(outgoing(&a.snapshot().unwrap())["any_peer_applied"], true);
    assert!(validate_endpoint("http://example.com").is_err());
    assert!(validate_endpoint("http://127.0.0.1.evil.invalid").is_err());
    assert!(validate_endpoint("http://127.0.0.1/path").is_err());
}
