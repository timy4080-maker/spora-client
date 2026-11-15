use super::*;

#[test]
fn source_retry_after_is_durable_and_does_not_block_other_sources() {
    let lab = Lab::new();
    let mut bob = lab.open("bob1");
    let mut extra = bob.sources().unwrap()[0].1.clone();
    extra.queue_id = new_id();
    bob.add_source(&extra).unwrap();
    let report = bob.fetch(&RetryLater, NOW, 100, &NoFaults).unwrap();
    assert_eq!(report.deferred, 2);
    assert!(
        report
            .sources
            .iter()
            .all(|s| s.attempts == 1 && s.next_attempt_ms == NOW + 45_000)
    );
    drop(bob);
    let mut bob = lab.open("bob1");
    let early = bob
        .fetch(&RetryLater, NOW + 44_999, 100, &NoFaults)
        .unwrap();
    assert!(early.sources.iter().all(|s| s.attempts == 1));
    let sources = bob.sources().unwrap();
    bob.retry_source(&sources[1].0).unwrap();
    let healthy = SourcesTransport {
        bad_queue: sources[0].1.queue_id.clone(),
        quota: false,
        bad_calls: Cell::new(0),
    };
    let report = bob.fetch(&healthy, NOW + 44_999, 100, &NoFaults).unwrap();
    assert_eq!((report.saved, report.deferred), (1, 1));
    assert_eq!(healthy.bad_calls.get(), 0);
    let later = bob
        .fetch(&RetryLater, NOW + 45_000, 100, &NoFaults)
        .unwrap();
    assert_eq!(later.sources[0].attempts, 2);
}

struct RetryLater;
impl Transport for RetryLater {
    fn put(&self, _: &Route, _: &str, _: &MessagePut, _: i64) -> Result<StorageReceipt> {
        Err(http_retry_error(
            429,
            br#"{"code":"RATE_LIMITED","retry_after_ms":45000}"#,
        ))
    }
    fn fetch(&self, _: &Source, _: u64, _: usize, _: i64) -> Result<MessagePage> {
        Err(http_retry_error(
            429,
            br#"{"code":"RATE_LIMITED","retry_after_ms":45000}"#,
        ))
    }
    fn consume(&self, _: &Source, _: &str, _: i64) -> Result<()> {
        Err(http_retry_error(
            503,
            br#"{"code":"TEMPORARILY_UNAVAILABLE","retry_after_ms":45000}"#,
        ))
    }
}

#[test]
fn retry_after_survives_restart_and_attempt_budget_stops_both_workers() {
    let lab = Lab::new();
    lab.send();
    let mut alice = lab.open("alice");
    assert_eq!(
        alice
            .dispatch(&RetryLater, NOW, 100, &NoFaults)
            .unwrap()
            .deferred,
        3
    );
    assert_eq!(
        lab.sql("alice")
            .query_row("SELECT min(next_attempt) FROM outbox", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        NOW + 45_000
    );
    drop(alice);
    let mut alice = lab.open("alice");
    let early = alice
        .dispatch(&RetryLater, NOW + 44_999, 100, &NoFaults)
        .unwrap();
    assert_eq!(early.succeeded + early.deferred + early.stopped, 0);
    // Let one set reach the Relay, then exercise an independently persistent consume budget.
    alice
        .dispatch(&lab.relay, NOW + 45_000, 100, &NoFaults)
        .unwrap();
    let mut bob = lab.open("bob1");
    bob.fetch(&lab.relay, NOW + 45_000, 100, &NoFaults).unwrap();
    assert_eq!(
        bob.consume(&RetryLater, NOW + 45_000, 100, &NoFaults)
            .unwrap()
            .deferred,
        1
    );
    assert_eq!(
        lab.sql("bob1")
            .query_row("SELECT next_attempt FROM consume_jobs", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        NOW + 90_000
    );
    lab.sql("bob1")
        .execute(
            "UPDATE consume_jobs SET attempts=?1",
            [MAX_DELIVERY_ATTEMPTS - 1],
        )
        .unwrap();
    assert_eq!(
        lab.open("bob1")
            .consume(&RetryLater, NOW + 90_000, 100, &NoFaults)
            .unwrap()
            .stopped,
        1
    );
    assert_eq!(bob.snapshot().unwrap()["inbox_live"], 1);
    lab.send();
    lab.sql("alice")
        .execute(
            "UPDATE outbox SET attempts=?1 WHERE state='pending'",
            [MAX_DELIVERY_ATTEMPTS - 1],
        )
        .unwrap();
    assert_eq!(
        alice
            .dispatch(&RetryLater, NOW + 90_000, 100, &NoFaults)
            .unwrap()
            .stopped,
        3
    );
    let count: i64 = lab
        .sql("alice")
        .query_row(
            "SELECT count(*) FROM outbox WHERE last_error='RETRY_BUDGET_EXHAUSTED' AND attempts=?1",
            [MAX_DELIVERY_ATTEMPTS],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn history_admission_rolls_back_send_and_incoming_receipt_together() {
    let lab = Lab::new();
    let mut alice = lab.open("alice");
    alice
        .set_limits(Limits {
            history_bytes: 1,
            ..Limits::default()
        })
        .unwrap();
    let request = new_id();
    assert!(matches!(
        alice.send_text(
            &SyntheticProvider,
            &request,
            &lab.conversation,
            "hello",
            NOW + 60_000,
            NOW,
            &NoFaults
        ),
        Err(Error::HistoryQuota)
    ));
    assert_eq!(lab.count("alice", "messages"), 0);
    assert_eq!(lab.count("alice", "outbox"), 0);
    assert_eq!(lab.count("alice", "recipients"), 0);
    assert_eq!(lab.count("alice", "requests"), 0);
    assert!(
        alice
            .sessions(&lab.conversation)
            .unwrap()
            .iter()
            .all(|s| s.revision == 0)
    );
    alice.set_limits(Limits::default()).unwrap();
    lab.send();
    lab.dispatch("alice");

    let mut bob = lab.open("bob1");
    bob.set_limits(Limits {
        history_rows: 1,
        ..Limits::default()
    })
    .unwrap();
    bob.fetch(&lab.relay, NOW, 100, &NoFaults).unwrap();
    bob.consume(&lab.relay, NOW, 100, &NoFaults).unwrap();
    assert!(matches!(
        bob.apply(&SyntheticProvider, NOW, 100, &NoFaults),
        Err(Error::HistoryQuota)
    ));
    assert_eq!(lab.count("bob1", "messages"), 0);
    assert_eq!(lab.count("bob1", "outbox"), 0);
    assert_eq!(lab.count("bob1", "recipients"), 0);
    assert_eq!(lab.count("bob1", "digest_cache"), 0);
    assert_eq!(bob.sessions(&lab.conversation).unwrap()[0].revision, 0);
    assert_eq!(bob.snapshot().unwrap()["inbox_live"], 1);
    drop(bob);
    let mut bob = lab.open("bob1");
    assert!(matches!(
        bob.apply(&SyntheticProvider, NOW, 100, &NoFaults),
        Err(Error::HistoryQuota)
    ));
    bob.set_limits(Limits {
        history_rows: 2,
        ..Limits::default()
    })
    .unwrap();
    assert_eq!(
        bob.apply(&SyntheticProvider, NOW, 100, &NoFaults)
            .unwrap()
            .succeeded,
        1
    );
    assert_eq!(bob.snapshot().unwrap()["history_rows"], 2);
    assert_eq!(incoming(&bob.snapshot().unwrap()), 1);
}

fn exhaust_store_on_message(db: &Connection) {
    // Forces the real max_page_count=64 MiB limit inside the caller's transaction.
    // No fake rusqlite error: SQLite must allocate the oversized record and return FULL.
    db.execute_batch(
        "CREATE TRIGGER test_fill BEFORE INSERT ON messages BEGIN
        INSERT INTO meta(key,value) VALUES('test-full',zeroblob(67108864)); END;",
    )
    .unwrap();
}

fn assert_full(error: Error) {
    assert!(
        matches!(&error, Error::Sql(rusqlite::Error::SqliteFailure(e, _))
        if e.code == rusqlite::ErrorCode::DiskFull),
        "{error:?}"
    );
    assert_eq!(error.code(), "QUOTA_EXCEEDED");
    assert!(!error.retryable());
}

#[test]
fn real_sqlite_full_preserves_send_and_consumed_inbox_until_recovery() {
    let lab = Lab::new();
    exhaust_store_on_message(&lab.sql("alice"));
    assert_full(
        lab.open("alice")
            .send_text(
                &SyntheticProvider,
                &new_id(),
                &lab.conversation,
                "hello",
                NOW + 60_000,
                NOW,
                &NoFaults,
            )
            .unwrap_err(),
    );
    assert_eq!(lab.count("alice", "messages"), 0);
    assert_eq!(lab.count("alice", "outbox"), 0);
    assert_eq!(lab.count("alice", "requests"), 0);
    assert!(
        lab.open("alice")
            .sessions(&lab.conversation)
            .unwrap()
            .iter()
            .all(|s| s.revision == 0)
    );
    lab.sql("alice")
        .execute_batch("DROP TRIGGER test_fill")
        .unwrap();
    lab.send();
    lab.dispatch("alice");
    let mut bob = lab.open("bob1");
    bob.fetch(&lab.relay, NOW, 100, &NoFaults).unwrap();
    bob.consume(&lab.relay, NOW, 100, &NoFaults).unwrap();
    let (id, _, route) = lab.payload(1);
    assert!(
        !Relay::open(&lab.relay.path)
            .unwrap()
            .payload_exists(&route.queue_id, &id)
            .unwrap()
    );
    exhaust_store_on_message(&lab.sql("bob1"));
    assert_full(
        bob.apply(&SyntheticProvider, NOW, 100, &NoFaults)
            .unwrap_err(),
    );
    assert_eq!(lab.count("bob1", "messages"), 0);
    assert_eq!(lab.count("bob1", "outbox"), 0);
    assert_eq!(lab.count("bob1", "digest_cache"), 0);
    assert_eq!(bob.sessions(&lab.conversation).unwrap()[0].revision, 0);
    assert_eq!(bob.snapshot().unwrap()["inbox_live"], 1);
    lab.sql("bob1")
        .execute_batch("DROP TRIGGER test_fill")
        .unwrap();
    drop(bob);
    let mut bob = lab.open("bob1");
    assert_eq!(
        bob.apply(&SyntheticProvider, NOW, 100, &NoFaults)
            .unwrap()
            .succeeded,
        1
    );
    assert_eq!(incoming(&bob.snapshot().unwrap()), 1);
}

#[test]
fn permanent_storage_errors_do_not_report_deferred() {
    for kind in ["constraint", "corrupt"] {
        let lab = Lab::new();
        lab.send();
        lab.dispatch("alice");
        let mut bob = lab.open("bob1");
        bob.fetch(&lab.relay, NOW, 100, &NoFaults).unwrap();
        let result = bob.apply(&FailDecrypt { kind }, NOW, 100, &NoFaults);
        if kind == "constraint" {
            let report = result.unwrap();
            assert_eq!((report.stopped, report.deferred), (1, 0));
            assert_eq!(bob.snapshot().unwrap()["inbox_quarantine"], 1);
        } else {
            assert_eq!(result.unwrap_err().code(), "PROFILE_LOCKED");
        }
        assert_eq!(bob.snapshot().unwrap()["inbox_live"], 1);
        assert_eq!(bob.sessions(&lab.conversation).unwrap()[0].revision, 0);
    }
}

struct SourcesTransport {
    bad_queue: String,
    quota: bool,
    bad_calls: Cell<usize>,
}
impl Transport for SourcesTransport {
    fn put(&self, _: &Route, _: &str, _: &MessagePut, _: i64) -> Result<StorageReceipt> {
        unreachable!()
    }
    fn consume(&self, _: &Source, _: &str, _: i64) -> Result<()> {
        unreachable!()
    }
    fn fetch(&self, source: &Source, after: u64, _: usize, _: i64) -> Result<MessagePage> {
        let bad = source.queue_id == self.bad_queue;
        if bad {
            self.bad_calls.set(self.bad_calls.get() + 1);
        }
        let count = if after > 0 {
            0
        } else if bad && self.quota {
            2
        } else {
            1
        };
        Ok(MessagePage {
            queue_id: if bad && !self.quota {
                new_id()
            } else {
                source.queue_id.clone()
            },
            generation: source.generation.clone(),
            next_after: (after + count).to_string(),
            has_more: false,
            items: (1..=count)
                .map(|seq| PageEntry {
                    receipt: StorageReceipt {
                        service_id: source.service_id.clone(),
                        queue_id: source.queue_id.clone(),
                        generation: source.generation.clone(),
                        delivery_id: new_id(),
                        seq: seq.to_string(),
                        envelope_sha256: digest(b"opaque"),
                        accepted_at_ms: NOW,
                        expires_at_ms: NOW + 60_000,
                    },
                    envelope_b64url: to_b64(b"opaque"),
                })
                .collect(),
        })
    }
}

#[test]
fn source_poison_and_page_quota_do_not_starve_healthy_sources() {
    for quota in [false, true] {
        let lab = Lab::new();
        let mut bob = lab.open("bob1");
        let mut extra = bob.sources().unwrap()[0].1.clone();
        extra.queue_id = new_id();
        bob.add_source(&extra).unwrap();
        let sources = bob.sources().unwrap();
        let bad_id = &sources[0].0;
        let transport = SourcesTransport {
            bad_queue: sources[0].1.queue_id.clone(),
            quota,
            bad_calls: Cell::new(0),
        };
        bob.set_limits(Limits {
            inbox_rows: 1,
            ..Limits::default()
        })
        .unwrap();
        let report = bob.fetch(&transport, NOW, 100, &NoFaults).unwrap();
        assert_eq!(report.saved, 1);
        assert_eq!(
            (report.stopped, report.deferred),
            if quota { (0, 1) } else { (1, 0) }
        );
        assert_eq!(bob.sources().unwrap()[0].2, 0);
        assert_eq!(bob.sources().unwrap()[1].2, 1);
        assert_eq!(lab.count("bob1", "consume_jobs"), 1);
        if !quota {
            let events = lab.count("bob1", "events");
            drop(bob);
            let mut bob = lab.open("bob1");
            assert_eq!(
                bob.fetch(&transport, NOW, 100, &NoFaults).unwrap().stopped,
                1
            );
            assert_eq!(transport.bad_calls.get(), 1);
            assert_eq!(lab.count("bob1", "events"), events);
            let health = bob.snapshot().unwrap()["source_health"].clone();
            assert_eq!(health[0]["source_id"], *bad_id);
            assert_eq!(health[0]["error"], "BINDING_MISMATCH");
            assert!(
                lab.cli("bob1", &["retry-source", "--source", bad_id])
                    .status
                    .success()
            );
            bob.fetch(&transport, NOW, 100, &NoFaults).unwrap();
            assert_eq!(transport.bad_calls.get(), 2);
        }
    }
}

fn counter_cipher(session: &Session, counter: u64) -> Vec<u8> {
    let mut sender = session.clone();
    let mut state: Value = serde_json::from_slice(&sender.state).unwrap();
    state["sent"] = json!(counter - 1);
    sender.state = serde_json::to_vec(&state).unwrap();
    SyntheticProvider
        .prepare_encrypt(&sender, b"test")
        .unwrap()
        .bytes
}

#[test]
fn synthetic_window_bounds_future_old_and_duplicate_counters_after_restart() {
    let lab = Lab::new();
    let mut receiver = lab
        .open("bob1")
        .sessions(&lab.conversation)
        .unwrap()
        .remove(0);
    for counter in [257, 1_000_000, u64::MAX] {
        assert!(matches!(
            SyntheticProvider.prepare_decrypt(&receiver, &counter_cipher(&receiver, counter)),
            Err(Error::InvalidCiphertext)
        ));
    }
    for counter in [256, 1, 257, 2] {
        let prepared = SyntheticProvider
            .prepare_decrypt(&receiver, &counter_cipher(&receiver, counter))
            .unwrap();
        receiver.state = prepared.state;
        // Serialized provider state is the only replay memory available on restart.
        receiver = serde_json::from_slice(&serde_json::to_vec(&receiver).unwrap()).unwrap();
    }
    for counter in [1, 2, 256, 257, 514] {
        assert!(matches!(
            SyntheticProvider.prepare_decrypt(&receiver, &counter_cipher(&receiver, counter)),
            Err(Error::InvalidCiphertext)
        ));
    }
    let mut legacy: Value = serde_json::from_slice(&receiver.state).unwrap();
    legacy["received"] = json!({"1":"legacy-unused-digest"});
    receiver.state = serde_json::to_vec(&legacy).unwrap();
    assert!(matches!(
        SyntheticProvider.prepare_decrypt(&receiver, &counter_cipher(&receiver, 1)),
        Err(Error::InvalidCiphertext)
    ));
    let prepared = SyntheticProvider
        .prepare_decrypt(&receiver, &counter_cipher(&receiver, 2))
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&prepared.state).unwrap()["received"],
        json!([1, 2])
    );
}

struct ClampReceipt<'a>(&'a LocalRelay);
impl Transport for ClampReceipt<'_> {
    fn put(&self, r: &Route, id: &str, p: &MessagePut, now: i64) -> Result<StorageReceipt> {
        let mut receipt = self.0.put(r, id, p, now)?;
        assert_eq!(receipt.expires_at_ms, p.expires_at_ms);
        receipt.expires_at_ms -= 1;
        Ok(receipt)
    }
    fn fetch(&self, s: &Source, a: u64, l: usize, n: i64) -> Result<MessagePage> {
        self.0.fetch(s, a, l, n)
    }
    fn consume(&self, s: &Source, id: &str, n: i64) -> Result<()> {
        self.0.consume(s, id, n)
    }
}

#[test]
fn relay_expiry_must_echo_and_receipt_jobs_have_per_device_diagnostics() {
    let lab = Lab::new();
    lab.send();
    let report = lab
        .open("alice")
        .dispatch(&ClampReceipt(&lab.relay), NOW, 100, &NoFaults)
        .unwrap();
    assert_eq!((report.succeeded, report.stopped), (0, 3));
    for r in outgoing(&lab.status("alice"))["recipients"]
        .as_array()
        .unwrap()
    {
        assert_eq!(r["relay_stored_copies"], 0);
        assert_eq!(r["paths"][0]["last_error"], "BINDING_MISMATCH");
    }
    lab.apply_all("bob1");
    let status = lab.status("bob1");
    assert_eq!(status["messages"].as_array().unwrap().len(), 1);
    assert_eq!(status["receipt_operations"].as_array().unwrap().len(), 1);
    let ack = &status["receipt_operations"][0];
    assert_eq!(ack["recipients"][0]["relay_stored_copies"], 0);
    assert_eq!(ack["recipients"][0]["paths"][0]["state"], "pending");
    assert!(ack["recipients"][0].get("device_applied").is_none());
    lab.dispatch("bob1");
    assert_eq!(
        lab.status("bob1")["receipt_operations"][0]["recipients"][0]["relay_stored_copies"],
        1
    );
    lab.apply_all("alice");
    // Receipt application is not acknowledged recursively.
    assert_eq!(lab.count("alice", "outbox"), 3);
}

struct QuarantineOnUnwrap {
    profile: PathBuf,
}
impl CryptoProvider for QuarantineOnUnwrap {
    fn id(&self) -> &'static str {
        TEST_SUITE
    }
    fn prepare_encrypt(&self, s: &Session, b: &[u8]) -> Result<PreparedCrypto> {
        SyntheticProvider.prepare_encrypt(s, b)
    }
    fn wrap(&self, s: &Session, r: &Route, b: &[u8]) -> Result<Vec<u8>> {
        SyntheticProvider.wrap(s, r, b)
    }
    fn session_hint(&self, b: &[u8]) -> Result<String> {
        SyntheticProvider.session_hint(b)
    }
    fn unwrap(&self, s: &Session, q: &Source, b: &[u8]) -> Result<Vec<u8>> {
        let bytes = SyntheticProvider.unwrap(s, q, b)?;
        Connection::open(self.profile.join("profile.db"))?.execute(
            "UPDATE inbox SET state='quarantine' WHERE state='stored'",
            [],
        )?;
        Ok(bytes)
    }
    fn prepare_decrypt(&self, s: &Session, b: &[u8]) -> Result<PreparedCrypto> {
        SyntheticProvider.prepare_decrypt(s, b)
    }
}

#[test]
fn cached_apply_rechecks_inbox_before_finishing_or_reissuing_receipt() {
    let lab = Lab::new();
    lab.send();
    lab.dispatch("alice");
    lab.apply_all("bob1");
    lab.dispatch("bob1");
    let (_, payload, route) = lab.payload(1);
    lab.relay
        .put(&route, &new_id(), &payload, NOW + 2000)
        .unwrap();
    let mut bob = lab.open("bob1");
    bob.fetch(&lab.relay, NOW + 2000, 100, &NoFaults).unwrap();
    bob.apply(
        &QuarantineOnUnwrap {
            profile: lab.path("bob1"),
        },
        NOW + 2000,
        100,
        &NoFaults,
    )
    .unwrap();
    let status = bob.snapshot().unwrap();
    assert_eq!(status["inbox_applied"], 1);
    assert_eq!(status["inbox_quarantine"], 1);
    assert_eq!(status["inbox_live"], 1);
    assert_eq!(status["outbox_pending"], 0);
}
