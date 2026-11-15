use crate::store::{event, load_session, save_session, source_id};
use crate::*;
use rand::Rng;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

struct PlannedEnvelope {
    route: Route,
    delivery_id: String,
    payload: MessagePut,
}
struct PlannedDevice {
    session: Session,
    state: Vec<u8>,
    envelopes: Vec<PlannedEnvelope>,
}
pub struct SendPlan {
    operation: Operation,
    request_id: String,
    fingerprint: String,
    contact_id: String,
    expected_seq: i64,
    devices: Vec<PlannedDevice>,
}
impl SendPlan {
    pub fn message_id(&self) -> &str {
        &self.operation.message_id
    }
}
#[derive(Default, Debug, Serialize)]
pub struct WorkReport {
    pub succeeded: usize,
    pub deferred: usize,
    pub stopped: usize,
}

#[derive(Default, Debug, Serialize)]
pub struct FetchReport {
    pub saved: usize,
    pub deferred: usize,
    pub stopped: usize,
    pub sources: Vec<SourceReport>,
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceReport {
    pub source_id: String,
    pub saved: usize,
    pub paused: bool,
    pub error: Option<String>,
    pub attempts: u32,
    pub next_attempt_ms: i64,
}

fn plan_device(
    provider: &dyn CryptoProvider,
    session: &Session,
    op: &Operation,
) -> Result<PlannedDevice> {
    let result = provider.prepare_encrypt(session, &encode_operation(op)?)?;
    let mut envelopes = Vec::new();
    for route in &session.routes {
        if route.destination_device != session.peer_device
            || route.device_generation != session.peer_generation
        {
            return Err(Error::Binding);
        }
        let bytes = provider.wrap(session, route, &result.bytes)?;
        if bytes.len() > MAX_ENVELOPE {
            return Err(Error::InvalidArgument("envelope too large"));
        }
        envelopes.push(PlannedEnvelope {
            route: route.clone(),
            delivery_id: new_id(),
            payload: MessagePut {
                generation: route.generation.clone(),
                envelope_b64url: to_b64(&bytes),
                envelope_sha256: digest(&bytes),
                expires_at_ms: op.deliver_before_ms,
            },
        });
    }
    if envelopes.is_empty() {
        return Err(Error::InvalidArgument("no device route"));
    }
    Ok(PlannedDevice {
        session: session.clone(),
        state: result.state,
        envelopes,
    })
}
fn ensure_outbox_budget(conn: &Connection, extra: usize, limits: &Limits) -> Result<()> {
    let count: i64 = conn.query_row("SELECT count(*) FROM outbox", [], |r| r.get(0))?;
    if count as usize + extra > limits.outbox_rows {
        return Err(Error::Quota);
    }
    Ok(())
}
fn insert_envelopes(
    conn: &Connection,
    operation: &Operation,
    device: &PlannedDevice,
) -> Result<()> {
    for envelope in &device.envelopes {
        conn.execute("INSERT INTO outbox(job_id,operation_id,destination,route_id,route_version,route,delivery_id,payload,expires) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",params![new_id(),operation.message_id,device.session.peer_device,envelope.route.route_id,envelope.route.version as i64,serde_json::to_string(&envelope.route)?,envelope.delivery_id,serde_json::to_string(&envelope.payload)?,operation.deliver_before_ms])?;
    }
    Ok(())
}
fn insert_message(
    conn: &Connection,
    op: &Operation,
    contact: &str,
    direction: &str,
    state: &str,
    limits: &Limits,
) -> Result<()> {
    let bytes = encode_operation(op)?;
    let (rows, used): (i64, i64) = conn.query_row(
        "SELECT count(*),coalesce(sum(length(operation)),0) FROM messages",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if rows as usize >= limits.history_rows
        || bytes.len() > limits.history_bytes.saturating_sub(used as usize)
    {
        return Err(Error::HistoryQuota);
    }
    conn.execute("INSERT INTO messages(message_id,contact_id,conversation_id,direction,kind,operation,state,expires) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![op.message_id,contact,op.conversation_id,direction,if matches!(op.content,Content::Text(_)){"text"}else{"receipt"},bytes,state,op.deliver_before_ms])?;
    Ok(())
}
fn parse_seq(text: &str) -> Result<u64> {
    let seq = text.parse::<u64>().map_err(|_| Error::Binding)?;
    if seq.to_string() != text || seq > i64::MAX as u64 {
        return Err(Error::Binding);
    }
    Ok(seq)
}
fn validate_receipt(
    receipt: &StorageReceipt,
    route: &Route,
    delivery: &str,
    payload: &MessagePut,
) -> Result<()> {
    if receipt.service_id != route.service_id
        || receipt.queue_id != route.queue_id
        || receipt.generation != route.generation
        || receipt.delivery_id != delivery
        || receipt.envelope_sha256 != payload.envelope_sha256
        || receipt.expires_at_ms != payload.expires_at_ms
        || receipt.accepted_at_ms >= receipt.expires_at_ms
        || parse_seq(&receipt.seq)? == 0
    {
        return Err(Error::Binding);
    }
    Ok(())
}

impl Client {
    pub fn prepare_text(
        &self,
        provider: &dyn CryptoProvider,
        request_id: &str,
        conversation: &str,
        text: &str,
        expires: i64,
        now: i64,
    ) -> Result<SendPlan> {
        if provider.id() != TEST_SUITE {
            return Err(Error::TestProfileRequired);
        }
        if !valid_id(request_id) || !valid_id(conversation) || text.is_empty() || text.len() > 4096
        {
            return Err(Error::InvalidArgument("request/conversation/text"));
        }
        if expires <= now {
            return Err(Error::Expired);
        }
        if expires > now + RETENTION_MS - 30_000 {
            return Err(Error::RetentionLimit);
        }
        let sessions = self.sessions(conversation)?;
        let contact_id = sessions
            .iter()
            .find(|s| !s.own_sync)
            .ok_or(Error::NeedKey)?
            .contact_id
            .clone();
        let expected_seq: i64 = self.conn.query_row(
            "SELECT next_seq FROM sender_streams WHERE conversation_id=?1",
            [conversation],
            |r| r.get(0),
        )?;
        if expected_seq == i64::MAX {
            return Err(Error::InvalidArgument("sender sequence exhausted"));
        }
        let operation = Operation {
            message_id: new_id(),
            conversation_id: conversation.into(),
            sender_device: self.profile.device_id.clone(),
            device_generation: self.profile.device_generation.clone(),
            sender_seq: expected_seq as u64,
            deliver_before_ms: expires,
            content: Content::Text(text.into()),
        };
        let devices = sessions
            .iter()
            .map(|s| plan_device(provider, s, &operation))
            .collect::<Result<_>>()?;
        let fingerprint = digest(&serde_json::to_vec(&(conversation, text, expires))?);
        Ok(SendPlan {
            operation,
            request_id: request_id.into(),
            fingerprint,
            contact_id,
            expected_seq,
            devices,
        })
    }
    pub fn commit_send(&mut self, plan: SendPlan, faults: &dyn Faults) -> Result<String> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some((fingerprint, id)) = tx
            .query_row(
                "SELECT fingerprint,message_id FROM requests WHERE request_id=?1",
                [&plan.request_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?
        {
            if fingerprint != plan.fingerprint {
                return Err(Error::Conflict);
            }
            tx.commit()?;
            return Ok(id);
        }
        ensure_outbox_budget(
            &tx,
            plan.devices.iter().map(|d| d.envelopes.len()).sum(),
            &self.limits,
        )?;
        if tx.execute("UPDATE sender_streams SET next_seq=next_seq+1 WHERE conversation_id=?1 AND next_seq=?2",params![plan.operation.conversation_id,plan.expected_seq])?!=1 {return Err(Error::CasConflict);}
        // Device list is immutable through provisioning, but newly added devices still invalidate a stale snapshot.
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM sessions WHERE conversation_id=?1",
            [&plan.operation.conversation_id],
            |r| r.get(0),
        )?;
        if count as usize != plan.devices.len() {
            return Err(Error::CasConflict);
        }
        for device in &plan.devices {
            save_session(&tx, &device.session, device.state.clone())?;
            insert_envelopes(&tx, &plan.operation, device)?;
            tx.execute("INSERT INTO recipients(message_id,device_id,session_id,own_sync) VALUES(?1,?2,?3,?4)",params![plan.operation.message_id,device.session.peer_device,device.session.session_id,device.session.own_sync])?;
        }
        insert_message(
            &tx,
            &plan.operation,
            &plan.contact_id,
            "outgoing",
            "queued",
            &self.limits,
        )?;
        tx.execute(
            "INSERT INTO requests VALUES(?1,?2,?3,?4)",
            params![
                plan.request_id,
                plan.fingerprint,
                plan.operation.message_id,
                plan.operation.deliver_before_ms + DEDUP_MS
            ],
        )?;
        event(
            &tx,
            "message_queued",
            Some(&plan.operation.message_id),
            None,
        )?;
        faults.hit(CrashPoint::BeforeSendCommit)?;
        tx.commit()?;
        faults.hit(CrashPoint::AfterSendCommit)?;
        Ok(plan.operation.message_id)
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit provider, clock and crash hook keep the transaction harness independent of globals"
    )]
    pub fn send_text(
        &mut self,
        provider: &dyn CryptoProvider,
        request_id: &str,
        conversation: &str,
        text: &str,
        expires: i64,
        now: i64,
        faults: &dyn Faults,
    ) -> Result<String> {
        let fingerprint = digest(&serde_json::to_vec(&(conversation, text, expires))?);
        if let Some((stored, id)) = self
            .conn
            .query_row(
                "SELECT fingerprint,message_id FROM requests WHERE request_id=?1",
                [request_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?
        {
            if stored != fingerprint {
                return Err(Error::Conflict);
            }
            return Ok(id);
        }
        for _ in 0..8 {
            let plan = self.prepare_text(provider, request_id, conversation, text, expires, now)?;
            match self.commit_send(plan, faults) {
                Err(Error::CasConflict) => continue,
                result => return result,
            }
        }
        Err(Error::CasConflict)
    }
    pub fn cancel_send(&mut self, id: &str) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed=tx.execute("UPDATE messages SET state='cancelled' WHERE message_id=?1 AND direction='outgoing' AND kind='text' AND state='queued'",[id])?;
        tx.execute("UPDATE outbox SET state='stopped',last_error='CANCELLED' WHERE operation_id=?1 AND state IN ('pending','backoff','in_flight')",[id])?;
        if changed > 0 {
            event(&tx, "send_cancelled", Some(id), None)?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn dispatch(
        &mut self,
        transport: &dyn Transport,
        now: i64,
        limit: usize,
        faults: &dyn Faults,
    ) -> Result<WorkReport> {
        let mut report = WorkReport::default();
        for _ in 0..limit {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute("UPDATE outbox SET state='pending',worker_id=NULL WHERE state='in_flight' AND lease_until<=?1",[now])?;
            report.stopped += tx.execute("UPDATE outbox SET state='stopped',last_error='RETRY_BUDGET_EXHAUSTED' WHERE state IN ('pending','backoff') AND attempts>=?1", [MAX_DELIVERY_ATTEMPTS])?;
            tx.execute("UPDATE outbox SET state='stopped',last_error='EXPIRED' WHERE expires<=?1 AND state IN ('pending','backoff','in_flight')",[now])?;
            tx.execute(
                "UPDATE messages SET state='expired' WHERE state='queued' AND expires<=?1",
                [now],
            )?;
            let row:Option<(String,String,String,String)>=tx.query_row("SELECT job_id,route,delivery_id,payload FROM outbox WHERE state IN ('pending','backoff') AND next_attempt<=?1 ORDER BY rowid LIMIT 1",[now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
            let Some((job, route_raw, delivery, payload_raw)) = row else {
                tx.commit()?;
                break;
            };
            let worker = new_id();
            tx.execute("UPDATE outbox SET state='in_flight',worker_id=?1,lease_until=?2,attempts=attempts+1 WHERE job_id=?3",params![worker,now+LEASE_MS,job])?;
            let attempts: i64 =
                tx.query_row("SELECT attempts FROM outbox WHERE job_id=?1", [&job], |r| {
                    r.get(0)
                })?;
            tx.commit()?;
            let route: Route = serde_json::from_str(&route_raw)?;
            let payload: MessagePut = serde_json::from_str(&payload_raw)?;
            let result = transport
                .put(&route, &delivery, &payload, now)
                .and_then(|receipt| {
                    validate_receipt(&receipt, &route, &delivery, &payload)?;
                    Ok(receipt)
                });
            match result {
                Ok(receipt) => {
                    faults.hit(CrashPoint::AfterPutAck)?;
                    let tx = self
                        .conn
                        .transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let (had_receipt, op): (bool, String) = tx.query_row(
                        "SELECT receipt IS NOT NULL,operation_id FROM outbox WHERE job_id=?1",
                        [&job],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?;
                    tx.execute("UPDATE outbox SET state=CASE WHEN state='stopped' THEN state ELSE 'stored' END,receipt=?1,worker_id=NULL,last_error=CASE WHEN state='stopped' THEN last_error ELSE NULL END WHERE job_id=?2",params![serde_json::to_string(&receipt)?,job])?;
                    if !had_receipt {
                        event(&tx, "path_fact_changed", Some(&op), Some("relay_stored"))?;
                    }
                    tx.commit()?;
                    report.succeeded += 1;
                }
                Err(error) => {
                    let transient = error.retryable() || matches!(error, Error::Quota);
                    let retry = transient && attempts < MAX_DELIVERY_ATTEMPTS;
                    let code = if transient && !retry {
                        "RETRY_BUDGET_EXHAUSTED"
                    } else {
                        error.code()
                    };
                    self.conn.execute("UPDATE outbox SET state=?1,next_attempt=?2,last_error=?3,worker_id=NULL WHERE job_id=?4 AND worker_id=?5 AND state='in_flight'",params![if retry{"backoff"}else{"stopped"},now.saturating_add(retry_delay_ms(attempts, &error)),code,job,worker])?;
                    if retry {
                        report.deferred += 1;
                    } else {
                        report.stopped += 1;
                    }
                }
            }
        }
        Ok(report)
    }
    pub fn fetch(
        &mut self,
        transport: &dyn Transport,
        now: i64,
        limit: usize,
        faults: &dyn Faults,
    ) -> Result<FetchReport> {
        let mut report = FetchReport::default();
        for (id, source, cursor) in self.sources()? {
            let key = format!("source_health/{id}");
            let prior: Option<String> = self
                .conn
                .query_row("SELECT value FROM meta WHERE key=?1", [&key], |r| r.get(0))
                .optional()?;
            let mut status: SourceReport = match prior {
                Some(value) => serde_json::from_str(&value)?,
                None => SourceReport {
                    source_id: id,
                    ..SourceReport::default()
                },
            };
            status.saved = 0;
            if status.paused {
                report.stopped += 1;
                report.sources.push(status);
                continue;
            }
            if now < status.next_attempt_ms {
                report.deferred += 1;
                report.sources.push(status);
                continue;
            }
            let result = transport
                .fetch(&source, cursor, limit, now)
                .and_then(|page| self.ingest_page(&source, cursor, &page, faults));
            match result {
                Ok(saved) => {
                    status.saved = saved;
                    status.error = None;
                    status.attempts = 0;
                    status.next_attempt_ms = 0;
                    report.saved += saved;
                    self.conn.execute("DELETE FROM meta WHERE key=?1", [&key])?;
                }
                Err(error) => {
                    if error.storage_attention_required() {
                        return Err(error);
                    }
                    status.paused = !error.retryable() && !matches!(error, Error::Quota);
                    status.error = Some(error.code().into());
                    status.attempts = status.attempts.saturating_add(1);
                    status.next_attempt_ms =
                        now.saturating_add(retry_delay_ms(status.attempts.into(), &error));
                    let tx = self
                        .conn
                        .transaction_with_behavior(TransactionBehavior::Immediate)?;
                    tx.execute("INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        params![key, serde_json::to_string(&status)?])?;
                    if status.paused {
                        event(&tx, "security_attention_required", None, Some(error.code()))?;
                        report.stopped += 1;
                    } else {
                        report.deferred += 1;
                    }
                    tx.commit()?;
                }
            }
            report.sources.push(status);
        }
        Ok(report)
    }
    pub fn retry_source(&mut self, id: &str) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sources WHERE source_id=?1)",
            [id],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(Error::NotFound);
        }
        tx.execute(
            "DELETE FROM meta WHERE key=?1",
            [format!("source_health/{id}")],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn ingest_page(
        &mut self,
        source: &Source,
        expected_cursor: u64,
        page: &MessagePage,
        faults: &dyn Faults,
    ) -> Result<usize> {
        if page.queue_id != source.queue_id
            || page.generation != source.generation
            || page.items.len() > 100
        {
            return Err(Error::Binding);
        }
        let next = parse_seq(&page.next_after)?;
        let mut last = expected_cursor;
        let mut entries = Vec::new();
        for item in &page.items {
            let r = &item.receipt;
            let seq = parse_seq(&r.seq)?;
            let bytes = from_b64(&item.envelope_b64url)?;
            if r.service_id != source.service_id
                || r.queue_id != source.queue_id
                || r.generation != source.generation
                || !valid_id(&r.delivery_id)
                || seq <= last
                || bytes.is_empty()
                || bytes.len() > MAX_ENVELOPE
                || digest(&bytes) != r.envelope_sha256
                || r.accepted_at_ms >= r.expires_at_ms
            {
                return Err(Error::Binding);
            }
            entries.push((r, bytes));
            last = seq;
        }
        if next < last || (page.has_more && page.items.is_empty()) {
            return Err(Error::Binding);
        }
        let sid = source_id(source);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (current, stored_source): (i64, String) = tx.query_row(
            "SELECT cursor,data FROM sources WHERE source_id=?1",
            [&sid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if current as u64 != expected_cursor {
            return Err(Error::CasConflict);
        }
        if stored_source != serde_json::to_string(source)? {
            return Err(Error::Binding);
        }
        let (mut rows,mut bytes_used):(i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(envelope)),0) FROM inbox WHERE envelope IS NOT NULL",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let mut added = 0;
        for (receipt, bytes) in entries {
            let encoded = serde_json::to_string(receipt)?;
            if let Some(existing) = tx
                .query_row(
                    "SELECT receipt FROM inbox WHERE source_id=?1 AND delivery_id=?2",
                    params![sid, receipt.delivery_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if existing != encoded {
                    return Err(Error::Conflict);
                }
                continue;
            }
            rows += 1;
            bytes_used += bytes.len() as i64;
            if rows as usize > self.limits.inbox_rows
                || bytes_used as usize > self.limits.inbox_bytes
            {
                return Err(Error::Quota);
            }
            tx.execute("INSERT INTO inbox(source_id,delivery_id,envelope,receipt,envelope_digest,expires) VALUES(?1,?2,?3,?4,?5,?6)",params![sid,receipt.delivery_id,bytes,encoded,receipt.envelope_sha256,receipt.expires_at_ms])?;
            let id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO consume_jobs(inbox_id,source,delivery_id) VALUES(?1,?2,?3)",
                params![id, stored_source, receipt.delivery_id],
            )?;
            added += 1;
        }
        tx.execute(
            "UPDATE sources SET cursor=?1 WHERE source_id=?2",
            params![next as i64, sid],
        )?;
        faults.hit(CrashPoint::BeforeInboxCommit)?;
        tx.commit()?;
        faults.hit(CrashPoint::AfterInboxCommit)?;
        Ok(added)
    }
    pub fn consume(
        &mut self,
        transport: &dyn Transport,
        now: i64,
        limit: usize,
        faults: &dyn Faults,
    ) -> Result<WorkReport> {
        let mut report = WorkReport::default();
        for _ in 0..limit {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute("UPDATE consume_jobs SET state='pending',worker_id=NULL WHERE state='in_flight' AND lease_until<=?1",[now])?;
            report.stopped += tx.execute("UPDATE consume_jobs SET state='stopped',last_error='RETRY_BUDGET_EXHAUSTED' WHERE state IN ('pending','backoff') AND attempts>=?1", [MAX_DELIVERY_ATTEMPTS])?;
            let row:Option<(i64,String,String)>=tx.query_row("SELECT inbox_id,source,delivery_id FROM consume_jobs WHERE state IN ('pending','backoff') AND next_attempt<=?1 ORDER BY inbox_id LIMIT 1",[now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let Some((id, source, delivery)) = row else {
                tx.commit()?;
                break;
            };
            let worker = new_id();
            tx.execute("UPDATE consume_jobs SET state='in_flight',worker_id=?1,lease_until=?2,attempts=attempts+1 WHERE inbox_id=?3",params![worker,now+LEASE_MS,id])?;
            let attempts: i64 = tx.query_row(
                "SELECT attempts FROM consume_jobs WHERE inbox_id=?1",
                [id],
                |r| r.get(0),
            )?;
            tx.commit()?;
            let source: Source = serde_json::from_str(&source)?;
            match transport.consume(&source, &delivery, now) {
                Ok(()) => {
                    faults.hit(CrashPoint::AfterConsumeAck)?;
                    self.conn.execute("UPDATE consume_jobs SET state='done',worker_id=NULL,last_error=NULL WHERE inbox_id=?1",[id])?;
                    report.succeeded += 1;
                }
                Err(error) => {
                    let transient = error.retryable() || matches!(error, Error::Quota);
                    let retry = transient && attempts < MAX_DELIVERY_ATTEMPTS;
                    let code = if transient && !retry {
                        "RETRY_BUDGET_EXHAUSTED"
                    } else {
                        error.code()
                    };
                    self.conn.execute("UPDATE consume_jobs SET state=?1,worker_id=NULL,next_attempt=?2,last_error=?3 WHERE inbox_id=?4 AND worker_id=?5 AND state='in_flight'",params![if retry{"backoff"}else{"stopped"},now.saturating_add(retry_delay_ms(attempts, &error)),code,id,worker])?;
                    if retry {
                        report.deferred += 1;
                    } else {
                        report.stopped += 1;
                    }
                }
            }
        }
        Ok(report)
    }

    pub fn apply(
        &mut self,
        provider: &dyn CryptoProvider,
        now: i64,
        limit: usize,
        faults: &dyn Faults,
    ) -> Result<WorkReport> {
        if provider.id() != TEST_SUITE {
            return Err(Error::TestProfileRequired);
        }
        let ids = {
            let mut stmt=self.conn.prepare("SELECT inbox_id FROM inbox WHERE state IN ('stored','pending_key','pending_suite') ORDER BY inbox_id LIMIT ?1")?;
            stmt.query_map([limit as i64], |r| r.get::<_, i64>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut report = WorkReport::default();
        for id in ids {
            match self.apply_one(provider, id, now, faults) {
                Ok(()) => report.succeeded += 1,
                Err(error) => {
                    if error.storage_attention_required() {
                        return Err(error);
                    }
                    let (state, terminal) = match error {
                        Error::NeedKey => ("pending_key", false),
                        Error::UnsupportedSuite => ("pending_suite", false),
                        Error::InvalidCiphertext => ("rejected", true),
                        _ if error.retryable() || matches!(error, Error::Quota) => {
                            ("stored", false)
                        }
                        _ => ("quarantine", false),
                    };
                    let tx = self
                        .conn
                        .transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let changed=tx.execute("UPDATE inbox SET state=?1,error=?2,envelope=CASE WHEN ?3 THEN NULL ELSE envelope END WHERE inbox_id=?4 AND state IN ('stored','pending_key','pending_suite')",params![state,error.code(),terminal,id])?;
                    if state == "quarantine" && changed > 0 {
                        event(&tx, "security_attention_required", None, Some(error.code()))?;
                    }
                    tx.commit()?;
                    if terminal || state == "quarantine" {
                        report.stopped += 1;
                    } else {
                        report.deferred += 1;
                    }
                }
            }
        }
        Ok(report)
    }
    fn apply_one(
        &mut self,
        provider: &dyn CryptoProvider,
        id: i64,
        now: i64,
        faults: &dyn Faults,
    ) -> Result<()> {
        let row:Option<(Vec<u8>,String,String)>=self.conn.query_row("SELECT i.envelope,s.data,i.receipt FROM inbox i JOIN sources s ON s.source_id=i.source_id WHERE i.inbox_id=?1 AND i.state IN ('stored','pending_key','pending_suite')",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((envelope, source_raw, receipt_raw)) = row else {
            return Ok(());
        };
        let source: Source = serde_json::from_str(&source_raw)?;
        let transport_receipt: StorageReceipt = serde_json::from_str(&receipt_raw)?;
        let session = load_session(&self.conn, &provider.session_hint(&envelope)?)?;
        let ciphertext = provider.unwrap(&session, &source, &envelope)?;
        let crypto_digest = digest(&ciphertext);
        let cached:Option<(Option<String>,String)>=self.conn.query_row("SELECT receipt_id,outcome FROM digest_cache WHERE session_id=?1 AND session_generation=?2 AND peer_device=?3 AND digest=?4",params![session.session_id,session.session_generation,session.peer_device,crypto_digest],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((receipt_id, outcome)) = cached {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_session_revision(&tx, &session)?;
            if !inbox_pending(&tx, id)? {
                tx.commit()?;
                return Ok(());
            }
            if let Some(receipt) = receipt_id {
                reissue_receipt(&tx, &receipt, now)?;
            }
            finish_inbox(
                &tx,
                id,
                &outcome,
                if outcome == "rejected" {
                    Some("CACHED_REJECTION")
                } else {
                    None
                },
            )?;
            tx.commit()?;
            return Ok(());
        }
        let prepared = provider.prepare_decrypt(&session, &ciphertext)?;
        let op = decode_operation(&prepared.bytes);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_session_revision(&tx, &session)?;
        if !inbox_pending(&tx, id)? {
            tx.commit()?;
            return Ok(());
        }
        let mut new_state = prepared.state;
        let mut receipt_id: Option<String> = None;
        let mut rejection: Option<&str> = None;
        match op {
            Err(_) => rejection = Some("INVALID_APPLICATION_OPERATION"),
            Ok(op) => {
                if op.sender_device != session.peer_device
                    || op.device_generation != session.peer_generation
                    || op.conversation_id != session.conversation_id
                    || op.deliver_before_ms != transport_receipt.expires_at_ms
                {
                    rejection = Some("APPLICATION_BINDING_MISMATCH");
                } else if now > op.deliver_before_ms + 30_000 {
                    rejection = Some("APPLICATION_EXPIRED");
                } else if matches!(&op.content,Content::Text(text) if text.is_empty() || text.len()>4096)
                {
                    rejection = Some("INVALID_TEXT");
                } else {
                    let fingerprint = digest(&prepared.bytes);
                    let prior:Option<(String,Option<String>)>=tx.query_row("SELECT fingerprint,receipt_id FROM logical_dedup WHERE contact_id=?1 AND conversation_id=?2 AND message_id=?3",params![session.contact_id,op.conversation_id,op.message_id],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                    if let Some((old, old_receipt)) = prior {
                        if old != fingerprint {
                            rejection = Some("LOGICAL_CONTENT_CONFLICT");
                            event(
                                &tx,
                                "security_attention_required",
                                Some(&op.message_id),
                                rejection,
                            )?;
                        } else {
                            receipt_id = old_receipt;
                            if let Some(ref receipt) = receipt_id {
                                reissue_receipt(&tx, receipt, now)?;
                            }
                        }
                    } else {
                        match &op.content {
                            Content::Text(_) => {
                                ensure_outbox_budget(&tx, session.routes.len(), &self.limits)?;
                                let seq: i64 = tx.query_row(
                                    "SELECT next_seq FROM sender_streams WHERE conversation_id=?1",
                                    [&op.conversation_id],
                                    |r| r.get(0),
                                )?;
                                if seq == i64::MAX {
                                    return Err(Error::Internal);
                                }
                                let ack = Operation {
                                    message_id: new_id(),
                                    conversation_id: op.conversation_id.clone(),
                                    sender_device: self.profile.device_id.clone(),
                                    device_generation: self.profile.device_generation.clone(),
                                    sender_seq: seq as u64,
                                    deliver_before_ms: now + RETENTION_MS - 30_000,
                                    content: Content::Receipt {
                                        original_message_id: op.message_id.clone(),
                                        read: false,
                                    },
                                };
                                let mut staged = session.clone();
                                staged.state = new_state;
                                let planned = plan_device(provider, &staged, &ack)?;
                                new_state = planned.state.clone();
                                insert_envelopes(&tx, &ack, &planned)?;
                                tx.execute("INSERT INTO recipients(message_id,device_id,session_id,own_sync) VALUES(?1,?2,?3,?4)",params![ack.message_id,session.peer_device,session.session_id,session.own_sync])?;
                                insert_message(
                                    &tx,
                                    &ack,
                                    &session.contact_id,
                                    "outgoing",
                                    "queued",
                                    &self.limits,
                                )?;
                                tx.execute("UPDATE sender_streams SET next_seq=next_seq+1 WHERE conversation_id=?1",[&op.conversation_id])?;
                                insert_message(
                                    &tx,
                                    &op,
                                    &session.contact_id,
                                    "incoming",
                                    "applied",
                                    &self.limits,
                                )?;
                                receipt_id = Some(ack.message_id);
                                event(&tx, "message_received", Some(&op.message_id), None)?;
                            }
                            Content::Receipt {
                                original_message_id,
                                read,
                            } => {
                                let target:Option<(bool,bool,bool)>=tx.query_row("SELECT r.own_sync,r.device_applied,r.device_read FROM recipients r JOIN messages m ON m.message_id=r.message_id WHERE r.message_id=?1 AND r.device_id=?2 AND r.session_id=?3 AND m.direction='outgoing' AND m.kind='text' AND m.conversation_id=?4",params![original_message_id,session.peer_device,session.session_id,op.conversation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
                                if let Some((own_sync, applied, was_read)) = target {
                                    tx.execute("UPDATE recipients SET device_applied=1,device_read=max(device_read,?1) WHERE message_id=?2 AND device_id=?3",params![read,original_message_id,session.peer_device])?;
                                    if !applied || (*read && !was_read) {
                                        event(
                                            &tx,
                                            if own_sync {
                                                "own_sync_applied"
                                            } else if *read {
                                                "recipient_read"
                                            } else {
                                                "recipient_delivered"
                                            },
                                            Some(original_message_id),
                                            None,
                                        )?;
                                    }
                                    insert_message(
                                        &tx,
                                        &op,
                                        &session.contact_id,
                                        "incoming",
                                        "applied",
                                        &self.limits,
                                    )?;
                                } else {
                                    rejection = Some("UNKNOWN_RECEIPT_BINDING");
                                }
                            }
                        }
                        if rejection.is_none() {
                            tx.execute(
                                "INSERT INTO logical_dedup VALUES(?1,?2,?3,?4,?5,?6)",
                                params![
                                    session.contact_id,
                                    op.conversation_id,
                                    op.message_id,
                                    fingerprint,
                                    receipt_id,
                                    op.deliver_before_ms + DEDUP_MS
                                ],
                            )?;
                        }
                    }
                }
            }
        }
        save_session(&tx, &session, new_state)?;
        tx.execute("INSERT INTO digest_cache(session_id,session_generation,peer_device,digest,receipt_id,outcome,expires) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![session.session_id,session.session_generation,session.peer_device,crypto_digest,receipt_id,if rejection.is_some(){"rejected"}else{"applied"},transport_receipt.expires_at_ms+DEDUP_MS])?;
        finish_inbox(
            &tx,
            id,
            if rejection.is_some() {
                "rejected"
            } else {
                "applied"
            },
            rejection,
        )?;
        faults.hit(CrashPoint::BeforeApplyCommit)?;
        tx.commit()?;
        faults.hit(CrashPoint::AfterApplyCommit)?;
        Ok(())
    }
    pub fn retry_quarantine(&mut self) -> Result<usize> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE inbox SET state='stored',error=NULL WHERE state='quarantine'",
            [],
        )?;
        event(
            &tx,
            "security_attention_required",
            None,
            Some("EXPLICIT_QUARANTINE_RETRY"),
        )?;
        tx.commit()?;
        Ok(changed)
    }
    pub fn snapshot(&mut self) -> Result<serde_json::Value> {
        let tx = self.conn.transaction()?;
        let rows = {
            let mut stmt = tx.prepare(
                "SELECT message_id,direction,operation,state FROM messages ORDER BY local_id",
            )?;
            stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut messages = Vec::new();
        let mut receipt_operations = Vec::new();
        for (id, direction, bytes, state) in rows {
            let op = decode_operation(&bytes)?;
            let mut recipients = Vec::new();
            if direction == "outgoing" {
                let mut stmt=tx.prepare("SELECT device_id,own_sync,device_applied,device_read FROM recipients WHERE message_id=?1 ORDER BY device_id")?;
                let targets = stmt
                    .query_map([&id], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, bool>(1)?,
                            r.get::<_, bool>(2)?,
                            r.get::<_, bool>(3)?,
                        ))
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                for (device, own, applied, read) in targets {
                    let stored:i64=tx.query_row("SELECT count(*) FROM outbox WHERE operation_id=?1 AND destination=?2 AND receipt IS NOT NULL",params![id,device],|r|r.get(0))?;
                    let mut stmt = tx.prepare("SELECT route_id,delivery_id,state,last_error FROM outbox WHERE operation_id=?1 AND destination=?2 ORDER BY rowid")?;
                    let paths = stmt.query_map(params![id, device], |r| Ok(json!({
                        "route_id":r.get::<_,String>(0)?, "delivery_id":r.get::<_,String>(1)?,
                        "state":r.get::<_,String>(2)?, "last_error":r.get::<_,Option<String>>(3)?
                    })))?.collect::<std::result::Result<Vec<_>, _>>()?;
                    let mut recipient = json!({"device_id":device,"own_sync":own,"relay_stored_copies":stored,"paths":paths});
                    if matches!(op.content, Content::Text(_)) {
                        recipient["device_applied"] = json!(applied);
                        recipient["device_read"] = json!(read);
                    }
                    recipients.push(recipient);
                }
            }
            let text = match op.content {
                Content::Text(text) => text,
                Content::Receipt {
                    original_message_id,
                    read,
                } => {
                    receipt_operations.push(
                        json!({"message_id":id,"conversation_id":op.conversation_id,
                        "original_message_id":original_message_id,"read":read,"direction":direction,
                        "local_state":state,"recipients":recipients}),
                    );
                    continue;
                }
            };
            let any_peer_applied = recipients
                .iter()
                .any(|r| r["own_sync"] == false && r["device_applied"] == true);
            messages.push(json!({"message_id":id,"conversation_id":op.conversation_id,"direction":direction,"text":text,"local_state":state,"any_peer_applied":any_peer_applied,"recipients":recipients}));
        }
        let count = |table: &str, filter: &str| -> Result<i64> {
            Ok(tx.query_row(
                &format!("SELECT count(*) FROM {table} WHERE {filter}"),
                [],
                |r| r.get(0),
            )?)
        };
        let snapshot_seq: i64 =
            tx.query_row("SELECT coalesce(max(seq),0) FROM events", [], |r| r.get(0))?;
        let journal_base: String =
            tx.query_row("SELECT value FROM meta WHERE key='journal_base'", [], |r| {
                r.get(0)
            })?;
        let journal_base = journal_base.parse::<u64>().map_err(|_| Error::Internal)?;
        let (history_rows, history_bytes): (i64, i64) = tx.query_row(
            "SELECT count(*),coalesce(sum(length(operation)),0) FROM messages",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let source_health = {
            let mut stmt =
                tx.prepare("SELECT value FROM meta WHERE key LIKE 'source_health/%' ORDER BY key")?;
            let values = stmt
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            values
                .into_iter()
                .map(|value| serde_json::from_str::<SourceReport>(&value))
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        let result = json!({"profile":self.profile,"mode":TEST_SUITE,"snapshot_seq":snapshot_seq,"journal_base_seq":journal_base,"messages":messages,
            "receipt_operations":receipt_operations,"source_health":source_health,"history_rows":history_rows,"history_bytes":history_bytes,"limits":self.limits,
            "inbox_live":count("inbox","envelope IS NOT NULL")?,"inbox_applied":count("inbox","state='applied'")?,"inbox_rejected":count("inbox","state='rejected'")?,"inbox_quarantine":count("inbox","state='quarantine'")?,
            "consume_pending":count("consume_jobs","state!='done'")?,"outbox_pending":count("outbox","state IN ('pending','backoff','in_flight')")?,"outbox_stopped":count("outbox","state='stopped'")?});
        tx.commit()?;
        Ok(result)
    }
    pub fn events(&self, after: u64) -> Result<serde_json::Value> {
        let tx = self.conn.unchecked_transaction()?;
        let base: String =
            tx.query_row("SELECT value FROM meta WHERE key='journal_base'", [], |r| {
                r.get(0)
            })?;
        let base = base.parse::<u64>().map_err(|_| Error::Internal)?;
        if after < base.saturating_sub(1) {
            return Err(Error::JournalRangeLost);
        }
        if after > i64::MAX as u64 {
            return Err(Error::InvalidArgument("event cursor"));
        }
        let rows = {
            let mut stmt = tx.prepare(
                "SELECT seq,kind,message_id,reason FROM events WHERE seq>?1 ORDER BY seq",
            )?;
            stmt.query_map([after as i64],|r|Ok(json!({"local_event_seq":r.get::<_,i64>(0)?,"kind":r.get::<_,String>(1)?,"message_id":r.get::<_,Option<String>>(2)?,"reason":r.get::<_,Option<String>>(3)?})))?.collect::<std::result::Result<Vec<_>,_>>()?
        };
        tx.commit()?;
        Ok(json!({"journal_base_seq":base,"events":rows}))
    }
    pub fn maintenance(&mut self, now: i64) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM digest_cache WHERE expires<?1", [now])?;
        tx.execute("DELETE FROM logical_dedup WHERE expires<?1", [now])?;
        tx.execute("DELETE FROM requests WHERE expires<?1", [now])?;
        tx.execute("DELETE FROM consume_jobs WHERE state='done' AND inbox_id IN (SELECT inbox_id FROM inbox WHERE envelope IS NULL AND expires+?1<?2)",params![DEDUP_MS,now])?;
        tx.execute("DELETE FROM inbox WHERE envelope IS NULL AND expires+?1<?2 AND inbox_id NOT IN (SELECT inbox_id FROM consume_jobs)",params![DEDUP_MS,now])?;
        tx.execute(
            "DELETE FROM outbox WHERE expires+?1<?2 AND state IN ('stored','stopped')",
            params![DEDUP_MS, now],
        )?;
        let max: i64 = tx.query_row("SELECT coalesce(max(seq),0) FROM events", [], |r| r.get(0))?;
        if max > 1000 {
            tx.execute("DELETE FROM events WHERE seq<=?1", [max - 1000])?;
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key='journal_base'",
                [(max - 999).to_string()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

fn check_session_revision(conn: &Connection, session: &Session) -> Result<()> {
    let current: i64 = conn.query_row(
        "SELECT revision FROM sessions WHERE session_id=?1",
        [&session.session_id],
        |r| r.get(0),
    )?;
    if current != session.revision {
        return Err(Error::CasConflict);
    }
    Ok(())
}
fn retry_delay_ms(attempt: i64, error: &Error) -> i64 {
    let cap = (1000_i64 << (attempt - 1).clamp(0, 5)).min(30_000);
    let jitter = rand::thread_rng().gen_range(0..=cap);
    let minimum = match error {
        Error::RetryAfter { retry_after_ms, .. } => (*retry_after_ms).min(i64::MAX as u64) as i64,
        _ => 0,
    };
    jitter.max(minimum)
}

fn inbox_pending(conn: &Connection, id: i64) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT state IN ('stored','pending_key','pending_suite') FROM inbox WHERE inbox_id=?1",
        [id],
        |r| r.get(0),
    )?)
}
fn finish_inbox(conn: &Connection, id: i64, state: &str, error: Option<&str>) -> Result<()> {
    conn.execute(
        "UPDATE inbox SET state=?1,error=?2,envelope=NULL WHERE inbox_id=?3",
        params![state, error, id],
    )?;
    Ok(())
}
fn reissue_receipt(conn: &Connection, receipt: &str, now: i64) -> Result<()> {
    // Reservation, cooldown and a finite per-job resend budget share the caller transaction.
    conn.execute("UPDATE outbox SET state='pending',next_attempt=?1,last_reissue=?1 WHERE operation_id=?2 AND state='stored' AND expires>?1 AND last_reissue<=?1-1000 AND attempts<8",params![now,receipt])?;
    Ok(())
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    #[test]
    fn jitter_is_bounded_by_exponential_cap_and_server_minimum() {
        for (attempt, cap) in [
            (1, 1000),
            (2, 2000),
            (3, 4000),
            (5, 16_000),
            (6, 30_000),
            (16, 30_000),
        ] {
            for _ in 0..32 {
                assert!((0..=cap).contains(&retry_delay_ms(attempt, &Error::Transport)));
            }
            assert_eq!(
                retry_delay_ms(
                    attempt,
                    &Error::RetryAfter {
                        reason: RetryReason::Quota,
                        retry_after_ms: 45_000
                    }
                ),
                45_000
            );
        }
        assert!(matches!(
            http_retry_error(429, br#"{"retry_after_ms":-1}"#),
            Error::Binding
        ));
    }
}
