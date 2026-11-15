//! Durable loopback-only test relay, not a production RELAY-01 implementation.
use crate::{store::configure, *};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Clone, Serialize, Deserialize)]
pub struct RelayConfig {
    pub service_id: String,
    pub provisioning_token: String,
    pub mode: String,
}
pub struct Relay {
    conn: Connection,
    service_id: String,
}

impl Relay {
    pub fn create(path: &Path) -> Result<RelayConfig> {
        if path.exists() {
            return Err(Error::Conflict);
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        configure(&conn)?;
        let config = RelayConfig {
            service_id: new_id(),
            provisioning_token: secret(),
            mode: TEST_SUITE.into(),
        };
        let tx = conn.transaction()?;
        tx.execute_batch("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE queues(queue_id TEXT PRIMARY KEY,generation TEXT NOT NULL,read_hash TEXT NOT NULL,write_hash TEXT NOT NULL,admin_hash TEXT NOT NULL,high_seq INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE records(queue_id TEXT NOT NULL,generation TEXT NOT NULL,delivery_id TEXT NOT NULL,seq INTEGER NOT NULL,envelope BLOB,receipt TEXT NOT NULL,expires INTEGER NOT NULL,consumed INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(queue_id,generation,delivery_id));
            CREATE INDEX page_records ON records(queue_id,generation,seq); PRAGMA user_version=1;")?;
        tx.execute(
            "INSERT INTO meta VALUES('service_id',?1)",
            [&config.service_id],
        )?;
        tx.execute(
            "INSERT INTO meta VALUES('provision_hash',?1)",
            [digest(&from_b64(&config.provisioning_token)?)],
        )?;
        tx.execute("INSERT INTO meta VALUES('mode',?1)", [TEST_SUITE])?;
        tx.commit()?;
        Ok(config)
    }
    pub fn open(path: &Path) -> Result<Self> {
        if !path.is_file() {
            return Err(Error::NotFound);
        }
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        configure(&conn)?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version != 1 {
            return Err(Error::ProfileLocked("relay schema"));
        }
        let mode: String =
            conn.query_row("SELECT value FROM meta WHERE key='mode'", [], |r| r.get(0))?;
        if mode != TEST_SUITE {
            return Err(Error::TestProfileRequired);
        }
        let service_id =
            conn.query_row("SELECT value FROM meta WHERE key='service_id'", [], |r| {
                r.get(0)
            })?;
        Ok(Self { conn, service_id })
    }
    pub fn service_id(&self) -> &str {
        &self.service_id
    }
    pub fn provision(&mut self, token: &str, queue: &QueueCreate) -> Result<()> {
        let expected: String = self.conn.query_row(
            "SELECT value FROM meta WHERE key='provision_hash'",
            [],
            |r| r.get(0),
        )?;
        if digest(&from_b64(token).map_err(|_| Error::Unauthorized)?) != expected {
            return Err(Error::Unauthorized);
        }
        if !valid_id(&queue.queue_id)
            || !valid_id(&queue.generation)
            || queue.read_token_hash.len() != 64
            || queue.write_token_hash.len() != 64
            || queue.admin_token_hash.len() != 64
            || queue.read_token_hash == queue.write_token_hash
            || queue.read_token_hash == queue.admin_token_hash
            || queue.write_token_hash == queue.admin_token_hash
        {
            return Err(Error::InvalidArgument("queue credentials"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<(String, String, String, String)> = tx
            .query_row(
                "SELECT generation,read_hash,write_hash,admin_hash FROM queues WHERE queue_id=?1",
                [&queue.queue_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        if let Some(existing) = existing {
            if existing
                != (
                    queue.generation.clone(),
                    queue.read_token_hash.clone(),
                    queue.write_token_hash.clone(),
                    queue.admin_token_hash.clone(),
                )
            {
                return Err(Error::Conflict);
            }
        } else {
            tx.execute("INSERT INTO queues(queue_id,generation,read_hash,write_hash,admin_hash) VALUES(?1,?2,?3,?4,?5)",params![queue.queue_id,queue.generation,queue.read_token_hash,queue.write_token_hash,queue.admin_token_hash])?;
        }
        tx.commit()?;
        Ok(())
    }
    fn authorize(
        conn: &Connection,
        queue: &str,
        generation: &str,
        token: &str,
        write: bool,
    ) -> Result<()> {
        let row: Option<(String, String, String)> = conn
            .query_row(
                "SELECT generation,read_hash,write_hash FROM queues WHERE queue_id=?1",
                [queue],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let (stored_generation, read_hash, write_hash) = row.ok_or(Error::Unauthorized)?;
        let hash = digest(&from_b64(token).map_err(|_| Error::Unauthorized)?);
        if hash != if write { write_hash } else { read_hash } {
            return Err(Error::Unauthorized);
        }
        if stored_generation != generation {
            return Err(Error::Generation);
        }
        Ok(())
    }
    pub fn put(
        &mut self,
        queue: &str,
        delivery: &str,
        token: &str,
        put: &MessagePut,
        now: i64,
    ) -> Result<StorageReceipt> {
        if !valid_id(delivery) {
            return Err(Error::InvalidArgument("delivery ID"));
        }
        let bytes = from_b64(&put.envelope_b64url)?;
        if bytes.is_empty() || bytes.len() > MAX_ENVELOPE || digest(&bytes) != put.envelope_sha256 {
            return Err(Error::InvalidArgument("envelope/digest"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::authorize(&tx, queue, &put.generation, token, true)?;
        if put.expires_at_ms <= now {
            return Err(Error::Expired);
        }
        if put.expires_at_ms > now + RETENTION_MS {
            return Err(Error::RetentionLimit);
        }
        if let Some(raw)=tx.query_row("SELECT receipt FROM records WHERE queue_id=?1 AND generation=?2 AND delivery_id=?3",params![queue,put.generation,delivery],|r|r.get::<_,String>(0)).optional()? {
            let receipt:StorageReceipt=serde_json::from_str(&raw)?;
            if receipt.envelope_sha256!=put.envelope_sha256 || receipt.expires_at_ms!=put.expires_at_ms {return Err(Error::Conflict);}
            tx.commit()?;return Ok(receipt);
        }
        tx.execute("UPDATE records SET envelope=NULL WHERE expires<=?1", [now])?;
        let (rows,size):(i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(envelope)),0) FROM records WHERE queue_id=?1 AND envelope IS NOT NULL",[queue],|r|Ok((r.get(0)?,r.get(1)?)))?;
        if rows >= 10_000 || size + bytes.len() as i64 > 16_777_216 {
            return Err(Error::Quota);
        }
        let high: i64 = tx.query_row(
            "SELECT high_seq FROM queues WHERE queue_id=?1",
            [queue],
            |r| r.get(0),
        )?;
        let seq = high.checked_add(1).ok_or(Error::Internal)?;
        let receipt = StorageReceipt {
            service_id: self.service_id.clone(),
            queue_id: queue.into(),
            generation: put.generation.clone(),
            delivery_id: delivery.into(),
            seq: seq.to_string(),
            envelope_sha256: put.envelope_sha256.clone(),
            accepted_at_ms: now,
            expires_at_ms: put.expires_at_ms,
        };
        tx.execute("INSERT INTO records(queue_id,generation,delivery_id,seq,envelope,receipt,expires) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![queue,put.generation,delivery,seq,bytes,serde_json::to_string(&receipt)?,put.expires_at_ms])?;
        tx.execute(
            "UPDATE queues SET high_seq=?1 WHERE queue_id=?2",
            params![seq, queue],
        )?;
        tx.commit()?;
        Ok(receipt)
    }
    pub fn fetch(
        &mut self,
        queue: &str,
        generation: &str,
        token: &str,
        after: u64,
        limit: usize,
        now: i64,
    ) -> Result<MessagePage> {
        if !(1..=100).contains(&limit) || after > i64::MAX as u64 {
            return Err(Error::InvalidArgument("page limit/cursor"));
        }
        let tx = self.conn.transaction()?;
        Self::authorize(&tx, queue, generation, token, false)?;
        let high: i64 = tx.query_row(
            "SELECT high_seq FROM queues WHERE queue_id=?1",
            [queue],
            |r| r.get(0),
        )?;
        if after > high as u64 {
            return Err(Error::Generation);
        }
        let rows = {
            let mut stmt=tx.prepare("SELECT receipt,envelope FROM records WHERE queue_id=?1 AND generation=?2 AND seq>?3 AND seq<=?4 AND envelope IS NOT NULL AND expires>?5 ORDER BY seq LIMIT ?6")?;
            stmt.query_map(
                params![
                    queue,
                    generation,
                    after as i64,
                    high,
                    now,
                    (limit + 1) as i64
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?)),
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?
        };
        let more = rows.len() > limit;
        let items: Vec<PageEntry> = rows
            .into_iter()
            .take(limit)
            .map(|(r, b)| {
                Ok(PageEntry {
                    receipt: serde_json::from_str(&r)?,
                    envelope_b64url: to_b64(&b),
                })
            })
            .collect::<Result<_>>()?;
        let next = if more {
            items.last().ok_or(Error::Internal)?.receipt.seq.clone()
        } else {
            high.to_string()
        };
        tx.commit()?;
        Ok(MessagePage {
            queue_id: queue.into(),
            generation: generation.into(),
            next_after: next,
            has_more: more,
            items,
        })
    }
    pub fn consume(
        &mut self,
        queue: &str,
        generation: &str,
        delivery: &str,
        token: &str,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::authorize(&tx, queue, generation, token, false)?;
        tx.execute("UPDATE records SET envelope=NULL,consumed=1 WHERE queue_id=?1 AND generation=?2 AND delivery_id=?3",params![queue,generation,delivery])?;
        tx.commit()?;
        Ok(())
    }
    pub fn stats(&self) -> Result<serde_json::Value> {
        let (records,live,consumed):(i64,i64,i64)=self.conn.query_row("SELECT count(*),coalesce(sum(envelope IS NOT NULL),0),coalesce(sum(consumed),0) FROM records",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        Ok(
            serde_json::json!({"mode":TEST_SUITE,"service_id":self.service_id,"records":records,"live_payloads":live,"consumed_tombstones":consumed}),
        )
    }
    pub fn payload_exists(&self, queue: &str, delivery: &str) -> Result<bool> {
        Ok(self
            .conn
            .query_row(
                "SELECT envelope IS NOT NULL FROM records WHERE queue_id=?1 AND delivery_id=?2",
                params![queue, delivery],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(false))
    }
}

#[derive(Clone)]
pub struct LocalRelay {
    pub path: PathBuf,
}
impl Transport for LocalRelay {
    fn put(&self, r: &Route, d: &str, p: &MessagePut, n: i64) -> Result<StorageReceipt> {
        let mut relay = Relay::open(&self.path)?;
        if relay.service_id() != r.service_id {
            return Err(Error::Binding);
        }
        relay.put(&r.queue_id, d, &r.write_token, p, n)
    }
    fn fetch(&self, s: &Source, a: u64, l: usize, n: i64) -> Result<MessagePage> {
        let mut relay = Relay::open(&self.path)?;
        if relay.service_id() != s.service_id {
            return Err(Error::Binding);
        }
        relay.fetch(&s.queue_id, &s.generation, &s.read_token, a, l, n)
    }
    fn consume(&self, s: &Source, d: &str, _: i64) -> Result<()> {
        let mut relay = Relay::open(&self.path)?;
        if relay.service_id() != s.service_id {
            return Err(Error::Binding);
        }
        relay.consume(&s.queue_id, &s.generation, d, &s.read_token)
    }
}
