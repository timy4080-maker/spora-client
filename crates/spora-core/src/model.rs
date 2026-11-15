use crate::{Error, Result};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

pub const TEST_SUITE: &str = "SPORA_SYNTHETIC_ONLY_V1";
pub const RETENTION_MS: i64 = 604_800_000;
pub const DEDUP_MS: i64 = 86_400_000;
pub const LEASE_MS: i64 = 30_000;
pub const MAX_ENVELOPE: usize = 65_536;
pub const MAX_DELIVERY_ATTEMPTS: i64 = 16;

pub fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
pub fn valid_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
pub fn secret() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}
pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_millis() as i64
}
pub fn to_b64(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}
pub fn from_b64(text: &str) -> Result<Vec<u8>> {
    let bytes = URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|_| Error::InvalidArgument("base64url"))?;
    if to_b64(&bytes) != text {
        return Err(Error::InvalidArgument("noncanonical base64url"));
    }
    Ok(bytes)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Content {
    Text(String),
    Receipt {
        original_message_id: String,
        read: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Operation {
    pub message_id: String,
    pub conversation_id: String,
    pub sender_device: String,
    pub device_generation: String,
    pub sender_seq: u64,
    pub deliver_before_ms: i64,
    pub content: Content,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Route {
    pub route_id: String,
    pub version: u64,
    pub destination_device: String,
    pub device_generation: String,
    pub service_id: String,
    pub endpoint: String,
    pub queue_id: String,
    pub generation: String,
    pub write_token: String,
    pub operator_id: String,
    pub failure_domain: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Source {
    pub service_id: String,
    pub endpoint: String,
    pub queue_id: String,
    pub generation: String,
    pub read_token: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Session {
    pub session_id: String,
    pub session_generation: String,
    pub local_device: String,
    pub peer_device: String,
    pub peer_generation: String,
    pub contact_id: String,
    pub conversation_id: String,
    pub own_sync: bool,
    pub revision: i64,
    pub provider_id: String,
    pub state: Vec<u8>,
    pub routes: Vec<Route>,
}

pub struct PreparedCrypto {
    pub bytes: Vec<u8>,
    pub state: Vec<u8>,
}

/// Staged provider: methods must not mutate the supplied snapshot or perform IO.
pub trait CryptoProvider: Send + Sync {
    fn id(&self) -> &'static str;
    fn prepare_encrypt(&self, session: &Session, operation: &[u8]) -> Result<PreparedCrypto>;
    fn wrap(&self, session: &Session, route: &Route, ciphertext: &[u8]) -> Result<Vec<u8>>;
    fn session_hint(&self, envelope: &[u8]) -> Result<String>;
    fn unwrap(&self, session: &Session, source: &Source, envelope: &[u8]) -> Result<Vec<u8>>;
    fn prepare_decrypt(&self, session: &Session, ciphertext: &[u8]) -> Result<PreparedCrypto>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePut {
    pub generation: String,
    pub envelope_b64url: String,
    pub envelope_sha256: String,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StorageReceipt {
    pub service_id: String,
    pub queue_id: String,
    pub generation: String,
    pub delivery_id: String,
    pub seq: String,
    pub envelope_sha256: String,
    pub accepted_at_ms: i64,
    pub expires_at_ms: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageEntry {
    pub receipt: StorageReceipt,
    pub envelope_b64url: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessagePage {
    pub queue_id: String,
    pub generation: String,
    pub next_after: String,
    pub has_more: bool,
    pub items: Vec<PageEntry>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueCreate {
    pub queue_id: String,
    pub generation: String,
    pub read_token_hash: String,
    pub write_token_hash: String,
    pub admin_token_hash: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationRequest {
    pub generation: String,
}

pub trait Transport {
    fn put(
        &self,
        route: &Route,
        delivery_id: &str,
        message: &MessagePut,
        now: i64,
    ) -> Result<StorageReceipt>;
    fn fetch(&self, source: &Source, after: u64, limit: usize, now: i64) -> Result<MessagePage>;
    fn consume(&self, source: &Source, delivery_id: &str, now: i64) -> Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashPoint {
    BeforeSendCommit,
    AfterSendCommit,
    BeforeInboxCommit,
    AfterInboxCommit,
    AfterPutAck,
    AfterConsumeAck,
    BeforeApplyCommit,
    AfterApplyCommit,
}
impl CrashPoint {
    pub fn name(self) -> &'static str {
        match self {
            Self::BeforeSendCommit => "before-send-commit",
            Self::AfterSendCommit => "after-send-commit",
            Self::BeforeInboxCommit => "before-inbox-commit",
            Self::AfterInboxCommit => "after-inbox-commit",
            Self::AfterPutAck => "after-put-ack",
            Self::AfterConsumeAck => "after-consume-ack",
            Self::BeforeApplyCommit => "before-apply-commit",
            Self::AfterApplyCommit => "after-apply-commit",
        }
    }
}
pub trait Faults {
    fn hit(&self, point: CrashPoint) -> Result<()>;
}
pub struct NoFaults;
impl Faults for NoFaults {
    fn hit(&self, _: CrashPoint) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub inbox_rows: usize,
    pub inbox_bytes: usize,
    pub outbox_rows: usize,
    pub history_rows: usize,
    pub history_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            inbox_rows: 1024,
            inbox_bytes: 8 * 1024 * 1024,
            outbox_rows: 4096,
            history_rows: 4096,
            history_bytes: 16 * 1024 * 1024,
        }
    }
}
