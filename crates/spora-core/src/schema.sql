CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE sessions (
    session_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, peer_device TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>=0), data TEXT NOT NULL,
    UNIQUE(conversation_id,peer_device)
);
CREATE TABLE sources (source_id TEXT PRIMARY KEY, data TEXT NOT NULL, cursor INTEGER NOT NULL DEFAULT 0);
CREATE TABLE sender_streams (conversation_id TEXT PRIMARY KEY, next_seq INTEGER NOT NULL DEFAULT 1);
CREATE TABLE requests (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, message_id TEXT NOT NULL, expires INTEGER NOT NULL);
CREATE TABLE messages (
    local_id INTEGER PRIMARY KEY, message_id TEXT NOT NULL, contact_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL, direction TEXT NOT NULL, kind TEXT NOT NULL,
    operation BLOB NOT NULL, state TEXT NOT NULL, expires INTEGER NOT NULL,
    UNIQUE(direction,contact_id,conversation_id,message_id)
);
CREATE TABLE recipients (
    message_id TEXT NOT NULL, device_id TEXT NOT NULL, session_id TEXT NOT NULL,
    own_sync INTEGER NOT NULL, device_applied INTEGER NOT NULL DEFAULT 0,
    device_read INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(message_id,device_id)
);
CREATE TABLE outbox (
    job_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL, destination TEXT NOT NULL,
    route_id TEXT NOT NULL, route_version INTEGER NOT NULL, route TEXT NOT NULL,
    delivery_id TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
    expires INTEGER NOT NULL, worker_id TEXT, lease_until INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0, next_attempt INTEGER NOT NULL DEFAULT 0,
    last_error TEXT, receipt TEXT, last_reissue INTEGER NOT NULL DEFAULT 0,
    UNIQUE(route_id,route_version,delivery_id)
);
CREATE UNIQUE INDEX active_job ON outbox(operation_id,destination,route_id,route_version)
    WHERE state IN ('pending','in_flight','backoff');
CREATE INDEX ready_outbox ON outbox(state,next_attempt,lease_until);
CREATE TABLE inbox (
    inbox_id INTEGER PRIMARY KEY, source_id TEXT NOT NULL REFERENCES sources(source_id),
    delivery_id TEXT NOT NULL, envelope BLOB, receipt TEXT NOT NULL, envelope_digest TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'stored', error TEXT, expires INTEGER NOT NULL,
    UNIQUE(source_id,delivery_id)
);
CREATE TABLE consume_jobs (
    inbox_id INTEGER PRIMARY KEY REFERENCES inbox(inbox_id), source TEXT NOT NULL,
    delivery_id TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', worker_id TEXT,
    lease_until INTEGER NOT NULL DEFAULT 0, next_attempt INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT
);
CREATE TABLE logical_dedup (
    contact_id TEXT NOT NULL, conversation_id TEXT NOT NULL, message_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL, receipt_id TEXT, expires INTEGER NOT NULL,
    PRIMARY KEY(contact_id,conversation_id,message_id)
);
CREATE TABLE digest_cache (
    session_id TEXT NOT NULL, session_generation TEXT NOT NULL, peer_device TEXT NOT NULL,
    digest TEXT NOT NULL, receipt_id TEXT, outcome TEXT NOT NULL CHECK(outcome IN ('applied','rejected')), expires INTEGER NOT NULL,
    PRIMARY KEY(session_id,session_generation,peer_device,digest)
);
CREATE TABLE events (seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, message_id TEXT, reason TEXT);
PRAGMA user_version = 1;
