use crate::{Error, Limits, Result, Session, Source, TEST_SUITE, digest, new_id, secret, valid_id};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Profile {
    pub profile_id: String,
    pub label: String,
    pub owner_id: String,
    pub device_id: String,
    pub device_generation: String,
    pub mode: String,
}
#[derive(Serialize, Deserialize)]
struct TestKey {
    key_id: String,
    key: String,
    mode: String,
}

pub struct Client {
    pub(crate) conn: Connection,
    pub(crate) profile: Profile,
    pub(crate) limits: Limits,
    pub(crate) directory: PathBuf,
}

pub(crate) fn configure(conn: &Connection) -> Result<()> {
    conn.busy_timeout(Duration::from_millis(5000))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "wal_autocheckpoint", 1000)?;
    // A hard 64 MiB main-store bound also covers history/cache/index growth.
    // WAL and filesystem free-space reserves remain separately documented limitations.
    let page_size: i64 = conn.pragma_query_value(None, "page_size", |r| r.get(0))?;
    conn.pragma_update(None, "max_page_count", 64 * 1024 * 1024 / page_size)?;
    let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    let sync: i64 = conn.pragma_query_value(None, "synchronous", |r| r.get(0))?;
    if mode != "wal" || sync != 2 {
        return Err(Error::ProfileLocked("durability settings"));
    }
    Ok(())
}

impl Client {
    pub fn create(
        directory: &Path,
        label: &str,
        owner_id: Option<&str>,
        test_only: bool,
    ) -> Result<Self> {
        if !test_only {
            return Err(Error::TestProfileRequired);
        }
        if directory.exists() {
            return Err(Error::Conflict);
        }
        if label.is_empty() || label.len() > 80 {
            return Err(Error::InvalidArgument("profile label"));
        }
        if owner_id.is_some_and(|id| !valid_id(id)) {
            return Err(Error::InvalidArgument("owner ID"));
        }
        fs::create_dir_all(directory)?;
        let key = TestKey {
            key_id: new_id(),
            key: secret(),
            mode: TEST_SUITE.into(),
        };
        let mut keyfile = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join("test-keystore.json"))?;
        keyfile.write_all(&serde_json::to_vec(&key)?)?;
        keyfile.sync_all()?;
        let profile = Profile {
            profile_id: new_id(),
            label: label.into(),
            owner_id: owner_id.map(str::to_string).unwrap_or_else(new_id),
            device_id: new_id(),
            device_generation: new_id(),
            mode: TEST_SUITE.into(),
        };
        let mut conn = Connection::open(directory.join("profile.db"))?;
        configure(&conn)?;
        let tx = conn.transaction()?;
        tx.execute_batch(include_str!("schema.sql"))?;
        for (key, value) in [
            ("profile", serde_json::to_string(&profile)?),
            ("schema_version", "1".into()),
            ("key_id", key.key_id.clone()),
            ("key_hash", digest(key.key.as_bytes())),
            ("limits", serde_json::to_string(&Limits::default())?),
            ("lifecycle", "active".into()),
            ("provider", TEST_SUITE.into()),
            ("journal_base", "1".into()),
        ] {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES(?1,?2)",
                params![key, value],
            )?;
        }
        tx.commit()?;
        #[cfg(unix)]
        std::fs::File::open(directory)?.sync_all()?;
        drop(conn);
        Self::open(directory)
    }
    pub fn open(directory: &Path) -> Result<Self> {
        let path = directory.join("profile.db");
        if !path.is_file() {
            return Err(Error::ProfileLocked(
                "missing store; create is a separate command",
            ));
        }
        let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        configure(&conn)?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version != 1 {
            return Err(Error::ProfileLocked("unsupported schema version"));
        }
        let meta = |key: &str| -> Result<String> {
            Ok(conn.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))?)
        };
        if meta("schema_version")? != "1"
            || meta("provider")? != TEST_SUITE
            || meta("lifecycle")? != "active"
        {
            return Err(Error::ProfileLocked("profile mode/lifecycle"));
        }
        let key_bytes = fs::read(directory.join("test-keystore.json"))
            .map_err(|_| Error::ProfileLocked("missing test keystore; refusing replacement"))?;
        let key: TestKey = serde_json::from_slice(&key_bytes)
            .map_err(|_| Error::ProfileLocked("invalid test keystore"))?;
        if key.mode != TEST_SUITE
            || key.key_id != meta("key_id")?
            || digest(key.key.as_bytes()) != meta("key_hash")?
        {
            return Err(Error::ProfileLocked("test key mismatch"));
        }
        let profile: Profile = serde_json::from_str(&meta("profile")?)?;
        if profile.mode != TEST_SUITE {
            return Err(Error::TestProfileRequired);
        }
        let limits = serde_json::from_str(&meta("limits")?)?;
        Ok(Self {
            conn,
            profile,
            limits,
            directory: directory.to_path_buf(),
        })
    }
    pub fn profile(&self) -> &Profile {
        &self.profile
    }
    pub fn directory(&self) -> &Path {
        &self.directory
    }
    pub fn set_limits(&mut self, limits: Limits) -> Result<()> {
        if limits.inbox_rows == 0
            || limits.inbox_bytes == 0
            || limits.outbox_rows == 0
            || limits.history_rows == 0
            || limits.history_bytes == 0
        {
            return Err(Error::InvalidArgument("positive limits required"));
        }
        self.conn.execute(
            "UPDATE meta SET value=?1 WHERE key='limits'",
            [serde_json::to_string(&limits)?],
        )?;
        self.limits = limits;
        Ok(())
    }
    pub fn install_session(&mut self, session: &Session) -> Result<()> {
        if session.provider_id != TEST_SUITE || session.local_device != self.profile.device_id {
            return Err(Error::TestProfileRequired);
        }
        if !valid_id(&session.session_id)
            || !valid_id(&session.conversation_id)
            || !valid_id(&session.peer_device)
            || session.revision != 0
            || session.routes.is_empty()
        {
            return Err(Error::InvalidArgument("session provisioning"));
        }
        for route in &session.routes {
            if route.destination_device != session.peer_device
                || route.device_generation != session.peer_generation
            {
                return Err(Error::Binding);
            }
        }
        let encoded = serde_json::to_string(session)?;
        if let Some(existing) = self
            .conn
            .query_row(
                "SELECT data FROM sessions WHERE session_id=?1",
                [&session.session_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            if existing == encoded {
                return Ok(());
            }
            return Err(Error::Conflict);
        }
        let tx = self.conn.transaction()?;
        tx.execute("INSERT INTO sessions(session_id,conversation_id,peer_device,revision,data) VALUES(?1,?2,?3,0,?4)",params![session.session_id,session.conversation_id,session.peer_device,encoded])?;
        tx.execute(
            "INSERT OR IGNORE INTO sender_streams(conversation_id) VALUES(?1)",
            [&session.conversation_id],
        )?;
        tx.commit()?;
        Ok(())
    }
    pub fn add_source(&mut self, source: &Source) -> Result<String> {
        let id = source_id(source);
        let encoded = serde_json::to_string(source)?;
        if let Some(existing) = self
            .conn
            .query_row("SELECT data FROM sources WHERE source_id=?1", [&id], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        {
            if existing != encoded {
                return Err(Error::Conflict);
            }
            return Ok(id);
        }
        self.conn.execute(
            "INSERT INTO sources(source_id,data) VALUES(?1,?2)",
            params![id, encoded],
        )?;
        Ok(id)
    }
    pub fn sources(&self) -> Result<Vec<(String, Source, u64)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT source_id,data,cursor FROM sources ORDER BY source_id")?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(id, s, c)| Ok((id, serde_json::from_str(&s)?, c as u64)))
            .collect()
    }
    pub fn session(&self, id: &str) -> Result<Session> {
        load_session(&self.conn, id)
    }
    pub fn sessions(&self, conversation: &str) -> Result<Vec<Session>> {
        let mut stmt = self.conn.prepare(
            "SELECT data,revision FROM sessions WHERE conversation_id=?1 ORDER BY peer_device",
        )?;
        let rows = stmt
            .query_map([conversation], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(s, rev)| {
                let mut session: Session = serde_json::from_str(&s)?;
                session.revision = rev;
                Ok(session)
            })
            .collect()
    }
    /// Only explicit operator action; no backup is imported or activated by this command.
    pub fn lock_restore(&mut self) -> Result<()> {
        self.conn.execute(
            "UPDATE meta SET value='restore-blocked' WHERE key='lifecycle'",
            [],
        )?;
        Ok(())
    }
}
pub(crate) fn source_id(source: &Source) -> String {
    digest(
        format!(
            "{}/{}/{}",
            source.service_id, source.queue_id, source.generation
        )
        .as_bytes(),
    )
}
pub(crate) fn load_session(conn: &Connection, id: &str) -> Result<Session> {
    let (data, rev): (String, i64) = conn
        .query_row(
            "SELECT data,revision FROM sessions WHERE session_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Error::NeedKey)?;
    let mut s: Session = serde_json::from_str(&data)?;
    s.revision = rev;
    Ok(s)
}
pub(crate) fn save_session(conn: &Connection, old: &Session, state: Vec<u8>) -> Result<()> {
    let mut updated = old.clone();
    updated.state = state;
    updated.revision += 1;
    let changed = conn.execute(
        "UPDATE sessions SET data=?1,revision=revision+1 WHERE session_id=?2 AND revision=?3",
        params![
            serde_json::to_string(&updated)?,
            old.session_id,
            old.revision
        ],
    )?;
    if changed != 1 {
        return Err(Error::CasConflict);
    }
    Ok(())
}
pub(crate) fn event(
    conn: &Connection,
    kind: &str,
    message: Option<&str>,
    reason: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO events(kind,message_id,reason) VALUES(?1,?2,?3)",
        params![kind, message, reason],
    )?;
    Ok(())
}
