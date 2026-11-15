use thiserror::Error;

#[derive(Clone, Copy, Debug, Error)]
pub enum RetryReason {
    #[error("QUOTA_EXCEEDED")]
    Quota,
    #[error("RATE_LIMITED")]
    RateLimited,
    #[error("TEMPORARILY_UNAVAILABLE")]
    Unavailable,
}
impl RetryReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::Quota => "QUOTA_EXCEEDED",
            Self::RateLimited => "RATE_LIMITED",
            Self::Unavailable => "TEMPORARILY_UNAVAILABLE",
        }
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("INVALID_ARGUMENT: {0}")]
    InvalidArgument(&'static str),
    #[error("TEST_PROFILE_REQUIRED: synthetic data only")]
    TestProfileRequired,
    #[error("PROFILE_LOCKED: {0}")]
    ProfileLocked(&'static str),
    #[error("IDEMPOTENCY_CONFLICT")]
    Conflict,
    #[error("CAS_CONFLICT")]
    CasConflict,
    #[error("NEED_KEY_MATERIAL")]
    NeedKey,
    #[error("UNSUPPORTED_SUITE")]
    UnsupportedSuite,
    #[error("INVALID_CIPHERTEXT")]
    InvalidCiphertext,
    #[error("QUOTA_EXCEEDED")]
    Quota,
    #[error("QUOTA_EXCEEDED: history budget; operator action required")]
    HistoryQuota,
    #[error("EXPIRED")]
    Expired,
    #[error("RETENTION_LIMIT")]
    RetentionLimit,
    #[error("BINDING_MISMATCH")]
    Binding,
    #[error("NOT_FOUND")]
    NotFound,
    #[error("UNAUTHENTICATED")]
    Unauthorized,
    #[error("GENERATION_MISMATCH")]
    Generation,
    #[error("QUEUE_SUSPENDED")]
    QueueSuspended,
    #[error("JOURNAL_RANGE_LOST")]
    JournalRangeLost,
    #[error("TEMPORARILY_UNAVAILABLE")]
    Transport,
    #[error("{reason}: retry after {retry_after_ms} ms")]
    RetryAfter {
        reason: RetryReason,
        retry_after_ms: u64,
    },
    #[error("INTERNAL_ERROR")]
    Internal,
    #[error("{code}: {0}", code = sql_code(.0))]
    Sql(#[from] rusqlite::Error),
    #[error("STORAGE_UNAVAILABLE: {0}")]
    Io(#[from] std::io::Error),
    #[error("INVALID_SERIALIZATION")]
    Json(#[from] serde_json::Error),
}

impl Error {
    pub fn retryable(&self) -> bool {
        match self {
            Self::CasConflict | Self::Transport | Self::RetryAfter { .. } => true,
            Self::Sql(rusqlite::Error::SqliteFailure(error, _)) => matches!(
                error.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ),
            Self::Io(error) => matches!(
                error.kind(),
                std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::TimedOut
            ),
            _ => false,
        }
    }
    /// Do not attempt another write to diagnose a store that cannot accept writes.
    /// Return the error to the operator while preserving the original transaction.
    pub(crate) fn storage_attention_required(&self) -> bool {
        match self {
            Self::HistoryQuota | Self::ProfileLocked(_) => true,
            Self::Sql(rusqlite::Error::SqliteFailure(error, _)) => {
                !self.retryable() && error.code != rusqlite::ErrorCode::ConstraintViolation
            }
            Self::Io(_) => !self.retryable(),
            _ => false,
        }
    }
    pub fn code(&self) -> &'static str {
        match self {
            Self::CasConflict => "CAS_CONFLICT",
            Self::NeedKey => "NEED_KEY_MATERIAL",
            Self::UnsupportedSuite => "UNSUPPORTED_SUITE",
            Self::InvalidCiphertext => "INVALID_CIPHERTEXT",
            Self::Quota | Self::HistoryQuota => "QUOTA_EXCEEDED",
            Self::Expired => "EXPIRED",
            Self::RetentionLimit => "RETENTION_LIMIT",
            Self::Binding => "BINDING_MISMATCH",
            Self::NotFound => "NOT_FOUND",
            Self::Unauthorized => "UNAUTHENTICATED",
            Self::Generation => "GENERATION_MISMATCH",
            Self::QueueSuspended => "QUEUE_SUSPENDED",
            Self::Conflict => "IDEMPOTENCY_CONFLICT",
            Self::Sql(error) => sql_code(error),
            Self::Io(_) => "STORAGE_UNAVAILABLE",
            Self::Transport => "TEMPORARILY_UNAVAILABLE",
            Self::RetryAfter { reason, .. } => reason.code(),
            Self::TestProfileRequired => "TEST_PROFILE_REQUIRED",
            Self::ProfileLocked(_) => "PROFILE_LOCKED",
            Self::JournalRangeLost => "JOURNAL_RANGE_LOST",
            Self::InvalidArgument(_) | Self::Json(_) => "INVALID_ARGUMENT",
            Self::Internal => "INTERNAL_ERROR",
        }
    }
}

/// Decode a bounded HTTP error body supplied by the transport. A malformed
/// retry hint must not silently become an immediate retry.
pub fn http_retry_error(status: u16, bytes: &[u8]) -> Error {
    let body: serde_json::Value = match serde_json::from_slice(bytes) {
        Ok(body) => body,
        Err(_) => return Error::Transport,
    };
    let delay = match body.get("retry_after_ms") {
        None => 0,
        Some(value) => match value.as_u64() {
            Some(delay) if delay <= i64::MAX as u64 => delay,
            _ => return Error::Binding,
        },
    };
    Error::RetryAfter {
        reason: if status == 429 {
            if body["code"] == "RATE_LIMITED" {
                RetryReason::RateLimited
            } else {
                RetryReason::Quota
            }
        } else {
            RetryReason::Unavailable
        },
        retry_after_ms: delay,
    }
}

fn sql_code(error: &rusqlite::Error) -> &'static str {
    match error {
        rusqlite::Error::SqliteFailure(error, _) => match error.code {
            rusqlite::ErrorCode::DiskFull => "QUOTA_EXCEEDED",
            rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase => {
                "PROFILE_LOCKED"
            }
            _ => "STORAGE_UNAVAILABLE",
        },
        _ => "STORAGE_UNAVAILABLE",
    }
}
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::ffi;

    #[test]
    fn storage_errors_only_retry_known_transient_codes() {
        for (code, retry, wire) in [
            (ffi::SQLITE_BUSY, true, "STORAGE_UNAVAILABLE"),
            (ffi::SQLITE_BUSY_SNAPSHOT, true, "STORAGE_UNAVAILABLE"),
            (ffi::SQLITE_LOCKED_SHAREDCACHE, true, "STORAGE_UNAVAILABLE"),
            (ffi::SQLITE_CONSTRAINT_UNIQUE, false, "STORAGE_UNAVAILABLE"),
            (ffi::SQLITE_CORRUPT_INDEX, false, "PROFILE_LOCKED"),
            (ffi::SQLITE_NOTADB, false, "PROFILE_LOCKED"),
            (ffi::SQLITE_FULL, false, "QUOTA_EXCEEDED"),
            (ffi::SQLITE_IOERR_WRITE, false, "STORAGE_UNAVAILABLE"),
            (ffi::SQLITE_READONLY, false, "STORAGE_UNAVAILABLE"),
        ] {
            let error = Error::Sql(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None));
            assert_eq!(error.retryable(), retry, "{code}");
            assert_eq!(error.code(), wire);
            assert!(error.to_string().starts_with(wire));
        }
        for (kind, retry) in [
            (std::io::ErrorKind::WouldBlock, true),
            (std::io::ErrorKind::Interrupted, true),
            (std::io::ErrorKind::TimedOut, true),
            (std::io::ErrorKind::PermissionDenied, false),
            (std::io::ErrorKind::NotFound, false),
            (std::io::ErrorKind::StorageFull, false),
            (std::io::ErrorKind::Other, false),
        ] {
            let error = Error::Io(kind.into());
            assert_eq!(error.retryable(), retry);
            assert!(error.to_string().starts_with(error.code()));
        }
        assert!(!Error::Sql(rusqlite::Error::InvalidQuery).retryable());
    }
}
