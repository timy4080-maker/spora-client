use thiserror::Error;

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
    #[error("JOURNAL_RANGE_LOST")]
    JournalRangeLost,
    #[error("TEMPORARILY_UNAVAILABLE")]
    Transport,
    #[error("INTERNAL_ERROR")]
    Internal,
    #[error("STORAGE_UNAVAILABLE: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("LOCAL_IO_ERROR: {0}")]
    Io(#[from] std::io::Error),
    #[error("INVALID_SERIALIZATION")]
    Json(#[from] serde_json::Error),
}

impl Error {
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::CasConflict | Self::Transport | Self::Sql(_) | Self::Io(_)
        )
    }
    pub fn code(&self) -> &'static str {
        match self {
            Self::CasConflict => "CAS_CONFLICT",
            Self::NeedKey => "NEED_KEY_MATERIAL",
            Self::UnsupportedSuite => "UNSUPPORTED_SUITE",
            Self::InvalidCiphertext => "INVALID_CIPHERTEXT",
            Self::Quota => "QUOTA_EXCEEDED",
            Self::Expired => "EXPIRED",
            Self::RetentionLimit => "RETENTION_LIMIT",
            Self::Binding => "BINDING_MISMATCH",
            Self::NotFound => "NOT_FOUND",
            Self::Unauthorized => "UNAUTHENTICATED",
            Self::Generation => "GENERATION_MISMATCH",
            Self::Conflict => "IDEMPOTENCY_CONFLICT",
            Self::Sql(_) | Self::Io(_) => "STORAGE_UNAVAILABLE",
            Self::Transport => "TEMPORARILY_UNAVAILABLE",
            Self::TestProfileRequired => "TEST_PROFILE_REQUIRED",
            Self::ProfileLocked(_) => "PROFILE_LOCKED",
            Self::JournalRangeLost => "JOURNAL_RANGE_LOST",
            Self::InvalidArgument(_) | Self::Json(_) => "INVALID_ARGUMENT",
            Self::Internal => "INTERNAL_ERROR",
        }
    }
}
pub type Result<T> = std::result::Result<T, Error>;
