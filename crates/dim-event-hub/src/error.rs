use dim_app_server::{SessionsError, SessionsErrorKind, plugin_files::PluginFileError};
use serde::{Deserialize, Serialize};

pub const TRANSPORT: &str = "transport";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum EventHubError {
    #[error("{message}")]
    DuplicateSource { message: String },
    #[error("{message}")]
    InvalidDeclaration { message: String },
    #[error("{message}")]
    InvalidEvent { message: String },
    #[error("{message}")]
    InvalidParams { message: String },
    #[error("{message}")]
    LimitReached { message: String },
    #[error("{message}")]
    SubscriptionUnknown { message: String },
    #[error("{message}")]
    ServiceReloading { message: String },
    #[error("{message}")]
    Cancelled { message: String },
    #[error("{message}")]
    NoCallerRow { message: String },
    #[error("{message}")]
    UnknownSource { message: String },
    #[error("{message}")]
    UnknownType { message: String },
    #[error("{message}")]
    TooLarge { message: String },
    #[error("{message}")]
    Storage { message: String },
    #[error("{message}")]
    Transport { message: String },
    #[error("{message}")]
    Failed { message: String },
    #[error("{message}")]
    SessionClosed { message: String },
    #[error("{message}")]
    BranchMissing { message: String },
    #[error("{message}")]
    BranchEnded { message: String },
    #[error("{message}")]
    Reloading { message: String },
    #[error("{message}")]
    Rejected { message: String },
    #[error("{message}")]
    Ambiguous { message: String },
    #[error("{message}")]
    PublicationUnknown { message: String },
}

impl EventHubError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::DuplicateSource { .. } => "duplicate_source",
            Self::InvalidDeclaration { .. } => "invalid_declaration",
            Self::InvalidEvent { .. } => "invalid_event",
            Self::InvalidParams { .. } => "invalid_params",
            Self::LimitReached { .. } => "limit_reached",
            Self::SubscriptionUnknown { .. } => "subscription_unknown",
            Self::ServiceReloading { .. } => "service_reloading",
            Self::Cancelled { .. } => "cancelled",
            Self::NoCallerRow { .. } => "no_caller_row",
            Self::UnknownSource { .. } => "unknown_source",
            Self::UnknownType { .. } => "unknown_type",
            Self::TooLarge { .. } => "too_large",
            Self::Storage { .. } => "storage",
            Self::Transport { .. } => TRANSPORT,
            Self::Failed { .. } => "failed",
            Self::SessionClosed { .. } => "session_closed",
            Self::BranchMissing { .. } => "branch_missing",
            Self::BranchEnded { .. } => "branch_ended",
            Self::Reloading { .. } => "reloading",
            Self::Rejected { .. } => "rejected",
            Self::Ambiguous { .. } => "ambiguous",
            Self::PublicationUnknown { .. } => "publication_unknown",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::DuplicateSource { message }
            | Self::InvalidDeclaration { message }
            | Self::InvalidEvent { message }
            | Self::InvalidParams { message }
            | Self::LimitReached { message }
            | Self::SubscriptionUnknown { message }
            | Self::ServiceReloading { message }
            | Self::Cancelled { message }
            | Self::NoCallerRow { message }
            | Self::UnknownSource { message }
            | Self::UnknownType { message }
            | Self::TooLarge { message }
            | Self::Storage { message }
            | Self::Transport { message }
            | Self::Failed { message }
            | Self::SessionClosed { message }
            | Self::BranchMissing { message }
            | Self::BranchEnded { message }
            | Self::Reloading { message }
            | Self::Rejected { message }
            | Self::Ambiguous { message }
            | Self::PublicationUnknown { message } => message,
        }
    }

    pub fn duplicate_source(message: impl Into<String>) -> Self {
        Self::DuplicateSource {
            message: message.into(),
        }
    }

    pub fn invalid_declaration(message: impl Into<String>) -> Self {
        Self::InvalidDeclaration {
            message: message.into(),
        }
    }

    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::InvalidParams {
            message: message.into(),
        }
    }

    pub fn invalid_event(message: impl Into<String>) -> Self {
        Self::InvalidEvent {
            message: message.into(),
        }
    }

    pub fn limit_reached(message: impl Into<String>) -> Self {
        Self::LimitReached {
            message: message.into(),
        }
    }

    pub fn subscription_unknown(message: impl Into<String>) -> Self {
        Self::SubscriptionUnknown {
            message: message.into(),
        }
    }

    pub fn service_reloading(message: impl Into<String>) -> Self {
        Self::ServiceReloading {
            message: message.into(),
        }
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::Cancelled {
            message: message.into(),
        }
    }

    pub fn no_caller_row(message: impl Into<String>) -> Self {
        Self::NoCallerRow {
            message: message.into(),
        }
    }

    pub fn unknown_type(message: impl Into<String>) -> Self {
        Self::UnknownType {
            message: message.into(),
        }
    }

    pub fn unknown_source(message: impl Into<String>) -> Self {
        Self::UnknownSource {
            message: message.into(),
        }
    }

    pub fn too_large(message: impl Into<String>) -> Self {
        Self::TooLarge {
            message: message.into(),
        }
    }

    pub fn storage(message: impl Into<String>) -> Self {
        Self::Storage {
            message: message.into(),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
        }
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::Transport {
            message: message.into(),
        }
    }

    pub fn from_stored(reason: &str, message: impl Into<String>) -> Self {
        let message = message.into();
        match reason {
            "limit_reached" => Self::LimitReached { message },
            "subscription_unknown" => Self::SubscriptionUnknown { message },
            "invalid_params" => Self::InvalidParams { message },
            "invalid_event" => Self::InvalidEvent { message },
            "invalid_declaration" => Self::InvalidDeclaration { message },
            "unknown_source" => Self::UnknownSource { message },
            "unknown_type" => Self::UnknownType { message },
            "duplicate_source" => Self::DuplicateSource { message },
            "too_large" => Self::TooLarge { message },
            "failed" => Self::Failed { message },
            _ => Self::Storage { message },
        }
    }

    pub fn from_sessions(error: SessionsError) -> Self {
        Self::from_sessions_kind(error.kind(), error.to_string())
    }

    pub fn from_sessions_kind(kind: SessionsErrorKind, message: impl Into<String>) -> Self {
        let message = message.into();
        match kind {
            SessionsErrorKind::SessionClosed => Self::SessionClosed { message },
            SessionsErrorKind::BranchMissing => Self::BranchMissing { message },
            SessionsErrorKind::BranchEnded => Self::BranchEnded { message },
            SessionsErrorKind::Reloading => Self::Reloading { message },
            SessionsErrorKind::Rejected => Self::Rejected { message },
            SessionsErrorKind::Ambiguous => Self::Ambiguous { message },
            SessionsErrorKind::PublicationUnknown => Self::PublicationUnknown { message },
            SessionsErrorKind::Transport => Self::Transport { message },
            SessionsErrorKind::AgentUnknown
            | SessionsErrorKind::SessionUnavailable
            | SessionsErrorKind::Failed => Self::Failed { message },
        }
    }
}

impl From<PluginFileError> for EventHubError {
    fn from(error: PluginFileError) -> Self {
        Self::storage(error.to_string())
    }
}
