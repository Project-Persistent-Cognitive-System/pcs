use thiserror::Error;
use uuid::Uuid;

use crate::security::IntegrityLevel;

#[derive(Debug, Error)]
pub enum PcsError {
    #[error("security policy violation: {0}")]
    Security(#[from] SecurityError),
    #[error("capability access error: {0}")]
    Access(#[from] AccessError),
    #[error("control bus error: {0}")]
    Bus(#[from] BusError),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("inference error (retriable={retriable}): {message}")]
    Inference { message: String, retriable: bool },
    #[error("tool execution error ({tool_id}): {reason}")]
    Tool { tool_id: String, reason: String },
    #[error("task cancelled or timed out: {0}")]
    Cancelled(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SecurityError {
    #[error("forged or mismatched ArenaCap (expected registry {expected}, got {actual})")]
    InvalidArenaCap { expected: u64, actual: u64 },
    #[error("expired ArenaCap epoch for arena {arena}")]
    ExpiredArenaCap { arena: String },
    #[error("insufficient integrity: caller {caller:?} < required {required:?}")]
    InsufficientIntegrity {
        caller: IntegrityLevel,
        required: IntegrityLevel,
    },
    #[error("confidentiality flow blocked toward target clearance")]
    ConfidentialityFlowBlocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AccessError {
    #[error("action lease already revoked or cancelled for task {task_id}")]
    LeaseRevoked { task_id: Uuid },
    #[error("unknown tool or effector track: {0}")]
    TargetNotFound(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BusError {
    #[error("subscriber '{subscriber}' mailbox exceeded hard cap ({cap})")]
    SubscriberOverloaded {
        subscriber: &'static str,
        cap: usize,
    },
    #[error("bus closed")]
    Closed,
}
