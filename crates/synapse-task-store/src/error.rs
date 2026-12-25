use crate::types::TaskState;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TaskStoreError {
    #[error("backend error: {0}")]
    Backend(String),

    #[error("task not found")]
    NotFound,

    #[error("cannot transition from terminal state {current:?}")]
    TerminalState { current: TaskState },

    #[error("lease conflict: held by {held_by:?}")]
    LeaseConflict { held_by: Option<String> },

    #[error("conflict")]
    Conflict,
}
