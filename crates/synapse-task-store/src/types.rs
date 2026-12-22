use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A2A task lifecycle state.
///
/// Tasks progress through a DAG with four terminal sinks: Completed, Canceled, Failed, Rejected.
/// `is_terminal()` is the single authority on terminality; call sites must not match variants
/// to decide whether a task is terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    Submitted,
    Working,
    #[serde(rename = "input-required")]
    InputRequired,
    #[serde(rename = "auth-required")]
    AuthRequired,
    Completed,
    Canceled,
    Failed,
    Rejected,
}

impl TaskState {
    /// All eight task states in definition order.
    pub const ALL: [Self; 8] = [
        Self::Submitted,
        Self::Working,
        Self::InputRequired,
        Self::AuthRequired,
        Self::Completed,
        Self::Canceled,
        Self::Failed,
        Self::Rejected,
    ];

    /// True if this state is terminal (a task cannot transition out of it).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Canceled | Self::Failed | Self::Rejected
        )
    }
}

/// An A2A task record, the persistent state of a single task.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub task_id: String,
    pub agent_id: String,
    pub tenant: String,
    pub workspace: Option<String>,
    pub user: Option<String>,
    pub context_id: Option<String>,
    pub state: TaskState,
    pub upstream_task_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub traceparent: Option<String>,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_seq: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
    pub degraded: bool,
    pub failure_reason: Option<String>,
}

/// A new event to append to a task's audit log (input to `append_event`).
///
/// The store allocates the sequence number; this is the caller's input only.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewTaskEvent {
    pub timestamp: DateTime<Utc>,
    pub event_type: String,
    pub details: serde_json::Value,
}

/// An event in a task's audit log (returned by `read_events`).
///
/// Includes the sequence number assigned by the store.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskEvent {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub event_type: String,
    pub details: serde_json::Value,
}

/// Configuration for pushing task updates to an external endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushConfig {
    pub config_id: String,
    pub url: String,
    pub auth_token: Option<String>,
}

/// A request parked waiting for input or authentication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParkedRequest {
    pub request_id: String,
    pub data: serde_json::Value,
}

/// The result of claiming a lease on a task.
///
/// Either the lease was successfully acquired, or the claim lost the race.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LeaseClaim {
    /// Successfully acquired the lease.
    Acquired {
        owner: String,
        expires_at: DateTime<Utc>,
    },
    /// Lost the race; another owner holds the lease.
    Conflict { held_by: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_states_are_exactly_the_four_sinks() {
        assert!(TaskState::Completed.is_terminal());
        assert!(TaskState::Canceled.is_terminal());
        assert!(TaskState::Failed.is_terminal());
        assert!(TaskState::Rejected.is_terminal());
        assert!(!TaskState::Submitted.is_terminal());
        assert!(!TaskState::Working.is_terminal());
        assert!(!TaskState::InputRequired.is_terminal());
        assert!(!TaskState::AuthRequired.is_terminal());
    }

    #[test]
    fn task_state_serde_uses_a2a_wire_names() {
        assert_eq!(
            serde_json::to_string(&TaskState::InputRequired).unwrap(),
            "\"input-required\""
        );
        assert_eq!(
            serde_json::to_string(&TaskState::AuthRequired).unwrap(),
            "\"auth-required\""
        );
        assert_eq!(
            serde_json::to_string(&TaskState::Working).unwrap(),
            "\"working\""
        );
    }
}
