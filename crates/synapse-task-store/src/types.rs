use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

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
///
/// `events` (Task 8) names which task transitions this config should be
/// delivered for; defaulted explicitly in the type (see [`EventFilter`]'s
/// `Default` impl) rather than left for a caller to imply by omission,
/// because an unfiltered `notify` subscription is how a webhook receiver
/// gets flooded (`Action::Notify`, Task 13, can fire on any request).
/// Delivery itself — the signed JWT, SSRF allowlisting, retry — is Task 9's
/// scope; this struct only records what a caller asked to be told about.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushConfig {
    pub config_id: String,
    pub url: String,
    pub auth_token: Option<String>,
    #[serde(default)]
    pub events: EventFilter,
}

/// Which task transitions a [`PushConfig`] should be delivered for.
///
/// A bitset over three flags (`TERMINAL`, `INPUT_REQUIRED`, `NOTIFY`),
/// composable with `|` the way the task brief pins it
/// (`EventFilter::TERMINAL | EventFilter::INPUT_REQUIRED`). `Default` is
/// exactly that pair, **excluding `NOTIFY`**: `Action::Notify` (Task 13) can
/// fire on any request, so a caller who wants it must opt in explicitly —
/// the default must never be implied as "everything".
///
/// Serializes as a JSON array of its wire names (`"terminal"`,
/// `"input-required"`, `"notify"`) rather than the raw bitmask, so a
/// `pushNotificationConfig.events` field on the wire reads the same way
/// `TaskState` does, instead of an opaque integer a caller would have to
/// decode against this crate's source to understand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventFilter(u8);

impl EventFilter {
    /// Entry into any of the four terminal `TaskState` sinks.
    pub const TERMINAL: Self = Self(1 << 0);
    /// Entry into `TaskState::InputRequired`.
    pub const INPUT_REQUIRED: Self = Self(1 << 1);
    /// An `Action::Notify` event (Task 13) — excluded from `Default`.
    pub const NOTIFY: Self = Self(1 << 2);
    /// No flags set. Only reachable by explicitly clearing every flag; never
    /// the default, and never produced by parsing an absent `events` field
    /// (that falls back to [`EventFilter::default`] instead).
    const EMPTY: Self = Self(0);

    /// Whether `flag` is set.
    pub fn contains(self, flag: Self) -> bool {
        self.0 & flag.0 == flag.0
    }

    /// The wire name for one single-bit flag, or `None` for a flag that is
    /// not exactly one of the three known bits (defensive against a future
    /// bit being added here without a matching arm).
    fn name(flag: Self) -> Option<&'static str> {
        match flag {
            Self::TERMINAL => Some("terminal"),
            Self::INPUT_REQUIRED => Some("input-required"),
            Self::NOTIFY => Some("notify"),
            _ => None,
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "terminal" => Some(Self::TERMINAL),
            "input-required" => Some(Self::INPUT_REQUIRED),
            "notify" => Some(Self::NOTIFY),
            _ => None,
        }
    }

    /// The set of currently-set flags, each as its wire name — the inverse
    /// of [`EventFilter::from_name`] folded over all three bits.
    fn names(self) -> Vec<&'static str> {
        [Self::TERMINAL, Self::INPUT_REQUIRED, Self::NOTIFY]
            .into_iter()
            .filter(|flag| self.contains(*flag))
            .filter_map(Self::name)
            .collect()
    }
}

impl std::ops::BitOr for EventFilter {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

/// Terminal states plus `input-required`, excluding `notify` — see the type
/// doc for why `notify` must never be implied by omission.
impl Default for EventFilter {
    fn default() -> Self {
        Self::TERMINAL | Self::INPUT_REQUIRED
    }
}

impl Serialize for EventFilter {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.names().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for EventFilter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<String>::deserialize(deserializer).map(|names| {
            names
                .iter()
                .filter_map(|name| Self::from_name(name))
                .fold(Self::EMPTY, |acc, flag| acc | flag)
        })
    }
}

/// A request parked waiting for input or authentication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParkedRequest {
    pub request_id: String,
    pub data: serde_json::Value,
}

/// Default page size for [`TaskListFilter`] when the caller specifies none.
pub const DEFAULT_TASK_LIST_LIMIT: usize = 50;

/// Hard cap on [`TaskListFilter::limit`], regardless of what a caller asks
/// for — the admin inbox (Task 15, spec §5.5) is an operator-facing query,
/// not a bulk export; an unbounded `limit` would let one request force a
/// full-table scan sized to the caller's whim.
pub const MAX_TASK_LIST_LIMIT: usize = 200;

/// Filter and keyset-pagination input for [`TaskStore::list`] — the query
/// Task 15's `GET /internal/tasks` admin inbox renders directly, so it is
/// shaped for that: narrow by tenant/agent/state/recency, and page forward
/// through the (already time-ordered) UUIDv7 task id rather than an offset.
///
/// `task_id`, when set, is an exact-match lookup (used by the single-task
/// `GET /internal/tasks/{id}` admin route so it can share this same query
/// path — and therefore the same inline parked-request join — instead of
/// needing a second `TaskStore` method).
#[derive(Debug, Clone)]
pub struct TaskListFilter {
    pub task_id: Option<String>,
    pub tenant: Option<String>,
    pub agent_id: Option<String>,
    pub state: Option<TaskState>,
    /// Only tasks created at or after this instant. Deliberately keyed on
    /// `created_at`, not `updated_at`: pagination and the default sort are
    /// both keyed on the task id, which is itself creation-ordered, so a
    /// `since` filter keyed on the same timestamp the id already encodes
    /// keeps every knob in this struct consistent with one clock instead of
    /// two.
    pub since: Option<DateTime<Utc>>,
    /// Exclusive keyset cursor: only task ids strictly greater than this are
    /// returned. `None` starts from the beginning.
    pub after_task_id: Option<String>,
    /// Capped to [`MAX_TASK_LIST_LIMIT`] by every backend, regardless of
    /// what the caller sets here.
    pub limit: usize,
}

impl Default for TaskListFilter {
    fn default() -> Self {
        Self {
            task_id: None,
            tenant: None,
            agent_id: None,
            state: None,
            since: None,
            after_task_id: None,
            limit: DEFAULT_TASK_LIST_LIMIT,
        }
    }
}

/// One row of [`TaskStore::list`]: a task record plus its parked request, if
/// any, fetched in the same query so a caller rendering `N` rows never
/// issues `N` follow-up reads (Task 15, Review Focus — "the listing is the
/// agent-inbox API", no N+1 fetch for the approval/question artifact).
///
/// `parked` is a read-only peek, unlike `TaskStore::take_parked`: listing a
/// task must never itself consume what a human still needs to decide.
#[derive(Debug, Clone)]
pub struct TaskListRow {
    pub record: TaskRecord,
    pub parked: Option<ParkedRequest>,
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
    fn event_filter_default_excludes_notify() {
        let default = EventFilter::default();
        assert!(default.contains(EventFilter::TERMINAL));
        assert!(default.contains(EventFilter::INPUT_REQUIRED));
        assert!(
            !default.contains(EventFilter::NOTIFY),
            "default must exclude Notify; an unfiltered subscription floods the receiver"
        );
    }

    #[test]
    fn event_filter_round_trips_through_json_as_wire_names() {
        let filter = EventFilter::TERMINAL | EventFilter::NOTIFY;
        let json = serde_json::to_value(filter).unwrap();
        assert_eq!(json, serde_json::json!(["terminal", "notify"]));

        let parsed: EventFilter = serde_json::from_value(json).unwrap();
        assert!(parsed.contains(EventFilter::TERMINAL));
        assert!(parsed.contains(EventFilter::NOTIFY));
        assert!(!parsed.contains(EventFilter::INPUT_REQUIRED));
    }

    #[test]
    fn push_config_missing_events_field_deserializes_to_default() {
        let value = serde_json::json!({
            "config_id": "cfg-1",
            "url": "https://example.com/hook",
            "auth_token": null
        });
        let cfg: PushConfig = serde_json::from_value(value).unwrap();
        assert!(cfg.events.contains(EventFilter::TERMINAL));
        assert!(cfg.events.contains(EventFilter::INPUT_REQUIRED));
        assert!(!cfg.events.contains(EventFilter::NOTIFY));
    }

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
