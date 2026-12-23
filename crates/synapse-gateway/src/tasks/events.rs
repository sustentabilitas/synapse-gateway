//! `EventLog` — persist-then-forward for A2A SSE frames (spec §5.4, Task 10).
//!
//! `a2a_proxy.rs`'s `A2aSseStream` is the only caller: every frame it is
//! about to hand to the client first goes through
//! [`EventLog::append_then_forward`], so the store already contains the
//! frame before the client can possibly observe it. That ordering — persist,
//! *then* forward — is what makes a later replay (`tasks/resubscribe`, Task
//! 11) trustworthy: a client that resumes never sees a gap the store itself
//! doesn't already know about.
//!
//! Two things diverge deliberately by [`TasksMode`], per spec §5.4:
//!
//! - **`Broker`**: a failed append fails the stream (JSON-RPC `-32002`,
//!   [`crate::error::GatewayError::TaskLogAppendFailed`]) and marks the task
//!   `degraded` — the resumability guarantee is the product, so a store that
//!   cannot keep up must say so rather than silently lose a frame a client
//!   believes is replayable.
//! - **`Mirror`**: a failed append drops and counts
//!   (`synapse_a2a_task_writes_dropped_total`) and the frame still forwards
//!   — Mirror promises no replay, so losing the log entry is acceptable, but
//!   losing the *live* frame the client is actively watching is not. This is
//!   the opposite of the house `LedgerHandle` pattern (bounded channel, drop
//!   and count, never block) — correct for cost rows, wrong for a replay
//!   log, which is exactly why `Broker` and `Mirror` are separate names
//!   rather than a single feature flag.
//!
//! **Caps.** `TaskLimits::max_events_per_task` bounds the log independent of
//! mode. On reaching it, `append_then_forward` stops appending frame events
//! and records exactly one `"truncated"` marker event
//! ([`TRUNCATED_EVENT_TYPE`]) — the client's stream is never interrupted by
//! this (`AppendOutcome::Truncated` is forwarded exactly like `Stored`), and
//! `record.degraded` stays `false`: reaching a configured limit is expected,
//! not a fault. A later replay reading the log back (Task 11) sees that
//! marker explicitly rather than silently serving a partial history.
//!
//! The cap check reads the task's current `last_seq` fresh from the store on
//! every call rather than caching a local count — `TaskRecord.last_seq` is
//! already the authoritative, store-maintained count of events appended, so
//! no second piece of mutable state is needed to track it. This costs an
//! extra round trip per frame but keeps the log honest under concurrent
//! appends (e.g. a push-delivery event landing between two frames) at the
//! cost of a narrow race if two writers both observe `last_seq == max`
//! simultaneously and both append the truncation marker — acceptable here
//! because `TasksMode::Broker` is a single-writer-per-task design (the lease
//! CAS, Tasks 16-18); it is not a guarantee this module makes on its own.

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use bytes::Bytes;
use chrono::Utc;
use serde_json::json;
use synapse_task_store::NewTaskEvent;

use super::machine::TaskBroker;
use super::TasksMode;
use crate::error::GatewayError;
use crate::telemetry::GatewayMetrics;

/// `event_type` for a persisted SSE frame — the base64-encoded raw bytes
/// (delimiter included) the client was forwarded, in `details.frame_b64`.
pub const FRAME_EVENT_TYPE: &str = "frame";

/// `event_type` for the single marker `append_then_forward` records when
/// `TaskLimits::max_events_per_task` is reached — see the module docs.
pub const TRUNCATED_EVENT_TYPE: &str = "truncated";

/// The outcome of one [`EventLog::append_then_forward`] call. In every case
/// the caller forwards the frame to the client unconditionally — the three
/// variants describe only what happened to the store, never anything the
/// client's own stream should react to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendOutcome {
    /// Persisted durably at this sequence number.
    Stored(u64),
    /// `max_events_per_task` was already reached (by this call or an
    /// earlier one for the same task); nothing further is appended for this
    /// frame. The truncation marker itself was written the first time this
    /// task crossed the cap, not on every later call.
    Truncated,
    /// The append failed and `TasksMode::Mirror`'s drop-and-count policy
    /// absorbed it (`synapse_a2a_task_writes_dropped_total`). Never produced
    /// in `TasksMode::Broker`, which fails the call instead — see the
    /// module docs.
    Degraded,
}

/// Persist-then-forward for one task's A2A SSE frames. Holds only an
/// `Arc<TaskBroker>` and an `Arc<GatewayMetrics>` — both cheap to clone — so
/// a fresh `EventLog` per stream is the intended usage; it carries no
/// per-task cache (see the module docs on why the cap check re-reads
/// `last_seq` instead).
pub struct EventLog {
    broker: Arc<TaskBroker>,
    metrics: Arc<GatewayMetrics>,
}

impl EventLog {
    pub fn new(broker: Arc<TaskBroker>, metrics: Arc<GatewayMetrics>) -> Self {
        Self { broker, metrics }
    }

    /// Persists `frame` to `task_id`'s event log *before* the caller may
    /// forward it to the client. Always returns a forwardable outcome: the
    /// one case that must stop the client's stream (`Broker` append
    /// failure) is signaled by `Err`, never by a variant of `AppendOutcome`
    /// the caller might mistake for "forward anyway".
    pub async fn append_then_forward(
        &self,
        task_id: &str,
        frame: &Bytes,
    ) -> Result<AppendOutcome, GatewayError> {
        let max_events = u64::from(self.broker.limits().max_events_per_task);
        let last_seq = self.current_last_seq(task_id).await;

        match last_seq.cmp(&max_events) {
            std::cmp::Ordering::Greater => Ok(AppendOutcome::Truncated),
            std::cmp::Ordering::Equal => self.append_truncation_marker(task_id).await,
            std::cmp::Ordering::Less => self.append_frame(task_id, frame).await,
        }
    }

    async fn current_last_seq(&self, task_id: &str) -> u64 {
        self.broker
            .get(task_id)
            .await
            .ok()
            .flatten()
            .map(|record| record.last_seq)
            .unwrap_or(0)
    }

    async fn append_frame(
        &self,
        task_id: &str,
        frame: &Bytes,
    ) -> Result<AppendOutcome, GatewayError> {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: FRAME_EVENT_TYPE.to_string(),
            details: json!({ "frame_b64": B64.encode(frame) }),
        };
        match self.broker.append_event(task_id, &event).await {
            Ok(seq) => Ok(AppendOutcome::Stored(seq)),
            Err(err) => self.on_append_failure(task_id, err).await,
        }
    }

    async fn append_truncation_marker(&self, task_id: &str) -> Result<AppendOutcome, GatewayError> {
        let event = NewTaskEvent {
            timestamp: Utc::now(),
            event_type: TRUNCATED_EVENT_TYPE.to_string(),
            details: json!({
                "reason": "max_events_per_task reached",
                "max_events_per_task": self.broker.limits().max_events_per_task,
            }),
        };
        match self.broker.append_event(task_id, &event).await {
            Ok(_seq) => Ok(AppendOutcome::Truncated),
            Err(err) => self.on_append_failure(task_id, err).await,
        }
    }

    /// Mode-dependent failure handling (spec §5.4) — see the module docs.
    async fn on_append_failure(
        &self,
        task_id: &str,
        err: synapse_task_store::TaskStoreError,
    ) -> Result<AppendOutcome, GatewayError> {
        match self.broker.mode() {
            TasksMode::Broker => {
                let _ = self.broker.mark_degraded(task_id).await;
                Err(GatewayError::TaskLogAppendFailed {
                    task_id: task_id.to_string(),
                    reason: err.to_string(),
                })
            }
            TasksMode::Mirror | TasksMode::Disabled => {
                self.metrics.task_write_dropped();
                Ok(AppendOutcome::Degraded)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::machine::NewTask;
    use crate::tasks::TaskLimits;
    use std::collections::HashMap;
    use std::time::Duration;
    use synapse_task_store::{
        LeaseClaim, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState, TaskStore,
        TaskStoreError,
    };

    /// A minimal standalone `TaskStore` that supports exactly what these
    /// tests need (`create`, `get`, `mark_degraded`) and unconditionally
    /// fails `append_event` — for exercising the mode-dependent failure
    /// handling without needing a real backend's own failure-injection
    /// hooks. Every other method is unreachable from these tests and
    /// returns `TaskStoreError::Backend` if ever called.
    #[derive(Default)]
    struct AppendFailsStore {
        tasks: parking_lot::RwLock<HashMap<String, TaskRecord>>,
    }

    #[async_trait::async_trait]
    impl TaskStore for AppendFailsStore {
        async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
            self.tasks
                .write()
                .insert(record.task_id.clone(), record.clone());
            Ok(())
        }
        async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
            Ok(self.tasks.read().get(task_id).cloned())
        }
        async fn transition(
            &self,
            _task_id: &str,
            _to: TaskState,
            _reason: Option<&str>,
        ) -> Result<TaskRecord, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
            let mut tasks = self.tasks.write();
            let record = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
            record.degraded = true;
            Ok(record.clone())
        }
        async fn append_event(
            &self,
            _task_id: &str,
            _event: &NewTaskEvent,
        ) -> Result<u64, TaskStoreError> {
            Err(TaskStoreError::Backend("injected append failure".into()))
        }
        async fn read_events(
            &self,
            _task_id: &str,
            _after_seq: u64,
            _limit: usize,
        ) -> Result<Vec<TaskEvent>, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn claim_lease(
            &self,
            _task_id: &str,
            _owner: &str,
            _expected: Option<&str>,
            _ttl: Duration,
        ) -> Result<LeaseClaim, TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn heartbeat(
            &self,
            _task_id: &str,
            _owner: &str,
            _ttl: Duration,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn expired_leases(&self, _limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
            Ok(Vec::new())
        }
        async fn park(
            &self,
            _task_id: &str,
            _request: &ParkedRequest,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn take_parked(
            &self,
            _task_id: &str,
        ) -> Result<Option<ParkedRequest>, TaskStoreError> {
            Ok(None)
        }
        async fn set_push_config(
            &self,
            _task_id: &str,
            _cfg: &PushConfig,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn push_configs(&self, _task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
            Ok(Vec::new())
        }
        async fn delete_push_config(
            &self,
            _task_id: &str,
            _config_id: &str,
        ) -> Result<bool, TaskStoreError> {
            Ok(false)
        }
        async fn add_usage(
            &self,
            _task_id: &str,
            _input: u64,
            _output: u64,
            _cost_usd: f64,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        async fn set_upstream_task_id(
            &self,
            _task_id: &str,
            _upstream_task_id: &str,
        ) -> Result<(), TaskStoreError> {
            Err(TaskStoreError::Backend("unsupported by test double".into()))
        }
        fn supports_broker_mode(&self) -> bool {
            true
        }
        fn backend_name(&self) -> &'static str {
            "append-fails-test-double"
        }
    }

    async fn new_task(broker: &TaskBroker) -> String {
        broker
            .create(NewTask {
                agent_id: "agent".into(),
                tenant: "tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .unwrap()
            .task_id
    }

    fn limits_with_cap(cap: u32) -> TaskLimits {
        TaskLimits {
            max_events_per_task: cap,
            ..TaskLimits::default()
        }
    }

    #[tokio::test]
    async fn stores_sequential_frames_and_returns_their_seq() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let first = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: 1\n\n"))
            .await
            .unwrap();
        let second = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: 2\n\n"))
            .await
            .unwrap();
        assert_eq!(first, AppendOutcome::Stored(1));
        assert_eq!(second, AppendOutcome::Stored(2));

        let events = store.read_events(&task_id, 0, 10).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, FRAME_EVENT_TYPE);
    }

    #[tokio::test]
    async fn broker_mode_append_failure_marks_degraded_and_errors() {
        let store: Arc<dyn TaskStore> = Arc::new(AppendFailsStore::default());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let result = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: x\n\n"))
            .await;
        assert!(matches!(
            result,
            Err(GatewayError::TaskLogAppendFailed { .. })
        ));
        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(record.degraded);
    }

    #[tokio::test]
    async fn mirror_mode_append_failure_returns_degraded_outcome_not_err() {
        let store: Arc<dyn TaskStore> = Arc::new(AppendFailsStore::default());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Mirror,
            TaskLimits::default(),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let result = log
            .append_then_forward(&task_id, &Bytes::from_static(b"data: x\n\n"))
            .await;
        assert_eq!(result.unwrap(), AppendOutcome::Degraded);
        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(
            !record.degraded,
            "Mirror must never mark degraded on a dropped write"
        );
    }

    #[tokio::test]
    async fn cap_reached_writes_exactly_one_truncation_marker() {
        let store: Arc<dyn TaskStore> =
            Arc::new(synapse_task_store::memory::MemoryTaskStore::new());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            limits_with_cap(3),
        ));
        let task_id = new_task(&broker).await;
        let log = EventLog::new(broker, Arc::new(GatewayMetrics::default()));

        let mut outcomes = Vec::new();
        for i in 0..6u32 {
            outcomes.push(
                log.append_then_forward(&task_id, &Bytes::from(format!("data: {i}\n\n")))
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(
            outcomes,
            vec![
                AppendOutcome::Stored(1),
                AppendOutcome::Stored(2),
                AppendOutcome::Stored(3),
                AppendOutcome::Truncated,
                AppendOutcome::Truncated,
                AppendOutcome::Truncated,
            ]
        );

        let events = store.read_events(&task_id, 0, 100).await.unwrap();
        assert_eq!(events.len(), 4, "3 frames + exactly one truncation marker");
        assert_eq!(events[3].event_type, TRUNCATED_EVENT_TYPE);
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type == TRUNCATED_EVENT_TYPE)
                .count(),
            1
        );

        let record = store.get(&task_id).await.unwrap().unwrap();
        assert!(
            !record.degraded,
            "truncation is an expected limit, not a fault"
        );
    }
}
