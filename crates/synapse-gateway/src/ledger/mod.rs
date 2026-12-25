//! Pluggable cost ledger. The hot path enqueues onto a bounded channel drained
//! by a background writer; on a full channel we drop + count, never block.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::future::join_all;
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot};

use crate::telemetry::GatewayMetrics;

pub mod connect;
pub mod event;
#[cfg(feature = "ledger-postgres")]
pub mod postgres;
#[cfg(feature = "ledger-pubsub")]
pub mod pubsub;
#[cfg(feature = "ledger-sns")]
pub mod sns;
#[cfg(feature = "ledger-sqlite")]
pub mod sqlite;

#[derive(Debug, Clone)]
pub struct UsageEntry {
    pub ts: DateTime<Utc>,
    pub tenant: String,
    pub workspace: Option<String>,
    pub user: Option<String>,
    pub agent_id: Option<String>,
    pub thread: Option<String>,
    pub message: Option<String>,
    pub route: String,
    pub provider: String,
    pub model: String,
    pub lane: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
    pub request_id: String,
    pub status: String,
    /// Lane discriminator for the ledger: "chat" or "embedding".
    pub op: String,
    /// Caller-supplied classification of the work this request serves
    /// (`x-synapse-user-task-type`). Free-form; the gateway never interprets it.
    pub user_task_type: Option<String>,
    /// Classification of the work the *gateway* performed: the caller's
    /// `x-synapse-ai-task-type` when supplied, else inferred from the route
    /// alias, else `"simple"`. Always resolved, so never optional.
    pub ai_task_type: String,
    /// Jev difficulty score (`op = "route_decision"` only).
    pub score: Option<f64>,
    /// Jev confidence in `[0.0, 1.0]` (`op = "route_decision"` only).
    pub confidence: Option<f64>,
    /// Tier selected by the router (`op = "route_decision"` only).
    pub tier: Option<String>,
    /// Decision outcome label (`decided` or `low_confidence`; `op = "route_decision"` only).
    pub outcome: Option<String>,
    /// The Synapse-minted A2A task id this row is attributed to (`op =
    /// "a2a_call"`, `SYNAPSE_TASKS_MODE` other than `disabled` only). `None`
    /// for every other `op` and for A2A calls made while tasks are disabled.
    pub task_id: Option<String>,
    /// A stable digest of an edited approve/reject payload (`op =
    /// "task_approval"` only — see `tasks/admin.rs`'s `stable_digest`).
    /// `None` when the decision carried no edit at all (nothing to digest)
    /// and for every other `op`. Deliberately its own field, not a reuse of
    /// `tier`/`score` (fix round 2): those are documented above as `op =
    /// "route_decision"` only, and a `task_approval` row populating them
    /// would contradict that doc comment, plus corrupt any downstream
    /// consumer of `UsageEvent` (`ledger/event.rs`) that aggregates `tier`
    /// as a routing tier or averages `score` as a Jev difficulty score.
    pub approval_digest: Option<String>,
    /// The task-event seq (`TaskStore::append_event`'s own return value)
    /// `approval_digest` corresponds to — the pointer an auditor follows
    /// from this row to the full (undigested) content in the task's own
    /// event log. `op = "task_approval"` only; `None` for every other `op`,
    /// and `None` alongside `approval_digest: None` for an unedited
    /// approval.
    pub approval_event_seq: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger backend error: {0}")]
    Backend(String),
}

#[async_trait]
pub trait LedgerStore: Send + Sync {
    async fn record(&self, entry: &UsageEntry) -> Result<(), LedgerError>;
}

/// Discards all usage events. Used when no ledger sink could be connected.
#[derive(Default)]
pub struct NoopLedger;

#[async_trait]
impl LedgerStore for NoopLedger {
    async fn record(&self, _entry: &UsageEntry) -> Result<(), LedgerError> {
        Ok(())
    }
}

#[allow(clippy::large_enum_variant)]
enum LedgerCommand {
    Entry(UsageEntry),
    Flush(oneshot::Sender<()>),
}

/// Fire-and-forget handle. Cloneable; the hot path calls `enqueue`.
#[derive(Clone)]
pub struct LedgerHandle {
    tx: mpsc::Sender<LedgerCommand>,
    metrics: Arc<GatewayMetrics>,
}

impl LedgerHandle {
    /// Spawn the background writer draining into `store`, recording no metrics.
    pub fn spawn(store: Arc<dyn LedgerStore>, capacity: usize) -> Self {
        Self::spawn_with_metrics(store, capacity, GatewayMetrics::noop())
    }

    /// Spawn the background writer draining into `store`. `capacity` bounds the
    /// channel; a full channel drops the entry and bumps `ledger_dropped_total`.
    pub fn spawn_with_metrics(
        store: Arc<dyn LedgerStore>,
        capacity: usize,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<LedgerCommand>(capacity);
        let writer_metrics = metrics.clone();
        tokio::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    LedgerCommand::Entry(entry) => {
                        if let Err(e) = store.record(&entry).await {
                            tracing::warn!(
                                error = %e,
                                tenant = %entry.tenant,
                                request_id = %entry.request_id,
                                "ledger write failed"
                            );
                            writer_metrics.ledger_error("writer");
                        }
                    }
                    LedgerCommand::Flush(ack_tx) => {
                        let _ = ack_tx.send(());
                    }
                }
            }
            tracing::warn!("ledger background writer stopped");
        });
        Self { tx, metrics }
    }

    /// Non-blocking enqueue. Never awaits the write; drops + counts on full.
    pub fn enqueue(&self, entry: UsageEntry) {
        if self.tx.try_send(LedgerCommand::Entry(entry)).is_err() {
            self.metrics.ledger_dropped();
        }
    }

    /// Deterministically flush every usage entry queued ahead of this barrier on
    /// the FIFO writer channel within `timeout`. Returns `true` once acknowledged
    /// by the writer (even if cloned [`LedgerHandle`]s remain alive) and `false`
    /// if `timeout` elapses or the writer has stopped.
    pub async fn shutdown(&self, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, async {
            let (ack_tx, ack_rx) = oneshot::channel();
            self.tx.send(LedgerCommand::Flush(ack_tx)).await.is_ok() && ack_rx.await.is_ok()
        })
        .await
        .unwrap_or(false)
    }
}

/// In-memory store for tests.
#[derive(Default)]
pub struct InMemoryLedger {
    pub entries: Mutex<Vec<UsageEntry>>,
}

impl InMemoryLedger {
    /// Snapshot the recorded entries (test-only read accessor).
    #[cfg(test)]
    pub fn entries(&self) -> Vec<UsageEntry> {
        self.entries.lock().clone()
    }
}

#[async_trait]
impl LedgerStore for InMemoryLedger {
    async fn record(&self, entry: &UsageEntry) -> Result<(), LedgerError> {
        self.entries.lock().push(entry.clone());
        Ok(())
    }
}

/// Records each entry to every configured sink, concurrently and independently.
/// A sink failing never blocks the others; per-sink failures are logged and
/// counted on `synapse_ledger_errors_total{backend=<label>}`. Always returns
/// `Ok` — the ledger is fire-and-forget; the fan-out owns error reporting.
pub struct FanoutLedger {
    sinks: Vec<(&'static str, Arc<dyn LedgerStore>)>,
    metrics: Arc<GatewayMetrics>,
}

impl FanoutLedger {
    pub fn new(sinks: Vec<(&'static str, Arc<dyn LedgerStore>)>) -> Self {
        Self {
            sinks,
            metrics: GatewayMetrics::noop(),
        }
    }

    /// Count per-sink failures on `metrics`.
    pub fn with_metrics(self, metrics: Arc<GatewayMetrics>) -> Self {
        Self { metrics, ..self }
    }
}

#[async_trait]
impl LedgerStore for FanoutLedger {
    async fn record(&self, entry: &UsageEntry) -> Result<(), LedgerError> {
        let metrics = &self.metrics;
        let futs = self.sinks.iter().map(|(label, sink)| async move {
            if let Err(e) = sink.record(entry).await {
                tracing::warn!(backend = label, error = %e, tenant = %entry.tenant, "ledger sink write failed");
                metrics.ledger_error(label);
            }
        });
        join_all(futs).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> UsageEntry {
        UsageEntry {
            ts: Utc::now(),
            tenant: "acme".into(),
            workspace: None,
            user: None,
            agent_id: None,
            thread: None,
            message: None,
            route: "fast".into(),
            provider: "vertex".into(),
            model: "gemini-3-flash".into(),
            lane: "standard".into(),
            input_tokens: 3,
            output_tokens: 5,
            cost_usd: 0.001,
            request_id: "r1".into(),
            status: "ok".into(),
            op: "chat".into(),
            user_task_type: None,
            ai_task_type: "simple".into(),
            score: None,
            confidence: None,
            tier: None,
            outcome: None,
            task_id: None,
            approval_digest: None,
            approval_event_seq: None,
        }
    }

    #[tokio::test]
    async fn in_memory_records_directly() {
        let store = InMemoryLedger::default();
        store.record(&entry()).await.unwrap();
        assert_eq!(store.entries.lock().len(), 1);
    }

    #[tokio::test]
    async fn handle_drains_into_store() {
        let store = Arc::new(InMemoryLedger::default());
        let handle = LedgerHandle::spawn(store.clone(), 16);
        handle.enqueue(entry());
        // give the writer task a tick to drain
        for _ in 0..50 {
            if store.entries.lock().len() == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(store.entries.lock().len(), 1);
    }

    struct FailingLedger;
    #[async_trait]
    impl LedgerStore for FailingLedger {
        async fn record(&self, _e: &UsageEntry) -> Result<(), LedgerError> {
            Err(LedgerError::Backend("boom".into()))
        }
    }

    #[tokio::test]
    async fn fanout_records_to_all_sinks() {
        let a = Arc::new(InMemoryLedger::default());
        let b = Arc::new(InMemoryLedger::default());
        let fanout = FanoutLedger::new(vec![
            ("a", a.clone() as Arc<dyn LedgerStore>),
            ("b", b.clone() as Arc<dyn LedgerStore>),
        ]);
        fanout.record(&entry()).await.unwrap();
        assert_eq!(a.entries.lock().len(), 1);
        assert_eq!(b.entries.lock().len(), 1);
    }

    #[tokio::test]
    async fn handle_keeps_accepting_after_write_failures() {
        let handle = LedgerHandle::spawn(Arc::new(FailingLedger), 16);
        handle.enqueue(entry());
        handle.enqueue(entry());
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        handle.enqueue(entry());
    }

    #[tokio::test]
    async fn fanout_survives_a_failing_sink_and_returns_ok() {
        let healthy = Arc::new(InMemoryLedger::default());
        let fanout = FanoutLedger::new(vec![
            ("fail", Arc::new(FailingLedger) as Arc<dyn LedgerStore>),
            ("mem", healthy.clone() as Arc<dyn LedgerStore>),
        ]);
        let r = fanout.record(&entry()).await;
        assert!(r.is_ok());
        assert_eq!(healthy.entries.lock().len(), 1);
    }

    #[cfg(feature = "server")]
    async fn scraped_until(exporter: &crate::telemetry::MetricsExporter, line: &str) -> String {
        for _ in 0..50 {
            let text = crate::telemetry::scrape(exporter);
            if text.lines().any(|l| l == line) {
                return text;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!(
            "missing `{line}` in:\n{}",
            crate::telemetry::scrape(exporter)
        );
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn writer_failures_are_counted_on_the_given_metrics() {
        let (m, exporter) = crate::telemetry::test_metrics();
        let handle = LedgerHandle::spawn_with_metrics(Arc::new(FailingLedger), 16, m);
        handle.enqueue(entry());
        scraped_until(
            &exporter,
            r#"synapse_ledger_errors_total{backend="writer"} 1"#,
        )
        .await;
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn full_channel_drops_are_counted_on_the_given_metrics() {
        struct SlowLedger;
        #[async_trait]
        impl LedgerStore for SlowLedger {
            async fn record(&self, _e: &UsageEntry) -> Result<(), LedgerError> {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                Ok(())
            }
        }
        let (m, exporter) = crate::telemetry::test_metrics();
        let handle = LedgerHandle::spawn_with_metrics(Arc::new(SlowLedger), 1, m);
        (0..3).for_each(|_| handle.enqueue(entry()));
        let dropped: u64 = crate::telemetry::scrape(&exporter)
            .lines()
            .find_map(|l| l.strip_prefix("synapse_ledger_dropped_total "))
            .and_then(|v| v.parse().ok())
            .unwrap();
        assert!(dropped >= 1, "expected at least one drop, got {dropped}");
    }

    #[tokio::test]
    async fn shutdown_flushes_all_queued_entries_with_cloned_handle_and_times_out_when_blocked() {
        struct DelayedLedger {
            delay: Duration,
            recorded: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl LedgerStore for DelayedLedger {
            async fn record(&self, e: &UsageEntry) -> Result<(), LedgerError> {
                tokio::time::sleep(self.delay).await;
                self.recorded.lock().push(e.request_id.clone());
                Ok(())
            }
        }

        let slow_store = Arc::new(DelayedLedger {
            delay: Duration::from_millis(2),
            recorded: Mutex::new(Vec::new()),
        });
        let handle = LedgerHandle::spawn(slow_store.clone() as Arc<dyn LedgerStore>, 128);
        let lingering_clone = handle.clone();

        for idx in 0..50 {
            let mut e = entry();
            e.request_id = format!("req-{idx}");
            handle.enqueue(e);
        }

        assert!(handle.shutdown(Duration::from_secs(5)).await);
        let ids = slow_store.recorded.lock().clone();
        assert_eq!(ids.len(), 50);
        assert_eq!(ids.first().map(String::as_str), Some("req-0"));
        assert_eq!(ids.last().map(String::as_str), Some("req-49"));
        // Verify `lingering_clone` stayed alive across `shutdown`.
        lingering_clone.enqueue(entry());
        assert!(lingering_clone.shutdown(Duration::from_secs(5)).await);
        assert_eq!(slow_store.recorded.lock().len(), 51);

        // Verify `shutdown` returns `false` cleanly when `timeout` is shorter than a blocked store.
        let blocked_store = Arc::new(DelayedLedger {
            delay: Duration::from_secs(10),
            recorded: Mutex::new(Vec::new()),
        });
        let blocked_handle = LedgerHandle::spawn(blocked_store as Arc<dyn LedgerStore>, 16);
        blocked_handle.enqueue(entry());
        assert!(!blocked_handle.shutdown(Duration::from_millis(25)).await);
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn fanout_sink_failures_are_counted_per_backend() {
        let (m, exporter) = crate::telemetry::test_metrics();
        let fanout = FanoutLedger::new(vec![
            ("fail", Arc::new(FailingLedger) as Arc<dyn LedgerStore>),
            (
                "mem",
                Arc::new(InMemoryLedger::default()) as Arc<dyn LedgerStore>,
            ),
        ])
        .with_metrics(m);
        fanout.record(&entry()).await.unwrap();
        scraped_until(
            &exporter,
            r#"synapse_ledger_errors_total{backend="fail"} 1"#,
        )
        .await;
    }
}
