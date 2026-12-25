//! An in-process `TaskStore` backend.
//!
//! `MemoryTaskStore` satisfies all five `TaskStore` guarantees within one process: it
//! is the reference implementation the conformance suite is proven against first.
//! It is not durable (state lives only in the process's heap), which is fine — none
//! of the five guarantees is about durability — so `supports_broker_mode()` still
//! reports `true`.
//!
//! Seq allocation (guarantee 1) and lease compare-and-swap (guarantee 2) each read
//! and mutate state under a single `parking_lot::RwLock` write-guard acquisition, with
//! no `.await` point inside the critical section. That single acquisition is what
//! makes the concurrent conformance cases pass rather than flake: two racing callers
//! cannot both observe the pre-mutation state before either writes.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;

use crate::error::TaskStoreError;
use crate::types::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskListFilter, TaskListRow,
    TaskRecord, TaskState, MAX_TASK_LIST_LIMIT,
};
use crate::TaskStore;

/// One task's full state: its record, audit log, parked request (if any), and push
/// configs — bundled together so a single lock guards all of it per task.
struct TaskEntry {
    record: TaskRecord,
    events: Vec<TaskEvent>,
    parked: Option<ParkedRequest>,
    push_configs: Vec<PushConfig>,
}

impl TaskEntry {
    fn new(record: TaskRecord) -> Self {
        Self {
            record,
            events: Vec::new(),
            parked: None,
            push_configs: Vec::new(),
        }
    }
}

/// An in-process, non-durable `TaskStore`.
pub struct MemoryTaskStore {
    tasks: RwLock<HashMap<String, TaskEntry>>,
}

impl MemoryTaskStore {
    pub fn new() -> Self {
        Self {
            tasks: RwLock::new(HashMap::new()),
        }
    }
}

impl Default for MemoryTaskStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TaskStore for MemoryTaskStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        match tasks.contains_key(&record.task_id) {
            true => Err(TaskStoreError::Conflict),
            false => {
                tasks.insert(record.task_id.clone(), TaskEntry::new(record.clone()));
                Ok(())
            }
        }
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        Ok(self
            .tasks
            .read()
            .get(task_id)
            .map(|entry| entry.record.clone()))
    }

    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.record.state.is_terminal() {
            true => Err(TaskStoreError::TerminalState {
                current: entry.record.state,
            }),
            false => {
                entry.record.state = to;
                entry.record.updated_at = Utc::now();
                entry.record.failure_reason = reason
                    .map(str::to_string)
                    .or_else(|| entry.record.failure_reason.clone());
                Ok(entry.record.clone())
            }
        }
    }

    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        entry.record.degraded = true;
        entry.record.updated_at = Utc::now();
        Ok(entry.record.clone())
    }

    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        let seq = entry.record.last_seq + 1;
        entry.record.last_seq = seq;
        entry.events.push(TaskEvent {
            seq,
            timestamp: event.timestamp,
            event_type: event.event_type.clone(),
            details: event.details.clone(),
        });
        Ok(seq)
    }

    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        let tasks = self.tasks.read();
        let entry = tasks.get(task_id).ok_or(TaskStoreError::NotFound)?;
        Ok(entry
            .events
            .iter()
            .filter(|event| event.seq > after_seq)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        let current_owner = entry.record.lease_owner.clone();
        match current_owner.as_deref() == expected {
            true => {
                let expires_at = Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default();
                entry.record.lease_owner = Some(owner.to_string());
                entry.record.lease_expires_at = Some(expires_at);
                Ok(LeaseClaim::Acquired {
                    owner: owner.to_string(),
                    expires_at,
                })
            }
            false => Ok(LeaseClaim::Conflict {
                held_by: current_owner.unwrap_or_else(|| "<unleased>".to_string()),
            }),
        }
    }

    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.record.lease_owner.as_deref() == Some(owner) {
            true => {
                entry.record.lease_expires_at =
                    Some(Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default());
                Ok(())
            }
            false => Err(TaskStoreError::LeaseConflict {
                held_by: entry.record.lease_owner.clone(),
            }),
        }
    }

    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.record.lease_owner.as_deref() == Some(owner) {
            true => {
                entry.record.lease_owner = None;
                entry.record.lease_expires_at = None;
                Ok(true)
            }
            false => Ok(false),
        }
    }

    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        let tasks = self.tasks.read();
        let now = Utc::now();
        Ok(tasks
            .values()
            .filter(|entry| !entry.record.state.is_terminal())
            .filter(|entry| matches!(entry.record.lease_expires_at, Some(expires_at) if expires_at <= now))
            .map(|entry| entry.record.clone())
            .take(limit)
            .collect())
    }

    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.record.state.is_terminal() {
            true => Err(TaskStoreError::TerminalState {
                current: entry.record.state,
            }),
            false => {
                entry.record.state = TaskState::InputRequired;
                entry.record.updated_at = Utc::now();
                entry.parked = Some(request.clone());
                Ok(())
            }
        }
    }

    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        Ok(entry.parked.take())
    }

    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        let tasks = self.tasks.read();
        let limit = filter.limit.min(MAX_TASK_LIST_LIMIT);
        let mut rows: Vec<&TaskEntry> = tasks
            .values()
            .filter(|e| {
                filter
                    .task_id
                    .as_deref()
                    .is_none_or(|id| e.record.task_id == id)
            })
            .filter(|e| {
                filter
                    .tenant
                    .as_deref()
                    .is_none_or(|t| e.record.tenant == t)
            })
            .filter(|e| {
                filter
                    .agent_id
                    .as_deref()
                    .is_none_or(|a| e.record.agent_id == a)
            })
            .filter(|e| filter.state.is_none_or(|s| e.record.state == s))
            .filter(|e| {
                filter
                    .since
                    .is_none_or(|since| e.record.created_at >= since)
            })
            .filter(|e| {
                filter
                    .after_task_id
                    .as_deref()
                    .is_none_or(|after| e.record.task_id.as_str() > after)
            })
            .collect();
        rows.sort_by(|a, b| a.record.task_id.cmp(&b.record.task_id));
        Ok(rows
            .into_iter()
            .take(limit)
            .map(|e| TaskListRow {
                record: e.record.clone(),
                parked: e.parked.clone(),
            })
            .collect())
    }

    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry
            .push_configs
            .iter_mut()
            .find(|existing| existing.config_id == cfg.config_id)
        {
            Some(existing) => *existing = cfg.clone(),
            None => entry.push_configs.push(cfg.clone()),
        }
        Ok(())
    }

    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        let tasks = self.tasks.read();
        let entry = tasks.get(task_id).ok_or(TaskStoreError::NotFound)?;
        Ok(entry.push_configs.clone())
    }

    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        let before = entry.push_configs.len();
        entry.push_configs.retain(|cfg| cfg.config_id != config_id);
        Ok(entry.push_configs.len() != before)
    }

    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        entry.record.input_tokens += input;
        entry.record.output_tokens += output;
        entry.record.cost_usd += cost_usd;
        Ok(())
    }

    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        entry.record.upstream_task_id = Some(upstream_task_id.to_string());
        Ok(())
    }

    fn supports_broker_mode(&self) -> bool {
        true
    }

    fn backend_name(&self) -> &'static str {
        "memory"
    }
}
