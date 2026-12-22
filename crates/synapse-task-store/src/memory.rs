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
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState,
};
use crate::TaskStore;

/// One task's full state: its record, audit log, parked request (if any), and push
/// configs — bundled together so a single lock guards all of it per task.
type TaskEntry = (
    TaskRecord,
    Vec<TaskEvent>,
    Option<ParkedRequest>,
    Vec<PushConfig>,
);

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
                tasks.insert(
                    record.task_id.clone(),
                    (record.clone(), Vec::new(), None, Vec::new()),
                );
                Ok(())
            }
        }
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        Ok(self
            .tasks
            .read()
            .get(task_id)
            .map(|(record, ..)| record.clone()))
    }

    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.0.state.is_terminal() {
            true => Err(TaskStoreError::TerminalState {
                current: entry.0.state,
            }),
            false => {
                entry.0.state = to;
                entry.0.updated_at = Utc::now();
                entry.0.failure_reason = reason
                    .map(str::to_string)
                    .or_else(|| entry.0.failure_reason.clone());
                Ok(entry.0.clone())
            }
        }
    }

    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        let seq = entry.0.last_seq + 1;
        entry.0.last_seq = seq;
        entry.1.push(TaskEvent {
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
            .1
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
        let current_owner = entry.0.lease_owner.clone();
        match current_owner.as_deref() == expected {
            true => {
                let expires_at = Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default();
                entry.0.lease_owner = Some(owner.to_string());
                entry.0.lease_expires_at = Some(expires_at);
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
        match entry.0.lease_owner.as_deref() == Some(owner) {
            true => {
                entry.0.lease_expires_at =
                    Some(Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default());
                Ok(())
            }
            false => Err(TaskStoreError::LeaseConflict {
                held_by: entry.0.lease_owner.clone(),
            }),
        }
    }

    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        let tasks = self.tasks.read();
        let now = Utc::now();
        Ok(tasks
            .values()
            .filter(|(record, ..)| matches!(record.lease_expires_at, Some(expires_at) if expires_at <= now))
            .map(|(record, ..)| record.clone())
            .take(limit)
            .collect())
    }

    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry.0.state.is_terminal() {
            true => Err(TaskStoreError::TerminalState {
                current: entry.0.state,
            }),
            false => {
                entry.0.state = TaskState::InputRequired;
                entry.0.updated_at = Utc::now();
                entry.2 = Some(request.clone());
                Ok(())
            }
        }
    }

    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        Ok(entry.2.take())
    }

    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        match entry
            .3
            .iter_mut()
            .find(|existing| existing.config_id == cfg.config_id)
        {
            Some(existing) => *existing = cfg.clone(),
            None => entry.3.push(cfg.clone()),
        }
        Ok(())
    }

    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        let tasks = self.tasks.read();
        let entry = tasks.get(task_id).ok_or(TaskStoreError::NotFound)?;
        Ok(entry.3.clone())
    }

    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        let mut tasks = self.tasks.write();
        let entry = tasks.get_mut(task_id).ok_or(TaskStoreError::NotFound)?;
        let before = entry.3.len();
        entry.3.retain(|cfg| cfg.config_id != config_id);
        Ok(entry.3.len() != before)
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
        entry.0.input_tokens += input;
        entry.0.output_tokens += output;
        entry.0.cost_usd += cost_usd;
        Ok(())
    }

    fn supports_broker_mode(&self) -> bool {
        true
    }

    fn backend_name(&self) -> &'static str {
        "memory"
    }
}
