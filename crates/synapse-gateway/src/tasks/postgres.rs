//! Postgres `TaskStore` backend (feature `tasks-postgres`).
//!
//! Schema is created inline (not from the SQLite migration file, which uses
//! SQLite-only syntax like `AUTOINCREMENT`-free `INTEGER PRIMARY KEY` text
//! timestamps) — the same split `ledger/sqlite.rs` and `ledger/postgres.rs` use.
//!
//! The three guarantees that must hold in SQL, not just behind a lock, expressed in
//! Postgres's dialect:
//! - Seq allocation (`append_event`) is one `UPDATE a2a_tasks SET last_seq =
//!   last_seq + 1 ... RETURNING last_seq` statement, in a transaction together with
//!   the event-row insert that uses the returned seq. `UPDATE ... RETURNING` takes
//!   a row-level write lock on the task row, so a competing allocator for the same
//!   task blocks until this transaction commits and then reads the
//!   already-incremented value — strictly increasing, gapless, no reuse, across
//!   connections, by construction (row-level locking) rather than by a constraint
//!   catching a race after the fact.
//! - Lease claim (`claim_lease`) is one `UPDATE ... WHERE lease_owner IS NOT
//!   DISTINCT FROM $n`; rows-affected decides `Acquired` vs `Conflict`.
//! - Terminal immutability (`transition`, `park`) is a `WHERE state NOT IN (...)`
//!   clause on an `UPDATE ... RETURNING *`; zero rows affected maps to
//!   `TerminalState`, and a successful update's returned row is the record handed
//!   back to the caller — not a second `SELECT`, which another worker's `transition`
//!   landing in between could race.
//!
//! A real connection pool here (unlike the SQLite backend's single serialized
//! connection) means all three `UPDATE ... WHERE task_id = $n` statements above
//! genuinely row-lock until commit, so these guarantees are safe under true
//! concurrency by construction. That has never been exercised live, though: the
//! Postgres conformance run is `#[ignore]`-gated on `SYNAPSE_TEST_POSTGRES_DSN` and
//! does not run in CI.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{PgPool, Row};

use synapse_task_store::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskListFilter, TaskListRow,
    TaskRecord, TaskState, TaskStore, TaskStoreError, MAX_TASK_LIST_LIMIT,
};

use super::{state_from_str, state_to_str, TERMINAL_STATES_SQL};

fn db_err(e: sqlx::Error) -> TaskStoreError {
    TaskStoreError::Backend(e.to_string())
}

fn row_to_record(row: &PgRow) -> Result<TaskRecord, TaskStoreError> {
    let state_str: String = row.try_get("state").map_err(db_err)?;
    let state = state_from_str(&state_str)
        .ok_or_else(|| TaskStoreError::Backend(format!("unknown task state {state_str:?}")))?;

    Ok(TaskRecord {
        task_id: row.try_get("task_id").map_err(db_err)?,
        agent_id: row.try_get("agent_id").map_err(db_err)?,
        tenant: row.try_get("tenant").map_err(db_err)?,
        workspace: row.try_get("workspace").map_err(db_err)?,
        user: row.try_get("user_id").map_err(db_err)?,
        context_id: row.try_get("context_id").map_err(db_err)?,
        state,
        upstream_task_id: row.try_get("upstream_task_id").map_err(db_err)?,
        created_at: row.try_get("created_at").map_err(db_err)?,
        updated_at: row.try_get("updated_at").map_err(db_err)?,
        traceparent: row.try_get("traceparent").map_err(db_err)?,
        lease_owner: row.try_get("lease_owner").map_err(db_err)?,
        lease_expires_at: row.try_get("lease_expires_at").map_err(db_err)?,
        last_seq: row.try_get::<i64, _>("last_seq").map_err(db_err)? as u64,
        input_tokens: row.try_get::<i64, _>("input_tokens").map_err(db_err)? as u64,
        output_tokens: row.try_get::<i64, _>("output_tokens").map_err(db_err)? as u64,
        cost_usd: row.try_get("cost_usd").map_err(db_err)?,
        degraded: row.try_get("degraded").map_err(db_err)?,
        failure_reason: row.try_get("failure_reason").map_err(db_err)?,
    })
}

/// Builds a [`TaskListRow`] from a `list` query's joined row — see
/// `sqlite.rs`'s `row_to_list_row` (identical shape, SQLite's `SqliteRow`
/// swapped for `PgRow`).
fn row_to_list_row(row: &PgRow) -> Result<TaskListRow, TaskStoreError> {
    let record = row_to_record(row)?;
    let parked_request_id: Option<String> = row.try_get("parked_request_id").map_err(db_err)?;
    let parked_data: Option<String> = row.try_get("parked_data").map_err(db_err)?;
    let parked = match (parked_request_id, parked_data) {
        (Some(request_id), Some(data)) => Some(ParkedRequest {
            request_id,
            data: serde_json::from_str(&data)
                .map_err(|e| TaskStoreError::Backend(format!("parse parked request data: {e}")))?,
        }),
        _ => None,
    };
    Ok(TaskListRow { record, parked })
}

/// A durable, Postgres-backed `TaskStore`.
pub struct PostgresTaskStore {
    pool: PgPool,
}

impl PostgresTaskStore {
    pub async fn connect(dsn: &str) -> Result<Self, TaskStoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(dsn)
            .await
            .map_err(|e| TaskStoreError::Backend(e.to_string()))?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS a2a_tasks (\
             task_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, tenant TEXT NOT NULL, \
             workspace TEXT, user_id TEXT, context_id TEXT, state TEXT NOT NULL, \
             upstream_task_id TEXT, created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL, \
             traceparent TEXT, lease_owner TEXT, lease_expires_at TIMESTAMPTZ, \
             last_seq BIGINT NOT NULL DEFAULT 0, input_tokens BIGINT NOT NULL DEFAULT 0, \
             output_tokens BIGINT NOT NULL DEFAULT 0, cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0, \
             degraded BOOLEAN NOT NULL DEFAULT FALSE, failure_reason TEXT)",
        )
        .execute(&pool)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_a2a_tasks_tenant_state_updated ON a2a_tasks (tenant, state, updated_at)",
        )
        .execute(&pool)
        .await
        .map_err(db_err)?;
        sqlx::query(&format!(
            "CREATE INDEX IF NOT EXISTS idx_a2a_tasks_lease_expires_at ON a2a_tasks (lease_expires_at) \
             WHERE state NOT IN ({TERMINAL_STATES_SQL})"
        ))
        .execute(&pool)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS a2a_task_events (\
             task_id TEXT NOT NULL, seq BIGINT NOT NULL, timestamp TIMESTAMPTZ NOT NULL, \
             event_type TEXT NOT NULL, details TEXT NOT NULL, PRIMARY KEY (task_id, seq))",
        )
        .execute(&pool)
        .await
        .map_err(db_err)?;
        // No separate index on (task_id, seq): PRIMARY KEY (task_id, seq) already
        // creates a unique index on exactly those columns. A second, non-unique one
        // would only double the index-write cost on the hottest insert path in the
        // system — one append per SSE frame.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS a2a_push_configs (\
             task_id TEXT NOT NULL, config_id TEXT NOT NULL, url TEXT NOT NULL, auth_token TEXT, \
             events TEXT NOT NULL DEFAULT '[\"terminal\",\"input-required\"]', \
             PRIMARY KEY (task_id, config_id))",
        )
        .execute(&pool)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS a2a_parked_requests (\
             task_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, data TEXT NOT NULL)",
        )
        .execute(&pool)
        .await
        .map_err(db_err)?;

        Ok(Self { pool })
    }

    async fn require_record(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.get(task_id).await?.ok_or(TaskStoreError::NotFound)
    }
}

#[async_trait]
impl TaskStore for PostgresTaskStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        sqlx::query(
            "INSERT INTO a2a_tasks \
             (task_id, agent_id, tenant, workspace, user_id, context_id, state, upstream_task_id, \
              created_at, updated_at, traceparent, lease_owner, lease_expires_at, last_seq, \
              input_tokens, output_tokens, cost_usd, degraded, failure_reason) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)",
        )
        .bind(&record.task_id)
        .bind(&record.agent_id)
        .bind(&record.tenant)
        .bind(&record.workspace)
        .bind(&record.user)
        .bind(&record.context_id)
        .bind(state_to_str(record.state))
        .bind(&record.upstream_task_id)
        .bind(record.created_at)
        .bind(record.updated_at)
        .bind(&record.traceparent)
        .bind(&record.lease_owner)
        .bind(record.lease_expires_at)
        .bind(record.last_seq as i64)
        .bind(record.input_tokens as i64)
        .bind(record.output_tokens as i64)
        .bind(record.cost_usd)
        .bind(record.degraded)
        .bind(&record.failure_reason)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(
            |e| match e.as_database_error().map(|d| d.is_unique_violation()) {
                Some(true) => TaskStoreError::Conflict,
                _ => db_err(e),
            },
        )
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        sqlx::query("SELECT * FROM a2a_tasks WHERE task_id = $1")
            .bind(task_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?
            .as_ref()
            .map(row_to_record)
            .transpose()
    }

    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        let updated = sqlx::query(&format!(
            "UPDATE a2a_tasks SET state = $1, updated_at = $2, failure_reason = COALESCE($3, failure_reason) \
             WHERE task_id = $4 AND state NOT IN ({TERMINAL_STATES_SQL}) RETURNING *"
        ))
        .bind(state_to_str(to))
        .bind(Utc::now())
        .bind(reason)
        .bind(task_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        match updated {
            // `RETURNING *` hands back the row this statement just wrote, so the
            // returned record is guaranteed to carry the state this call set —
            // unlike a separate post-UPDATE `SELECT`, which under this backend's
            // real connection pool could race another transition landing in
            // between.
            Some(row) => row_to_record(&row),
            None => match self.get(task_id).await? {
                None => Err(TaskStoreError::NotFound),
                Some(current) => Err(TaskStoreError::TerminalState {
                    current: current.state,
                }),
            },
        }
    }

    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        // No `WHERE state NOT IN (...)` gate here, unlike `transition`: marking
        // degraded is diagnostic metadata about frame handling, not a lifecycle
        // move, so it must succeed even once the task is terminal.
        let updated = sqlx::query(
            "UPDATE a2a_tasks SET degraded = TRUE, updated_at = $1 WHERE task_id = $2 RETURNING *",
        )
        .bind(Utc::now())
        .bind(task_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        match updated {
            Some(row) => row_to_record(&row),
            None => Err(TaskStoreError::NotFound),
        }
    }

    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        let details = serde_json::to_string(&event.details)
            .map_err(|e| TaskStoreError::Backend(format!("serialize event details: {e}")))?;

        let mut tx = self.pool.begin().await.map_err(db_err)?;

        // Allocate the seq from `a2a_tasks.last_seq` with a row-locking `UPDATE ...
        // RETURNING`, not from `MAX(seq)` over the events table — see the module
        // docs above for why.
        let allocated = sqlx::query(
            "UPDATE a2a_tasks SET last_seq = last_seq + 1, updated_at = $1 WHERE task_id = $2 \
             RETURNING last_seq",
        )
        .bind(Utc::now())
        .bind(task_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let seq: i64 = match allocated {
            None => {
                tx.rollback().await.map_err(db_err)?;
                return Err(TaskStoreError::NotFound);
            }
            Some(row) => row.try_get("last_seq").map_err(db_err)?,
        };

        sqlx::query(
            "INSERT INTO a2a_task_events (task_id, seq, timestamp, event_type, details) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(task_id)
        .bind(seq)
        .bind(event.timestamp)
        .bind(&event.event_type)
        .bind(&details)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        Ok(seq as u64)
    }

    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.require_record(task_id).await?;

        let rows = sqlx::query(
            "SELECT seq, timestamp, event_type, details FROM a2a_task_events \
             WHERE task_id = $1 AND seq > $2 ORDER BY seq ASC LIMIT $3",
        )
        .bind(task_id)
        .bind(after_seq as i64)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        rows.iter()
            .map(|row| {
                let seq: i64 = row.try_get("seq").map_err(db_err)?;
                let timestamp: DateTime<Utc> = row.try_get("timestamp").map_err(db_err)?;
                let details: String = row.try_get("details").map_err(db_err)?;
                Ok(TaskEvent {
                    seq: seq as u64,
                    timestamp,
                    event_type: row.try_get("event_type").map_err(db_err)?,
                    details: serde_json::from_str(&details).map_err(|e| {
                        TaskStoreError::Backend(format!("parse event details: {e}"))
                    })?,
                })
            })
            .collect()
    }

    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        let expires_at = Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default();

        let result = sqlx::query(
            "UPDATE a2a_tasks SET lease_owner = $1, lease_expires_at = $2 \
             WHERE task_id = $3 AND lease_owner IS NOT DISTINCT FROM $4",
        )
        .bind(owner)
        .bind(expires_at)
        .bind(task_id)
        .bind(expected)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        match result.rows_affected() {
            0 => match self.get(task_id).await? {
                None => Err(TaskStoreError::NotFound),
                Some(current) => Ok(LeaseClaim::Conflict {
                    held_by: current
                        .lease_owner
                        .unwrap_or_else(|| "<unleased>".to_string()),
                }),
            },
            _ => Ok(LeaseClaim::Acquired {
                owner: owner.to_string(),
                expires_at,
            }),
        }
    }

    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        let expires_at = Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_default();

        let result = sqlx::query(
            "UPDATE a2a_tasks SET lease_expires_at = $1 WHERE task_id = $2 AND lease_owner = $3",
        )
        .bind(expires_at)
        .bind(task_id)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        match result.rows_affected() {
            0 => match self.get(task_id).await? {
                None => Err(TaskStoreError::NotFound),
                Some(current) => Err(TaskStoreError::LeaseConflict {
                    held_by: current.lease_owner,
                }),
            },
            _ => Ok(()),
        }
    }

    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        let result = sqlx::query(
            "UPDATE a2a_tasks SET lease_owner = NULL, lease_expires_at = NULL \
             WHERE task_id = $1 AND lease_owner = $2",
        )
        .bind(task_id)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        match result.rows_affected() {
            0 => match self.get(task_id).await? {
                None => Err(TaskStoreError::NotFound),
                Some(_) => Ok(false),
            },
            _ => Ok(true),
        }
    }

    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        // Non-terminal only: a completed-while-leased task's lease is stale data,
        // not reaper work (see the trait doc on `expired_leases`), and this
        // predicate is what lets the partial index on `lease_expires_at` (itself
        // filtered to non-terminal states) actually serve this query, instead of
        // forcing a seqscan on every reaper poll.
        let rows = sqlx::query(&format!(
            "SELECT * FROM a2a_tasks WHERE lease_expires_at IS NOT NULL AND lease_expires_at <= $1 \
             AND state NOT IN ({TERMINAL_STATES_SQL}) ORDER BY lease_expires_at ASC LIMIT $2"
        ))
        .bind(Utc::now())
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        rows.iter().map(row_to_record).collect()
    }

    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        let data = serde_json::to_string(&request.data)
            .map_err(|e| TaskStoreError::Backend(format!("serialize parked request data: {e}")))?;

        let mut tx = self.pool.begin().await.map_err(db_err)?;

        let updated = sqlx::query(&format!(
            "UPDATE a2a_tasks SET state = 'input-required', updated_at = $1 \
             WHERE task_id = $2 AND state NOT IN ({TERMINAL_STATES_SQL})"
        ))
        .bind(Utc::now())
        .bind(task_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        match updated.rows_affected() {
            0 => {
                tx.rollback().await.map_err(db_err)?;
                match self.get(task_id).await? {
                    None => Err(TaskStoreError::NotFound),
                    Some(current) => Err(TaskStoreError::TerminalState {
                        current: current.state,
                    }),
                }
            }
            _ => {
                sqlx::query(
                    "INSERT INTO a2a_parked_requests (task_id, request_id, data) VALUES ($1, $2, $3) \
                     ON CONFLICT(task_id) DO UPDATE SET request_id = excluded.request_id, data = excluded.data",
                )
                .bind(task_id)
                .bind(&request.request_id)
                .bind(&data)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

                tx.commit().await.map_err(db_err)?;
                Ok(())
            }
        }
    }

    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.require_record(task_id).await?;

        sqlx::query("DELETE FROM a2a_parked_requests WHERE task_id = $1 RETURNING request_id, data")
            .bind(task_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?
            .as_ref()
            .map(|row| {
                let data: String = row.try_get("data").map_err(db_err)?;
                Ok(ParkedRequest {
                    request_id: row.try_get("request_id").map_err(db_err)?,
                    data: serde_json::from_str(&data).map_err(|e| {
                        TaskStoreError::Backend(format!("parse parked request data: {e}"))
                    })?,
                })
            })
            .transpose()
    }

    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError> {
        let mut qb: sqlx::QueryBuilder<sqlx::Postgres> = sqlx::QueryBuilder::new(
            "SELECT a2a_tasks.*, \
             a2a_parked_requests.request_id AS parked_request_id, \
             a2a_parked_requests.data AS parked_data \
             FROM a2a_tasks \
             LEFT JOIN a2a_parked_requests ON a2a_parked_requests.task_id = a2a_tasks.task_id \
             WHERE 1 = 1",
        );
        if let Some(id) = &filter.task_id {
            qb.push(" AND a2a_tasks.task_id = ").push_bind(id.clone());
        }
        if let Some(t) = &filter.tenant {
            qb.push(" AND a2a_tasks.tenant = ").push_bind(t.clone());
        }
        if let Some(a) = &filter.agent_id {
            qb.push(" AND a2a_tasks.agent_id = ").push_bind(a.clone());
        }
        if let Some(s) = filter.state {
            qb.push(" AND a2a_tasks.state = ")
                .push_bind(state_to_str(s).to_string());
        }
        if let Some(since) = filter.since {
            qb.push(" AND a2a_tasks.created_at >= ").push_bind(since);
        }
        if let Some(after) = &filter.after_task_id {
            qb.push(" AND a2a_tasks.task_id > ")
                .push_bind(after.clone());
        }
        qb.push(" ORDER BY a2a_tasks.task_id ASC LIMIT ")
            .push_bind(filter.limit.min(MAX_TASK_LIST_LIMIT) as i64);

        let rows = qb.build().fetch_all(&self.pool).await.map_err(db_err)?;
        rows.iter().map(row_to_list_row).collect()
    }

    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.require_record(task_id).await?;
        let events = serde_json::to_string(&cfg.events)
            .map_err(|e| TaskStoreError::Backend(format!("serialize push config events: {e}")))?;

        sqlx::query(
            "INSERT INTO a2a_push_configs (task_id, config_id, url, auth_token, events) VALUES ($1,$2,$3,$4,$5) \
             ON CONFLICT(task_id, config_id) DO UPDATE SET url = excluded.url, auth_token = excluded.auth_token, \
             events = excluded.events",
        )
        .bind(task_id)
        .bind(&cfg.config_id)
        .bind(&cfg.url)
        .bind(&cfg.auth_token)
        .bind(&events)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.require_record(task_id).await?;

        sqlx::query(
            "SELECT config_id, url, auth_token, events FROM a2a_push_configs WHERE task_id = $1 ORDER BY config_id",
        )
        .bind(task_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?
        .iter()
        .map(|row| {
            let events: String = row.try_get("events").map_err(db_err)?;
            Ok(PushConfig {
                config_id: row.try_get("config_id").map_err(db_err)?,
                url: row.try_get("url").map_err(db_err)?,
                auth_token: row.try_get("auth_token").map_err(db_err)?,
                events: serde_json::from_str(&events).map_err(|e| {
                    TaskStoreError::Backend(format!("parse push config events: {e}"))
                })?,
            })
        })
        .collect()
    }

    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.require_record(task_id).await?;

        let result =
            sqlx::query("DELETE FROM a2a_push_configs WHERE task_id = $1 AND config_id = $2")
                .bind(task_id)
                .bind(config_id)
                .execute(&self.pool)
                .await
                .map_err(db_err)?;
        Ok(result.rows_affected() > 0)
    }

    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        let result = sqlx::query(
            "UPDATE a2a_tasks SET input_tokens = input_tokens + $1, output_tokens = output_tokens + $2, \
             cost_usd = cost_usd + $3 WHERE task_id = $4",
        )
        .bind(input as i64)
        .bind(output as i64)
        .bind(cost_usd)
        .bind(task_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        match result.rows_affected() {
            0 => Err(TaskStoreError::NotFound),
            _ => Ok(()),
        }
    }

    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        let result = sqlx::query("UPDATE a2a_tasks SET upstream_task_id = $1 WHERE task_id = $2")
            .bind(upstream_task_id)
            .bind(task_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;

        match result.rows_affected() {
            0 => Err(TaskStoreError::NotFound),
            _ => Ok(()),
        }
    }

    fn supports_broker_mode(&self) -> bool {
        true
    }

    fn backend_name(&self) -> &'static str {
        "postgres"
    }
}
