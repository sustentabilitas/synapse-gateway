//! Postgres ledger backend (feature `ledger-postgres`).

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

use crate::ledger::{LedgerError, LedgerStore, UsageEntry};
use crate::quotas::{FleetSpendSnapshot, SpendSource, WindowSpend};

fn sanitize_usd(v: f64) -> f64 {
    if v.is_finite() && v > 0.0 {
        v
    } else {
        0.0
    }
}

pub struct PostgresLedger {
    pool: PgPool,
}

impl PostgresLedger {
    pub async fn connect(dsn: &str) -> Result<Self, LedgerError> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(dsn)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS usage_events (\
             id BIGSERIAL PRIMARY KEY, ts TIMESTAMPTZ NOT NULL, tenant TEXT NOT NULL, workspace TEXT, \
             user_id TEXT, agent_id TEXT, thread_id TEXT, message_id TEXT, \
             route TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, lane TEXT NOT NULL, \
             input_tokens BIGINT NOT NULL, output_tokens BIGINT NOT NULL, cost_usd DOUBLE PRECISION NOT NULL, \
             request_id TEXT NOT NULL, status TEXT NOT NULL, user_task_type TEXT, ai_task_type TEXT, \
             score DOUBLE PRECISION, confidence DOUBLE PRECISION, tier TEXT, outcome TEXT, task_id TEXT, \
             approval_digest TEXT, approval_event_seq BIGINT)",
        )
        .execute(&pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        // Tables created before optional attribution/routing columns existed.
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS user_id TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS agent_id TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS thread_id TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS message_id TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS user_task_type TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS ai_task_type TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS score DOUBLE PRECISION")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query(
            "ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS confidence DOUBLE PRECISION",
        )
        .execute(&pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS tier TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS outcome TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS task_id TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS approval_digest TEXT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query("ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS approval_event_seq BIGINT")
            .execute(&pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_usage_events_ts_tenant ON usage_events (ts, tenant)",
        )
        .execute(&pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_usage_events_ts_agent ON usage_events (ts, agent_id) WHERE agent_id IS NOT NULL",
        )
        .execute(&pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_usage_events_ts_user ON usage_events (ts, user_id) WHERE user_id IS NOT NULL",
        )
        .execute(&pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        Ok(Self { pool })
    }

    async fn query_grouped_spend(
        &self,
        sql: &str,
        key_col: &str,
        t_month: DateTime<Utc>,
        t_day: DateTime<Utc>,
        t_hour: DateTime<Utc>,
    ) -> Result<HashMap<String, WindowSpend>, LedgerError> {
        let rows = sqlx::query(sql)
            .bind(t_month)
            .bind(t_day)
            .bind(t_hour)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| LedgerError::Backend(e.to_string()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let key: String = row
                .try_get(key_col)
                .map_err(|e| LedgerError::Backend(e.to_string()))?;
            let hourly_usd: f64 = row
                .try_get("hourly_usd")
                .map_err(|e| LedgerError::Backend(e.to_string()))?;
            let daily_usd: f64 = row
                .try_get("daily_usd")
                .map_err(|e| LedgerError::Backend(e.to_string()))?;
            let monthly_usd: f64 = row
                .try_get("monthly_usd")
                .map_err(|e| LedgerError::Backend(e.to_string()))?;
            out.insert(
                key,
                WindowSpend {
                    hourly_usd: sanitize_usd(hourly_usd),
                    daily_usd: sanitize_usd(daily_usd),
                    monthly_usd: sanitize_usd(monthly_usd),
                },
            );
        }
        Ok(out)
    }
}

#[async_trait]
impl LedgerStore for PostgresLedger {
    async fn record(&self, e: &UsageEntry) -> Result<(), LedgerError> {
        sqlx::query(
            "INSERT INTO usage_events \
             (ts, tenant, workspace, user_id, agent_id, thread_id, message_id, route, provider, model, lane, \
              input_tokens, output_tokens, cost_usd, request_id, status, user_task_type, ai_task_type, \
              score, confidence, tier, outcome, task_id, approval_digest, approval_event_seq) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)",
        )
        .bind(e.ts)
        .bind(&e.tenant)
        .bind(&e.workspace)
        .bind(&e.user)
        .bind(&e.agent_id)
        .bind(&e.thread)
        .bind(&e.message)
        .bind(&e.route)
        .bind(&e.provider)
        .bind(&e.model)
        .bind(&e.lane)
        .bind(e.input_tokens as i64)
        .bind(e.output_tokens as i64)
        .bind(e.cost_usd)
        .bind(&e.request_id)
        .bind(&e.status)
        .bind(&e.user_task_type)
        .bind(&e.ai_task_type)
        .bind(e.score)
        .bind(e.confidence)
        .bind(&e.tier)
        .bind(&e.outcome)
        .bind(&e.task_id)
        .bind(&e.approval_digest)
        .bind(e.approval_event_seq.map(|s| s as i64))
        .execute(&self.pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl SpendSource for PostgresLedger {
    async fn fetch_window_spend(
        &self,
        now: DateTime<Utc>,
    ) -> Result<FleetSpendSnapshot, LedgerError> {
        let t_month = now - chrono::Duration::days(30);
        let t_day = now - chrono::Duration::hours(24);
        let t_hour = now - chrono::Duration::hours(1);

        let global_row = sqlx::query(
            "SELECT \
             COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $3), 0.0::DOUBLE PRECISION) AS hourly_usd, \
             COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $2), 0.0::DOUBLE PRECISION) AS daily_usd, \
             COALESCE(SUM(cost_usd), 0.0::DOUBLE PRECISION) AS monthly_usd \
             FROM usage_events \
             WHERE ts >= $1 AND cost_usd > 0",
        )
        .bind(t_month)
        .bind(t_day)
        .bind(t_hour)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| LedgerError::Backend(e.to_string()))?;

        let global = WindowSpend {
            hourly_usd: sanitize_usd(
                global_row
                    .try_get("hourly_usd")
                    .map_err(|e| LedgerError::Backend(e.to_string()))?,
            ),
            daily_usd: sanitize_usd(
                global_row
                    .try_get("daily_usd")
                    .map_err(|e| LedgerError::Backend(e.to_string()))?,
            ),
            monthly_usd: sanitize_usd(
                global_row
                    .try_get("monthly_usd")
                    .map_err(|e| LedgerError::Backend(e.to_string()))?,
            ),
        };

        let by_tenant = self
            .query_grouped_spend(
                "SELECT tenant, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $3), 0.0::DOUBLE PRECISION) AS hourly_usd, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $2), 0.0::DOUBLE PRECISION) AS daily_usd, \
                 COALESCE(SUM(cost_usd), 0.0::DOUBLE PRECISION) AS monthly_usd \
                 FROM usage_events \
                 WHERE ts >= $1 AND cost_usd > 0 \
                 GROUP BY tenant",
                "tenant",
                t_month,
                t_day,
                t_hour,
            )
            .await?;

        let by_agent = self
            .query_grouped_spend(
                "SELECT agent_id, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $3), 0.0::DOUBLE PRECISION) AS hourly_usd, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $2), 0.0::DOUBLE PRECISION) AS daily_usd, \
                 COALESCE(SUM(cost_usd), 0.0::DOUBLE PRECISION) AS monthly_usd \
                 FROM usage_events \
                 WHERE ts >= $1 AND cost_usd > 0 AND agent_id IS NOT NULL \
                 GROUP BY agent_id",
                "agent_id",
                t_month,
                t_day,
                t_hour,
            )
            .await?;

        let by_user = self
            .query_grouped_spend(
                "SELECT user_id, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $3), 0.0::DOUBLE PRECISION) AS hourly_usd, \
                 COALESCE(SUM(cost_usd) FILTER (WHERE ts >= $2), 0.0::DOUBLE PRECISION) AS daily_usd, \
                 COALESCE(SUM(cost_usd), 0.0::DOUBLE PRECISION) AS monthly_usd \
                 FROM usage_events \
                 WHERE ts >= $1 AND cost_usd > 0 AND user_id IS NOT NULL \
                 GROUP BY user_id",
                "user_id",
                t_month,
                t_day,
                t_hour,
            )
            .await?;

        Ok(FleetSpendSnapshot {
            global,
            by_tenant,
            by_agent,
            by_user,
        })
    }
}
