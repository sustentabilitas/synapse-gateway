CREATE TABLE IF NOT EXISTS a2a_tasks (
    task_id          TEXT PRIMARY KEY,
    agent_id         TEXT NOT NULL,
    tenant           TEXT NOT NULL,
    workspace        TEXT,
    user_id          TEXT,
    context_id       TEXT,
    state            TEXT NOT NULL,
    upstream_task_id TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    traceparent      TEXT,
    lease_owner      TEXT,
    lease_expires_at TEXT,
    last_seq         INTEGER NOT NULL DEFAULT 0,
    input_tokens     INTEGER NOT NULL DEFAULT 0,
    output_tokens    INTEGER NOT NULL DEFAULT 0,
    cost_usd         REAL NOT NULL DEFAULT 0,
    degraded         INTEGER NOT NULL DEFAULT 0,
    failure_reason   TEXT
);
CREATE INDEX IF NOT EXISTS idx_a2a_tasks_tenant_state_updated ON a2a_tasks (tenant, state, updated_at);
CREATE INDEX IF NOT EXISTS idx_a2a_tasks_lease_expires_at ON a2a_tasks (lease_expires_at)
    WHERE state NOT IN ('completed', 'canceled', 'failed', 'rejected');

-- No separate index on (task_id, seq): PRIMARY KEY (task_id, seq) already creates a
-- unique index on exactly those columns. A second, non-unique one would only
-- double the index-write cost on the hottest insert path in the system — one
-- append per SSE frame.
CREATE TABLE IF NOT EXISTS a2a_task_events (
    task_id    TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    timestamp  TEXT NOT NULL,
    event_type TEXT NOT NULL,
    details    TEXT NOT NULL,
    PRIMARY KEY (task_id, seq)
);

CREATE TABLE IF NOT EXISTS a2a_push_configs (
    task_id    TEXT NOT NULL,
    config_id  TEXT NOT NULL,
    url        TEXT NOT NULL,
    auth_token TEXT,
    -- JSON array of wire names ("terminal", "input-required", "notify"),
    -- matching `EventFilter`'s own `Serialize` impl (synapse-task-store's
    -- types.rs) rather than a raw bitmask, so a row is readable without this
    -- crate's source. Defaults to terminal + input-required, excluding
    -- notify (Task 8: an unfiltered notify subscription floods the
    -- receiver, so the default must never imply it).
    events     TEXT NOT NULL DEFAULT '["terminal","input-required"]',
    PRIMARY KEY (task_id, config_id)
);

CREATE TABLE IF NOT EXISTS a2a_parked_requests (
    task_id    TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    data       TEXT NOT NULL
);
