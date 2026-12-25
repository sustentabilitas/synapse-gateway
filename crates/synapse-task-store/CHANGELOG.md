# Changelog

## Unreleased

## 0.1.0

- Initial release: the `TaskStore` trait (A2A task lifecycle storage contract — gapless event
  seq, CAS leases with heartbeat, SQL-enforced terminal-state immutability, read-your-writes,
  atomic park-and-transition) and its types (`TaskRecord`, `TaskState`, `TaskEvent`,
  `NewTaskEvent`, `ParkedRequest`, `PushConfig`, `LeaseClaim`, `TaskListFilter`, `TaskListRow`),
  extracted so `synapse-gateway`'s durable A2A task store backends (`tasks-sqlite`,
  `tasks-postgres`) and any third-party backend implement one shared contract.
- `conformance` feature: `synapse_task_store::conformance::run_conformance_suite` and
  `synapse_task_store::memory::MemoryTaskStore`, the reference in-memory implementation every
  conformance case is proven against first. Optional so a third-party backend author depending
  on this crate only for the trait and types does not inherit `tokio`/`parking_lot`.
