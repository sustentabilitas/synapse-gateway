//! Proves `MemoryTaskStore` satisfies all five `TaskStore` guarantees by running it
//! through the conformance suite. Every backend (in-tree or third-party) is expected
//! to have an equivalent test.
#![cfg(feature = "conformance")]

use std::sync::Arc;
use synapse_task_store::conformance::run_conformance_suite;
use synapse_task_store::memory::MemoryTaskStore;

// `multi_thread` with several worker threads is required, not cosmetic: the
// concurrent conformance cases spawn real racers and rely on OS-thread parallelism
// (not just cooperative interleaving at await points) to exercise genuine
// contention against the store's locking.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn memory_store_passes_conformance() {
    run_conformance_suite(Arc::new(MemoryTaskStore::new())).await;
}
