//! Host integration tests for shard admission, repair, quarantine, and release (ADR 0014).

mod admission_and_repair;
mod concurrency_and_rollback;
mod faults_and_quarantine;
mod harness;
mod pipeline;
mod recovery;
mod release_and_durability;
