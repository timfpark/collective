//! Host orchestration tests using deterministic contract doubles.

mod concurrency_and_cancellation;
mod contacts;
mod harness;
mod local_reads;
mod public_collection_read;
mod public_object_read;
mod publish_and_traversal;
mod reads_and_failover;

#[path = "../../../collective-transport/tests/support/sessions.rs"]
mod sessions;
