//! Compare modeled crash states, never process persistence or OS custody.

use std::sync::Arc;

use collective_object::{Cid, FormatPolicy};
use collective_sim::{HostConfig, SimConfig, Simulator};
use collective_storage::protection::scripted::{KeyAccess, ScriptedEntropy, ScriptedKeyProvider};
use collective_storage::{
    LocalStore, LocalStoreError, ProtectedMemoryStore, ProtectionCut, ProtectionError,
    RecoveryOutcome,
};

use super::trace::{NOTE, NS, SEED, Trace, Version::*};
use super::{Failure, Result, require};

async fn reject_draft(trace: &Trace, store: &dyn LocalStore) -> Result {
    let raw = &trace.raw[&trace.old];
    let draft = Cid::from_draft_sha256(raw);
    require(
        store
            .put_object(&draft, raw.clone())
            .await
            .is_err_and(|e| e.is_corrupt_local_data()),
        "durable double fell back to draft verification",
    )
}

async fn sweep(trace: &Trace, store: &dyn LocalStore) -> Result {
    trace.release(store).await?;
    store.flush().await?;
    for cid in trace.sweep_plan(store).await? {
        store.delete_object(&cid).await?;
    }
    store.flush().await?;
    trace.verify(store, Swept, Swept).await
}

pub async fn memory(trace: &Trace) -> Result {
    let provider = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(SEED)));
    let owner = ProtectedMemoryStore::with_policy(
        trace.budget,
        provider.clone(),
        FormatPolicy::DurableOnly,
    );
    let store = owner.store();
    let store = store.as_ref();
    let mut checkpoint = owner.create()?;
    reject_draft(trace, store).await?;
    trace.first(store).await?;
    checkpoint.revision += 1;
    trace.edit(store).await?;
    owner.simulate_crash();
    for (access, expected) in [
        (KeyAccess::Denied, ProtectionError::Denied),
        (KeyAccess::Locked, ProtectionError::Locked),
        (KeyAccess::Missing, ProtectionError::MissingKey),
        (KeyAccess::Wrong, ProtectionError::CannotVerifyStore),
    ] {
        provider.set_access(access);
        require(
            owner.recover() == Err(expected.into()),
            "scripted unlock failure",
        )?;
    }
    provider.set_access(KeyAccess::Unlocked);
    require(
        owner.recover()? == RecoveryOutcome::Selected(checkpoint),
        "memory checkpoint",
    )?;
    trace.verify(store, First, First).await?;
    provider.reject_next_record();
    require(
        store
            .get_object(&trace.old)
            .await
            .is_err_and(|e| e.is_corrupt_local_data()),
        "scripted record corruption",
    )?;
    provider.reject_next_checkpoint();
    require(
        owner.recover() == Err(ProtectionError::CannotVerifyStore.into()),
        "scripted checkpoint",
    )?;
    for error in [
        ProtectionError::EntropyUnavailable,
        ProtectionError::Unavailable,
    ] {
        require(
            owner.recover()? == RecoveryOutcome::Selected(checkpoint),
            "lost first save",
        )?;
        trace.edit(store).await?;
        if error == ProtectionError::EntropyUnavailable {
            provider.fail_entropy_after(1);
        } else {
            provider.script_rechecks([KeyAccess::Unlocked, KeyAccess::Unavailable]);
        }
        require(
            store.flush().await == Err(error.into()),
            "scripted mid-flush failure",
        )?;
        provider.set_access(KeyAccess::Unlocked);
        owner.simulate_crash();
    }
    for cut in [ProtectionCut::BeforeFlush, ProtectionCut::AfterFlush] {
        require(
            owner.recover()? == RecoveryOutcome::Selected(checkpoint),
            "memory lost save",
        )?;
        trace.verify(store, First, First).await?;
        trace.edit(store).await?;
        owner.inject_cut(cut);
        require(
            store.flush().await == Err(LocalStoreError::OutcomeUnknown)
                && store.unpin_object(&trace.old).await == Err(LocalStoreError::OutcomeUnknown),
            "memory uncertainty fence",
        )?;
        owner.simulate_crash();
    }
    checkpoint.revision += 1;
    require(
        owner.recover()? == RecoveryOutcome::Selected(checkpoint),
        "memory lost committed batch",
    )?;
    sweep(trace, store).await?;
    owner.simulate_crash();
    checkpoint.revision += 2;
    require(
        owner.recover()? == RecoveryOutcome::Selected(checkpoint),
        "memory lost sweep",
    )?;
    trace.verify(store, Swept, Swept).await
}

pub async fn simulation(trace: &Trace) -> Result {
    let mut sim = Simulator::new(SimConfig::new(SEED));
    let host =
        sim.add_host(HostConfig::new(trace.budget).with_storage_policy(FormatPolicy::DurableOnly))?;
    let id = host.host_id();
    reject_draft(trace, host.store()).await?;
    trace.first(host.store()).await?;
    trace.edit(host.store()).await?;
    host.store().inject_next_io_error("synthetic flush failure");
    require(
        host.store().flush().await.is_err_and(|e| e.is_io()),
        "simulation failed flush",
    )?;
    // Simulated I/O failure leaves the live view intact until host death.
    trace.verify(host.store(), Edited, First).await?;
    let host = sim.crash_and_restart_host(id)?;
    trace.verify(host.store(), First, First).await?;
    trace.edit(host.store()).await?;
    host.store().flush().await?;
    let host = sim.crash_and_restart_host(id)?;
    sweep(trace, host.store()).await?;
    let host = sim.crash_and_restart_host(id)?;
    let store = host.store();
    trace.verify(store, Swept, Swept).await?;
    require(
        store.corrupt_stored_object(&trace.shared)
            && !store.is_object_durable(&trace.shared).await?
            && store
                .get_object(&trace.shared)
                .await
                .is_err_and(|e| e.is_corrupt_local_data())
            && store.corrupt_metadata(&NS, NOTE)
            && !store.is_metadata_durable(&NS, NOTE).await?
            && store
                .get_metadata(&NS, NOTE)
                .await
                .is_err_and(|e| e.is_corrupt_local_data()),
        "simulation accepted corruption",
    )
}

/// These are model cuts. The adapter tests interrupted rotations with a
/// multi-item provider separately from this harness's single-item fixture.
pub async fn generations(trace: &Trace) -> Result<usize> {
    use ProtectionCut::*;
    let mut cases = 0;
    for cut in [
        BeforeCreate,
        AfterCreate,
        BeforeFlush,
        AfterFlush,
        BeforeSwitch,
        AfterSwitch,
        BeforeRetire,
        AfterRetire,
    ] {
        let fresh = || {
            ProtectedMemoryStore::with_policy(
                trace.budget,
                Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(SEED))),
                FormatPolicy::DurableOnly,
            )
        };
        if !matches!(cut, BeforeRetire | AfterRetire) {
            let owner = fresh();
            owner.inject_cut(cut);
            require(
                owner.create() == Err(LocalStoreError::OutcomeUnknown),
                "model creation cut",
            )?;
            owner.simulate_crash();
            let recovered = owner.recover();
            match cut {
                BeforeCreate => require(
                    recovered? == RecoveryOutcome::NotCreated,
                    "premature key creation",
                )?,
                AfterCreate | BeforeFlush => require(
                    recovered == Err(ProtectionError::IncompleteCreation.into()),
                    "model opened orphan",
                )?,
                _ => {
                    require(
                        matches!(recovered?, RecoveryOutcome::Selected(id) if id.revision == 0),
                        "model initial switch",
                    )?;
                    trace.verify(&owner.store(), Empty, Empty).await?;
                }
            }
            cases += 1;
        }
        let owner = fresh();
        let original = owner.create()?;
        trace.first(&owner.store()).await?;
        owner.inject_cut(cut);
        require(
            owner.rotate() == Err(LocalStoreError::OutcomeUnknown),
            "model rotation cut",
        )?;
        owner.simulate_crash();
        let RecoveryOutcome::Selected(id) = owner.recover()? else {
            return Err(Failure::Check("lost model generation"));
        };
        let switched = matches!(cut, AfterSwitch | BeforeRetire | AfterRetire);
        require(
            id.revision == 1
                && id.identity.store == original.identity.store
                && (id.identity.generation != original.identity.generation) == switched,
            "model selected wrong generation",
        )?;
        trace.verify(&owner.store(), First, First).await?;
        cases += 1;
    }
    Ok(cases)
}
