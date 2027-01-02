use collective_object::Cid;
use collective_runtime::InstantNs;
use collective_sim::{HostId, Simulator};

use super::*;
use crate::config::{LinkProfileConfig, ScenarioManifest};
use crate::runner::{Isolation, run_single_seed};
use crate::traffic::repair::replay_under;

#[test]
fn cause_alone_cannot_supply_a_claim_and_expiry_is_exclusive() -> Result<(), Error> {
    let mut sim = Simulator::with_seed(460);
    let reference = Diagnostic::new();
    let gate = reference.gate(sim.clock());
    let root = Cid::from_draft_sha256(b"one");
    let absent = HostId(2).to_peer_id();
    reference.update([absent.clone()].into_iter(), None, std::iter::empty());
    assert!(!gate.defer(&root, &[], 2, 3));
    gate.reply(&root, &absent, true);
    assert!(gate.defer(&root, &[], 2, 3));
    assert!(!gate.defer(&root, std::slice::from_ref(&absent), 2, 3));
    assert!(!gate.defer(&root, &[], 1, 2));
    assert!(!gate.defer(&Cid::from_draft_sha256(b"other"), &[], 2, 3));
    assert!(!reference.gate(sim.clock()).defer(&root, &[], 2, 3));
    gate.reply(&root, &absent, false);
    assert!(!gate.defer(&root, &[], 2, 3));
    gate.reply(&root, &absent, true);
    sim.run_until(InstantNs::from_nanos(diagnostic::CLAIM_TTL_NS - 1))?;
    assert!(gate.defer(&root, &[], 2, 3));
    sim.run_until(InstantNs::from_nanos(diagnostic::CLAIM_TTL_NS))?;
    assert!(!gate.defer(&root, &[], 2, 3));
    Ok(())
}

#[test]
fn identical_probes_defer_only_temporary_gaps_and_charge_real_loss_from_departure()
-> Result<(), Error> {
    const MS: u64 = 1_000_000;
    let profile = LinkProfileConfig::parse_str(
        r#"{
        "schema_version":1,"name":"direct","transport_mode":"direct",
        "default_link":{"preset":"ideal","base_rtt_ms":10}
    }"#,
    )?;
    let manifest = |events| {
        ScenarioManifest::parse_str(&format!(
            r#"{{
        "schema_version":1, "name":"absence",
        "windows":{{"warmup_ms":70,"measurement_ms":500}},
        "hosts":{{"count":4,"storage_budget_bytes":65536,"peer_order":"configured"}},
        "dag":{{"depth":0,"leaf_bytes":512,"initial_replica_hosts":[1,2]}},
        "replication":{{"k_target":3,"reconcile_interval_ms":100,"initial_jitter_max_ms":0,
                        "wake_jitter_max_ms":0,"announce_initial_roots":false}}
        {events}
    }}"#
        ))
    };
    let sleep =
        manifest(r#","sleep_outages":[{"sleep_at_ms":120,"duration_ms":280,"hosts":[2]}]"#)?;
    let loss = manifest(r#","departures":[{"at_ms":120,"hosts":[2],"repair_horizon_ms":50}]"#)?;
    let ordinary = replay_under(&sleep, &profile, 460, None, None)?;
    assert_eq!(ordinary.result, run_single_seed(&sleep, &profile, 460)?);
    let lost = replay_under(&loss, &profile, 460, None, Some(&Diagnostic::new()))?;
    assert_eq!(lost.result, run_single_seed(&loss, &profile, 460)?);
    assert_eq!(ordinary.work.pulls[0].decision, lost.work.pulls[0].decision);
    assert!(ordinary.score.rows[0].excess && !lost.score.rows[0].excess);
    let gap = &lost.score.opportunities[0];
    assert!(gap.missed() && gap.first_start_ns > gap.deadline);
    let restore = gap.restored.unwrap().0;
    let loss_trial = Trial {
        manifest: loss,
        isolation: None,
        fixed: Json::Null,
    };
    let (_, bill) = protection::Protection::measure(&lost, &loss_trial)?;
    let clock = &field(&bill, "losses")?.as_array().unwrap()[0];
    assert_eq!(field(clock, "late")?.as_u64(), Some(1));
    assert_eq!(
        field(clock, "restoration_elapsed_ns")?.as_u64(),
        Some(restore - 120 * MS)
    );

    let cut = Isolation {
        host: HostId(2),
        start_ns: 120 * MS,
        end_ns: 400 * MS,
    };
    for (manifest, isolation, reason) in [
        (sleep, None, "fresh_sleep"),
        (manifest("")?, Some(cut), "fresh_partition"),
    ] {
        let reference = Diagnostic::new();
        let trial = Trial {
            manifest,
            isolation,
            fixed: Json::Null,
        };
        let run = replay_under(&trial.manifest, &profile, 460, isolation, Some(&reference))?;
        assert!(run.work.pulls.is_empty());
        assert!(
            run.result
                .stage2
                .community_window_wire
                .control_total_bytes()
                > 0
        );
        let decisions = reference.audit()?;
        let first = &decisions.as_array().unwrap()[0];
        assert_eq!(field(first, reason)?.as_u64(), Some(1));
        assert_eq!(field(first, "live_complete_claims")?.as_u64(), Some(2));
        let (_, bill) = protection::Protection::measure(&run, &trial)?;
        // Disks 0 and 1 share a site. Even two live replies mean only one
        // independent path while 2 sleeps or loses connectivity.
        assert_eq!(field(&bill, "below_two_independent_ns")?.as_u64(), Some(0));
        assert_eq!(
            field(&bill, "below_two_accessible_independent_ns")?.as_u64(),
            Some(280 * MS)
        );
        assert!(field(&bill, "losses")?.as_array().unwrap().is_empty());
    }
    Ok(())
}

#[test]
fn timing_screen_requires_all_pairs_and_never_trades_protection_for_savings() {
    let mut screen = Screen {
        ordinary: 100,
        reference: 70,
        regressions: 0,
    };
    assert_eq!(screen.verdict(false), "inconclusive");
    assert_eq!(screen.verdict(true), "proceed");
    screen.reference += 1;
    assert_eq!(screen.verdict(true), "no-go");
    screen.reference = 0;
    screen.regressions = 1;
    assert_eq!(screen.verdict(true), "no-go");
    assert_eq!(Screen::default().verdict(true), "inconclusive");
}
