//! D6 retained access. Score only reads to which the caller is entitled.
//! The independent denial matrix and safety probes are mandatory on every
//! seed, not additional successes in that denominator.

mod fixture;
mod network;

use std::collections::BTreeMap;

use super::plan::{Metric, Plan, Schedule, Source, Suite};
use super::{Error, Json, digest, object, sha256_hex};
use crate::compare::json_helpers::{
    reject_unknown_keys, require_field, require_object, require_sha256_hex, require_str,
    require_u64,
};
use crate::compare::{MetricDirection, MetricUnit};
use crate::scorecard::SIMULATOR_VERSION;

pub(super) const ID: &str = "access-revocation-v1";
const GAP: &str = "[INVARIANT_FAIL] incomplete access control coverage";
const PHASES: [&str; 3] = ["before_edit", "old_after_edit", "new_after_edit"];

type Checks = &'static [(&'static str, &'static str)];
const FULL: Checks = &[("protected", "verified"), ("shared", "verified")];
const REVOKED: Checks = &[
    ("shared", "verified"),
    ("envelope", "missing_permission"),
    ("commit", "wrong_key"),
    ("root", "wrong_key"),
    ("branch", "wrong_key"),
    ("protected", "wrong_key"),
];
const SUBTREE: Checks = &[
    ("shared", "verified"),
    ("commit", "wrong_key"),
    ("root", "wrong_key"),
    ("branch", "wrong_key"),
    ("protected", "wrong_key"),
];
const BLIND: Checks = &[
    ("commit", "missing_permission"),
    ("root", "missing_permission"),
    ("branch", "missing_permission"),
    ("protected", "missing_permission"),
    ("shared_branch", "missing_permission"),
    ("shared", "missing_permission"),
];
const MATRIX: [(&str, [Checks; 3]); 5] = [
    ("authorized", [FULL; 3]),
    ("retained", [FULL; 3]),
    ("revoked", [FULL, FULL, REVOKED]),
    ("subtree", [SUBTREE; 3]),
    ("blind_helper", [BLIND; 3]),
];

fn members(metric: &Metric) -> Result<usize, Error> {
    match metric.arm {
        Some("3_to_2") => Ok(3),
        Some("1000_to_999") => Ok(1_000),
        _ => Err("unregistered membership change".into()),
    }
}

fn profile(name: &str) -> Result<&'static str, Error> {
    Ok(match name {
        "direct" => include_str!("../../../../../../scenarios/profiles/direct.json"),
        "tor" => include_str!("../../../../../../scenarios/profiles/tor.json"),
        "dual" => include_str!("../../../../../../scenarios/profiles/dual.json"),
        _ => return Err("unregistered access profile".into()),
    })
}

pub(super) fn plan(suite: Suite) -> Result<Plan, Error> {
    let inputs = suite.inputs();
    let seeds = inputs.default_seeds();
    let arm = match suite {
        Suite::PrSmoke => "3_to_2",
        Suite::Nightly => "1000_to_999",
    };
    let checks = MATRIX
        .iter()
        .flat_map(|(_, phases)| phases)
        .map(|p| p.len() as u64)
        .sum();
    let mut metrics = Vec::new();
    for &name in inputs.required_profiles() {
        metrics.push(Metric {
            dimension: "attack_survival",
            name: "retained_read_success",
            source: Source::Simulated(name),
            cohort: None,
            arm: Some(arm),
            definition_id: "access.retained_read_success.v1",
            definition: "Verified offline paths divided by all entitled attempts",
            population: "authorized, retained, revoked and delegated readers",
            window: "before edit, prior and current editions after edit",
            exclusions: Some("required denials and separate cold-open controls"),
            unit: MetricUnit::Rate,
            direction: MetricDirection::HigherIsBetter,
            percentile: None,
            min_abs: None,
            min_rel: None,
            schedule: Schedule::Due { checks },
            trial_ids: &[],
            profile_sha256: sha256_hex(profile(name)?.as_bytes()),
            rebaseline_id: ID,
            amendment: Some("adr-0034"),
            baseline_ref: None,
            limits: None,
        });
    }
    metrics.push(Metric {
        source: Source::Physical("private_cli"),
        arm: None,
        schedule: Schedule::Unsupported("draft_grants_only_no_durable_private_cli"),
        profile_sha256: sha256_hex(b"private_cli"),
        ..metrics[0].clone()
    });
    let fixture = sha256_hex(include_bytes!("fixture.rs"));
    let delivery = sha256_hex(include_bytes!("network.rs"));
    let schedule = sha256_hex(format!("{arm}:{seeds:?}:{PHASES:?}:{MATRIX:?}").as_bytes());
    Ok(Plan {
        id: ID,
        family: "retained-access",
        owner: "simulation",
        task: "forward-revocation-v1",
        suite,
        seed_set: inputs.default_seed_set_id(),
        seeds,
        simulator: SIMULATOR_VERSION,
        workload_sha256: digest(&object([
            ("fixture", Json::string(&fixture)),
            ("delivery", Json::string(&delivery)),
            ("schedule", Json::string(&schedule)),
        ]))?,
        inputs: [
            ("fixture", fixture),
            ("delivery", delivery),
            ("schedule", schedule),
        ]
        .into(),
        metrics,
        observe,
    })
}

struct Attempts {
    roles: Json,
    checked: u64,
    eligible: u64,
    verified: u64,
}

fn recount(probes: &Json) -> Result<Attempts, Error> {
    let phases = require_object(probes, "probes")?;
    if phases.len() != PHASES.len() {
        return Err(GAP.into());
    }
    let mut roles = BTreeMap::new();
    let (mut checked, mut eligible, mut verified) = (0, 0, 0);
    for (role, schedule) in MATRIX {
        let (mut allowed, mut reads, mut denied, mut leaks) = (0, 0, 0, 0);
        for (phase, expected) in PHASES.into_iter().zip(schedule) {
            let group = require_object(phases.get(phase).ok_or(GAP)?, phase)?;
            let answers = require_object(group.get(role).ok_or(GAP)?, role)?;
            if group.len() != MATRIX.len() || answers.len() != expected.len() {
                return Err(GAP.into());
            }
            for &(path, required) in expected {
                let actual = require_str(answers, path, role)?;
                match (required, actual) {
                    ("verified", "verified") => {
                        allowed += 1;
                        reads += 1;
                    }
                    ("verified", "missing_permission" | "wrong_key" | "unavailable") => {
                        allowed += 1
                    }
                    (_, "verified") => {
                        denied += 1;
                        leaks += 1;
                    }
                    _ if actual == required => denied += 1,
                    _ => {
                        return Err(format!(
                            "[INVARIANT_FAIL] unexpected {role} {phase} {path} result"
                        )
                        .into());
                    }
                }
            }
        }
        if leaks != 0 {
            return Err(
                format!("[INVARIANT_FAIL] {role}: {leaks} unauthorized decryptions").into(),
            );
        }
        checked += allowed + denied;
        eligible += allowed;
        verified += reads;
        roles.insert(
            role.into(),
            object([
                ("authorized_attempts", Json::uint(allowed)),
                ("verified_reads", Json::uint(reads)),
                ("failed_authorized_reads", Json::uint(allowed - reads)),
                ("unauthorized_attempts", Json::uint(denied)),
                ("unauthorized_decrypt_count", Json::uint(leaks)),
            ]),
        );
    }
    Ok(Attempts {
        roles: Json::Object(roles),
        checked,
        eligible,
        verified,
    })
}

pub(super) fn observe(metric: &Metric, seed: u64, control: bool) -> Result<Json, Error> {
    let Source::Simulated(name) = metric.source else {
        return Err("access checks require simulation".into());
    };
    if control {
        return Err("no synthetic control for retained access".into());
    }
    let run = network::run(seed, profile(name)?, members(metric)?)?;
    Ok(object([
        ("attempts_by_role", recount(&run.probes)?.roles),
        ("probes", run.probes),
        ("costs", run.costs),
        ("audit", run.audit),
        ("trace_fingerprint", Json::string(run.trace)),
    ]))
}

/// The reader never runs a simulation. Verify the registered coverage and
/// reconcile the two copies, the two cold opens and the local-only window.
pub(super) fn measure(metric: &Metric, evidence: &Json) -> Result<Json, Error> {
    let data = require_object(evidence, ID)?;
    reject_unknown_keys(
        data,
        ID,
        &[
            "attempts_by_role",
            "probes",
            "costs",
            "audit",
            "trace_fingerprint",
        ],
    )?;
    let attempts = recount(require_field(data, "probes", ID)?)?;
    if require_field(data, "attempts_by_role", ID)? != &attempts.roles {
        return Err("access attempt counts disagree with observed paths".into());
    }
    let initial = members(metric)? as u64;
    let requests = check_costs(require_field(data, "costs", ID)?, initial)?;
    let audit = require_object(require_field(data, "audit", ID)?, "audit")?;
    // Six original encrypted objects, four replacements and two public envelopes.
    let required = [
        ("corrupt_checks", 1),
        ("corrupt_accepted_count", 0),
        ("downgrade_checks", 1),
        ("downgrade_accepted_count", 0),
        ("clear_key_disclosures", 0),
        ("keys_checked", initial + 10),
        ("objects_checked", 12),
        ("requests_checked", requests),
        ("storage_budget_violations", 0),
        ("pinned_eviction_count", 0),
    ];
    if audit.len() != required.len() {
        return Err(GAP.into());
    }
    for (field, expected) in required {
        if require_u64(audit, field, "audit")? != expected {
            return Err(format!("[INVARIANT_FAIL] access audit: {field}").into());
        }
    }
    Ok(object([
        (
            "raw",
            Json::Array(vec![
                Json::uint(attempts.verified),
                Json::uint(attempts.eligible),
            ]),
        ),
        ("checked", Json::uint(attempts.checked)),
        ("eligible", Json::uint(attempts.eligible)),
        ("completed", Json::uint(attempts.verified)),
        (
            "trace_fingerprint",
            Json::string(require_sha256_hex(data, "trace_fingerprint", ID)?),
        ),
        (
            "safety",
            object([
                (
                    "corrupt_accepted_count",
                    audit["corrupt_accepted_count"].clone(),
                ),
                (
                    "storage_budget_violations",
                    audit["storage_budget_violations"].clone(),
                ),
                (
                    "pinned_eviction_count",
                    audit["pinned_eviction_count"].clone(),
                ),
                ("rule_violations", Json::uint(0)),
            ]),
        ),
    ]))
}

fn check_costs(costs: &Json, initial: u64) -> Result<u64, Error> {
    let data = require_object(costs, "costs")?;
    let get = |name| require_u64(data, name, "costs");
    let copy = |name: &str, readers: u64, calls: u64| -> Result<_, Error> {
        let row = require_object(require_field(data, name, "costs")?, name)?;
        let n = |key| require_u64(row, key, name);
        let dag = n("dag_bytes_written")?;
        let commit = n("commit_bytes_written")?;
        let envelope = n("envelope_bytes_written")?;
        if [dag, commit, envelope]
            .iter()
            .any(|&v| v == 0 || v > network::BUDGET)
        {
            return Err("invalid retained object sizes".into());
        }
        let body = dag + commit;
        if row.len() != 7
            || n("recipients")? != readers
            || n("copy_requests")? != calls
            || n("envelope_bytes_sent")? != 2 * envelope
            || n("copy_response_bytes")? != 2 * (body + envelope)
        {
            return Err("[INVARIANT_FAIL] incomplete retained copy".into());
        }
        Ok((body, envelope))
    };
    // The helper and reader each fetch seven objects, then just five new ones.
    let (original, first_envelope) = copy("initial", initial, 2 * 7)?;
    let (edit, envelope) = copy("update", initial - 1, 2 * 5)?;
    let control = get("control_open_requests")?;
    let wrapped = get("envelope_open_requests")?;
    let requests = 2 * (7 + 5) + 4 + 5;
    let copies = 2 * (original + first_envelope + edit + envelope);
    // GetObject sends a version and 35-byte draft CID. The cold control
    // fetches the commit and changed path; the wrapped open also fetches E2.
    if data.len() != 11
        || control != 4
        || wrapped != 5
        || get("incremental_round_trips")? != wrapped - control
        || get("retained_read_requests")? != 0
        || get("edit_bytes_written")? != edit
        || get("edit_bytes_sent")? != 2 * edit
        || get("peer_requests")? != requests
        || get("response_bytes")? != copies + 2 * edit + envelope
        || get("request_bytes")? != 36 * requests
    {
        return Err("[INVARIANT_FAIL] inconsistent access traffic".into());
    }
    Ok(requests)
}

#[test]
fn retained_access_detects_a_clear_key_inside_an_opaque_payload() {
    let key = collective_object::ObjectKey::from_array([7; 32]);
    let markers = std::collections::BTreeSet::from([key.as_bytes()]);
    let mut payload = vec![0; 17];
    payload.extend_from_slice(key.as_bytes());
    assert!(network::disclosed(&payload, &markers));
    payload.pop();
    assert!(!network::disclosed(&payload, &markers));
}
