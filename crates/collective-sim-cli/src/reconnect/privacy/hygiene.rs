//! D7 protocol hygiene for two existing mixed-profile cases, not a new
//! workload. Only combine reconciled observations from the same seed.

use std::collections::{BTreeMap, BTreeSet};

use collective_sim::ScopedFrameKind;
use collective_transport::ContactScope;

use super::{
    Activity, COVERAGE, Check, Coverage, DIRECT, Error, Evidence, IDENTITY, ISOLATION, Json, KEY,
    PRIVATE, Rules, object,
};

const COUNTERS: [(&str, &str); 5] = [
    (PRIVATE, "private_membership_checks"),
    (IDENTITY, "dial_windows"),
    (KEY, "key_or_pin_frames"),
    (ISOLATION, "transfers"),
    (DIRECT, "tor_only_dials"),
];

#[derive(Default, PartialEq, Eq)]
struct Counter {
    checked: u64,
    violations: u64,
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Checks(BTreeMap<&'static str, Counter>);

impl Checks {
    pub(super) fn require(&mut self, name: &'static str, valid: bool) -> Check {
        let counter = self.0.entry(name).or_default();
        counter.checked += 1;
        if !valid {
            counter.violations += 1;
            return Err(name);
        }
        Ok(())
    }

    /// Match each rule's inspected population to the independent simulator
    /// capture, not just a nonzero total across all the rules.
    pub(super) fn reconcile(&self, evidence: &Evidence, shared: bool) -> Check {
        let capture = &evidence.capture;
        let mut members = capture
            .listeners
            .iter()
            .filter(|(_, t)| matches!(t.server.scope, ContactScope::Private(_)))
            .count();
        let mut tor_dials = 0;
        let mut transfers = evidence.attempts.len();
        for lookup in &capture.lookups {
            let scope = lookup.target.server.scope;
            let resolved = usize::from(lookup.resolved.is_some());
            if matches!(scope, ContactScope::Private(_)) {
                members += 1 + resolved;
            }
            tor_dials += usize::from(scope != ContactScope::PublicDirect);
            transfers += resolved;
        }
        let frames = capture
            .frames
            .iter()
            .filter(|f| {
                shared || matches!(f.kind, ScopedFrameKind::Request | ScopedFrameKind::Reply)
            })
            .count();
        for (name, expected) in [
            (PRIVATE, members),
            (IDENTITY, capture.lookups.len()),
            (KEY, frames),
            (ISOLATION, transfers),
            (DIRECT, tor_dials),
        ] {
            let checked = self.0.get(name).map(|c| c.checked);
            if checked != (expected > 0).then_some(expected as u64) {
                return Err(COVERAGE);
            }
        }
        Ok(())
    }

    pub(super) fn count(&self, name: &str) -> Json {
        Json::opt_uint(self.0.get(name).map(|c| c.violations))
    }

    pub(super) fn coverage(&self) -> Json {
        Json::Object(
            COUNTERS
                .map(|(name, unit)| {
                    (
                        unit.into(),
                        Json::opt_uint(self.0.get(name).map(|c| c.checked)),
                    )
                })
                .into(),
        )
    }

    fn combined(&self, other: &Self) -> Result<Json, Error> {
        let mut invariants = BTreeMap::new();
        for (name, unit) in COUNTERS {
            let a = self.0.get(name).ok_or(COVERAGE)?;
            let b = other.0.get(name).ok_or(COVERAGE)?;
            let violations = a.violations + b.violations;
            if violations != 0 {
                return Err(name.into());
            }
            invariants.insert(
                name.into(),
                object([
                    ("violations", Json::uint(violations)),
                    (unit, Json::uint(a.checked + b.checked)),
                ]),
            );
        }
        Ok(Json::Object(invariants))
    }
}

/// Count switches only between verified reads by the same client host.
/// Each read window has already been matched to a request and a stream.
pub(super) fn fixture(rules: &Rules, roles: &Coverage, moved: &Coverage) -> Result<Json, Error> {
    for case in [roles, moved] {
        if case.emitted == 0 || case.inspected != case.emitted || case.closed != case.dials {
            return Err(COVERAGE.into());
        }
    }
    let mut readers = BTreeMap::new();
    let mut scopes = BTreeSet::new();
    let mut editions = BTreeSet::new();
    let mut switches = 0;
    let mut reads = 0;
    for window in &rules.windows {
        if let Activity::Read(data) = &window.activity {
            if !rules.editions.contains(data) {
                return Err(format!("{COVERAGE}: missing edition markers").into());
            }
            scopes.insert(data.scope);
            editions.insert(&data.entry);
            reads += 1;
            if let Some(previous) = readers.insert(window.from, data.scope) {
                switches += usize::from(previous != data.scope);
            }
        }
    }
    let keys = rules
        .keys
        .iter()
        .map(|k| k.as_bytes())
        .collect::<BTreeSet<_>>();
    // One plaintext tree, two keyed public trees and two private trees.
    // Each keyed tree has a root and a child key; each private one also has a recipient.
    if !scopes.remove(&ContactScope::PublicDirect)
        || !scopes.remove(&ContactScope::PublicTorOnly)
        || scopes.len() != 2
        || scopes.iter().any(|s| {
            rules
                .members
                .get(s)
                .is_none_or(|pool| pool.len() >= roles.hosts)
        })
        || editions.len() != 5
        || keys.len() != 10
        || switches == 0
        || roles.publications < 2
        || roles.visible_links == 0
        || roles.reused_streams != reads
        || roles.chunks == 0
        || roles.circuit_reuses == 0
    {
        return Err(format!("{COVERAGE}: shared_roles").into());
    }
    if moved.established >= moved.dials
        || moved.dropped_requests != 1
        || moved.retries != 1
        || moved.connection_reuses == 0
        || moved.sent <= moved.received
    {
        return Err(format!("{COVERAGE}: move/scoped_updates").into());
    }
    let n = |v: usize| Json::uint(v as u64);
    Ok(object([
        ("fixture_id", Json::string("scoped_sessions")),
        ("version", Json::uint(1)),
        (
            "case_ids",
            Json::Array(
                ["shared_roles", "move/scoped_updates"]
                    .map(Json::string)
                    .into(),
            ),
        ),
        ("invariants", roles.checks.combined(&moved.checks)?),
        ("emitted_events", n(roles.emitted + moved.emitted)),
        ("inspected_events", n(roles.inspected + moved.inspected)),
        ("closed_sessions", n(roles.closed + moved.closed)),
        ("connections", n(roles.established + moved.established)),
        (
            "connection_reuses",
            n(roles.connection_reuses + moved.connection_reuses),
        ),
        ("failed_dials", n(moved.dials - moved.established)),
        ("dropped_requests", n(moved.dropped_requests)),
        ("retries", n(moved.retries)),
        ("publication_windows", n(roles.publications)),
        ("circuits", n(roles.circuits + moved.circuits)),
        (
            "circuit_reuses",
            n(roles.circuit_reuses + moved.circuit_reuses),
        ),
        ("reused_streams", n(roles.reused_streams)),
        ("chunks", n(roles.chunks)),
        ("visible_links", n(roles.visible_links)),
        ("key_markers", n(keys.len())),
        ("private_pools", n(scopes.len())),
        ("scope_switches", n(switches)),
    ]))
}
