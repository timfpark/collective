//! Generated public DAGs. Freeze the roster, outages and offered reads before
//! resolving a transport; only the ordinary runner talks to hosts.

use collective_transport::ReachabilityMode;

use super::{Error, Json, object, profile};
use crate::config::{LinkProfileConfig, ProfileTransportMode, ScenarioManifest};

pub(super) const SMALL: &str = "skewed-demand";
pub(super) const MIXED: &str = "mixed-capacity";
pub(super) const COHORTS: [&str; 5] = ["broadband", "fiber", "mobile", "nat_broadband", "tor_only"];

pub(super) fn links(name: &str) -> Result<LinkProfileConfig, Error> {
    let mut links = LinkProfileConfig::parse_str(profile(name)?)?;
    // Tor-only homes have the same physical broadband line in every run.
    // On a direct network they have neither a listener nor a compatible
    // outbound route. Never make them direct peers to fill a missing class.
    let line = if name == "dual" { "tor" } else { "broadband" };
    let mut tor = *links
        .cohorts
        .get(line)
        .ok_or("missing Tor-only access line")?;
    if name == "direct" {
        tor.transport_mode = Some(ProfileTransportMode::Tor);
        tor.reachability = Some(ReachabilityMode::NatRestricted);
    }
    links.cohorts.insert("tor_only".into(), tor);
    Ok(links)
}

pub(super) fn manifest(arm: &str) -> Result<(ScenarioManifest, String), Error> {
    let mixed = match arm {
        SMALL => false,
        MIXED => true,
        _ => return Err("unknown fairness workload".into()),
    };
    let mut roster = Vec::new();
    let slot = |cohort, budget| {
        object([
            ("cohort", Json::string(cohort)),
            ("count", Json::uint(1)),
            ("storage_budget_bytes", Json::uint(budget)),
        ])
    };
    for _ in 0..if mixed { 3 } else { 1 } {
        for cohort in COHORTS {
            let budget = match cohort {
                "fiber" => 16 << 20,
                "mobile" => 512 << 10,
                _ => 2 << 20,
            };
            roster.push(slot(cohort, budget));
        }
    }
    let sleeper = roster.len() as u64;
    roster.push(slot("broadband", 2 << 20));
    let reader = sleeper + 1;
    for cohort in ["broadband", "mobile", "fiber", "tor_only"] {
        roster.push(slot(cohort, 0));
    }

    let outage = |host, sleep, wake| {
        object([
            ("hosts", Json::Array(vec![Json::uint(host)])),
            ("sleep_at_ms", Json::uint(sleep)),
            ("wake_at_ms", Json::uint(wake)),
        ])
    };
    let outages = vec![
        outage(sleeper, 5_000, 140_000),
        outage(2, 30_000, 135_000),
        outage(0, 40_000, 70_000),
        outage(reader + 1, 73_000, 78_000),
        outage(0, 90_000, 130_000),
    ];
    // The small flash crowd straddles the first measured minute. Keep the
    // sleeping reader's attempts in the same list as all the others.
    let waves: &[u64] = if mixed {
        &[30_000, 75_000, 110_000]
    } else {
        &[75_000]
    };
    let mut requests = Vec::new();
    for &start in waves {
        for i in 0..16 {
            requests.push(object([
                ("at_ms", Json::uint(start + i * 500)),
                ("reader_host", Json::uint(reader + i % 4)),
                (
                    "leaf_index",
                    Json::uint(if mixed { i / 4 % 2 } else { u64::from(i == 0) }),
                ),
            ]));
        }
    }
    let replicas = if mixed { 1..5 } else { 1..2 };
    let manifest = object([
        ("schema_version", Json::uint(1)),
        ("name", Json::string(arm)),
        ("max_steps", Json::uint(500_000)),
        (
            "windows",
            object([
                ("warmup_ms", Json::uint(20_000)),
                ("measurement_ms", Json::uint(120_000)),
                ("read_timeout_ms", Json::uint(20_000)),
            ]),
        ),
        (
            "hosts",
            object([
                ("count", Json::uint(roster.len() as u64)),
                ("cohorts", Json::Array(roster)),
                ("storage_budget_bytes", Json::uint(0)),
                (
                    "peer_order",
                    Json::string(if mixed {
                        "seeded_shuffle"
                    } else {
                        "configured"
                    }),
                ),
                ("request_timeout_ms", Json::uint(3_000)),
                ("max_retries_per_peer", Json::uint(1)),
            ]),
        ),
        (
            "dag",
            object([
                ("depth", Json::uint(1)),
                ("fan_out", Json::uint(2)),
                (
                    "leaf_bytes",
                    Json::uint(if mixed { 128 << 10 } else { 32 << 10 }),
                ),
                (
                    "initial_replica_hosts",
                    Json::Array(replicas.map(Json::uint).collect()),
                ),
            ]),
        ),
        (
            "replication",
            object([
                ("k_target", Json::uint(if mixed { 3 } else { 2 })),
                (
                    "participating_hosts",
                    Json::Array((0..reader).map(Json::uint).collect()),
                ),
                ("initial_jitter_max_ms", Json::uint(1_000)),
                ("reconcile_interval_ms", Json::uint(80_000)),
                ("announce_initial_roots", Json::Bool(mixed)),
                ("discover_roots_from_peers", Json::Bool(false)),
            ]),
        ),
        ("sleep_outages", Json::Array(outages)),
        ("workload", object([("requests", Json::Array(requests))])),
    ]);
    let text = manifest.to_canonical_compact()?;
    Ok((
        ScenarioManifest::parse_str(&text)?,
        crate::config::sha256_hex(text.as_bytes()),
    ))
}
