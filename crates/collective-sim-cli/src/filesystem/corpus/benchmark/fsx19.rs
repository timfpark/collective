//! Matched local observations, not an FSX-18 rerun or a hardware verdict.
//! Pin the Full policy but use the original local fixture's Smoke seed labels.

mod resources;

use super::super::gate::observations::{field, number, text};
use super::super::{build_fingerprint, gate};
use super::{
    Benchmark, Error, Json, Links, Profile, SIMULATOR_VERSION, cancel, cold, combined, disk, hash,
    object,
};
use crate::evidence::code_revision;

pub(super) const REPEATS: usize = 5;
const FIXTURE: &str = "36b367e5c28e3e14988faad8cfece3e0bc78ce87fb5fcebb2f60abbfedabf803";
const POLICY: &str = "12151c1e1d4650956fffc0c697ff3602d275d3c5e37230751d485fc76b908bd1";
const ORIGINAL: [(usize, &str); 4] = [
    (14, "complete_listing"),
    (16, "path_hit"),
    (18, "random_range"),
    (98, "sequential_read"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    DryRun,
    Measure,
}

struct Reference {
    profile: Profile,
    control: &'static str,
    history: &'static str,
    sequential_lookups: usize,
}

impl Reference {
    fn for_layout(layout: &str) -> Result<Self, Error> {
        Ok(match layout {
            "flat" => Self {
                profile: Profile::Flat,
                control: "6a6b2fec6d50f06944604e57bf109302bbb22e8de19d73d58a6dc00a501175d3",
                history: "1f62f3852f799837d308ad57e3f3997c534681ca2162b46c539cf032a6007a55",
                sequential_lookups: 12,
            },
            "ordered" => Self {
                profile: combined::REFERENCE,
                control: "6cd91586392a8ae512d4a625531b502ea0e6ff67cea779db1f05057c15b25bbd",
                history: "4a1a96545764c28c99050adcc4ea75c30af96f6f231a9cbc0bd845cce885c007",
                sequential_lookups: 37,
            },
            "adaptive" => Self {
                profile: combined::ADAPTIVE,
                control: "fadea194a64ba802e57f0d0d6f1f00b680b20bdc943279bd2728b6ab575a3f73",
                history: "4a511c4b2f091e5e740d33562354d068f603515ccddb9e4fe97b6f82948b03a0",
                sequential_lookups: 33,
            },
            _ => return Err("not an FSX-19 layout".into()),
        })
    }

    fn verify(&self, profile: Profile, report: &Json, digest: &str) -> Result<String, Error> {
        let history = hash(field(report, "comparisons")?)?;
        if profile != self.profile
            || text(report, "policy")? != profile.id()
            || history != self.history
            || digest != self.control
        {
            return Err("FSX-18 combined policy, history or control mismatch".into());
        }
        Ok(history)
    }
}

pub(super) fn check_fixture(fingerprint: &str) -> Result<(), Error> {
    if fingerprint != FIXTURE {
        return Err("FSX-18 combined fixture mismatch".into());
    }
    Ok(())
}

fn check_inputs(links: &Links) -> Result<(), Error> {
    let profiles = links.hashes();
    if SIMULATOR_VERSION != "0.1.0"
        || hash(&gate::adaptive::policy(false)?)? != POLICY
        || text(&profiles, "direct")?
            != "f2574ac3d27e3ba23e05257770993d44f41cd4f70b9cec1fb7cc8cfa66a16c46"
        || text(&profiles, "tor")?
            != "b8a3115014ba11d38ec817964fbb34531ec72bb222aaa9b026783ff2c831b63b"
    {
        return Err("FSX-18 simulator, policy or profile mismatch".into());
    }
    Ok(())
}

pub(super) struct Plan {
    revision: String,
    build: Json,
    reference: Reference,
    resources: resources::Resources,
    method: cold::Method,
}

impl Plan {
    pub(super) fn prepare(mode: Mode, args: &Benchmark, links: &Links) -> Result<Self, Error> {
        if mode == Mode::Measure && cfg!(debug_assertions) {
            return Err("FSX-19 measurements require a release build".into());
        }
        check_inputs(links)?;
        let reference = Reference::for_layout(&args.layout)?;
        let method = cold::native()?;
        let resources = resources::inspect(args.output.as_deref())?;
        resources.check()?;
        method.check_counter()?;
        Ok(Self {
            revision: code_revision(mode == Mode::Measure)?,
            build: build_fingerprint()?,
            reference,
            resources,
            method,
        })
    }

    pub(super) fn check_control(
        &self,
        profile: Profile,
        report: &Json,
        digest: &str,
    ) -> Result<String, Error> {
        self.reference.verify(profile, report, digest)
    }

    pub(super) fn check_revision(&self) -> Result<(), Error> {
        if code_revision(true)? != self.revision {
            return Err("code revision changed during FSX-19".into());
        }
        check_inputs(&Links::load()?)
    }

    pub(super) fn json(&self) -> Json {
        object([
            ("kind", Json::string("fsx19_preflight")),
            ("code_revision", Json::string(&self.revision)),
            ("build", self.build.clone()),
            ("expected_policy", Json::string(self.reference.profile.id())),
            ("fsx18_policy_sha256", Json::string(POLICY)),
            ("expected_fixture_sha256", Json::string(FIXTURE)),
            (
                "expected_control_sha256",
                Json::string(self.reference.control),
            ),
            (
                "expected_history_sha256",
                Json::string(self.reference.history),
            ),
            ("resources", self.resources.json()),
            ("cache_control", Json::string(self.method.control)),
            ("physical_bytes_counter", Json::string(self.method.counter)),
            ("warmups", Json::uint(1)),
            ("repeats", Json::uint(REPEATS as u64)),
            ("hardware_qualification", Json::Bool(false)),
        ])
    }

    /// Derive both buffered and additional cold costs from the verified
    /// paths, not nominal part sizes or the simulation's network call count.
    pub(super) fn measure(
        &self,
        requests: &[Json],
        proxies: &disk::Proxies,
        input: u64,
    ) -> Result<Json, Error> {
        let shapes = proxies.shapes();
        let mut selected = Vec::new();
        for (target, operation) in ORIGINAL {
            let row = requests.get(target).ok_or("missing FSX-19 target")?;
            if number(row, "target_index")? != target as u64
                || text(row, "checkpoint")? != "original"
                || text(row, "operation")? != operation
                || field(row, "verified")? != &Json::Bool(true)
            {
                return Err("unmatched FSX-19 request".into());
            }
            let index = number(field(row, "costs")?, "lookup_proxy")?;
            let sizes = shapes
                .get(usize::try_from(index)?)
                .ok_or("missing FSX-19 proxy")?;
            if operation == "sequential_read" && sizes.len() != self.reference.sequential_lookups {
                return Err("FSX-18 sequential lookup count mismatch".into());
            }
            selected.push((target, operation, index, sizes));
        }
        let page = self.resources.page;
        let writes =
            resources::budget(input, shapes, selected.iter().map(|s| s.3.as_slice()), page)?;
        let mut probes = Vec::new();
        for (target, operation, index, sizes) in selected {
            cancel::check()?;
            let probe = self
                .method
                .probe(&std::env::temp_dir(), sizes, page, REPEATS)?;
            let status = text(&probe, "status")?;
            eprintln!("FSX-19 synthetic {operation}: {status} (not hardware qualification)");
            probes.push(object([
                ("target_index", Json::uint(target as u64)),
                ("operation", Json::string(operation)),
                ("lookup_proxy", Json::uint(index)),
                ("storage", probe),
            ]));
        }
        Ok(object([
            ("preflight", self.json()),
            ("planned_write_bytes", Json::uint(writes)),
            ("probes", Json::Array(probes)),
        ]))
    }
}

#[cfg(test)]
mod tests;
