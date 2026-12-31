//! Only complete replay-checked slots become visible. The small ordered
//! manifest freezes their exact bytes, not just the endpoints we score.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

use tempfile::Builder;

use super::super::{MAX_RAW_BYTES, MAX_RECORD_BYTES, verify_freeze};
use super::observe::Samples;
use super::{
    BTreeMap, BTreeSet, Batch, Error, Json, Links, PROFILES, Protected, Slot, SuiteTier, field,
    fresh, hash, list, number, object, producer, seed_list, sha256_hex, text, trials,
};

type Producer<'a> = dyn FnMut(Slot) -> Result<Json, Error> + 'a;

pub(super) struct Archive<'a> {
    dir: &'a Path,
    plan_sha256: String,
    pub extra: Vec<u64>,
    pub ordinary: Json,
}

pub(super) struct Evidence {
    pub tier: &'static str,
    pub seeds: Vec<u64>,
    pub networks: BTreeMap<&'static str, Samples>,
    pub digest: String,
    pub slots: BTreeMap<String, String>,
}

impl Batch<'_> {
    fn folder(self) -> &'static str {
        match self {
            Self::Smoke => "smoke",
            Self::Full => "full",
            Self::Locked => "locked",
            Self::Unseen(_) => "unseen",
        }
    }

    fn slots(self) -> impl Iterator<Item = Slot> {
        trials(self == Self::Smoke).flat_map(move |trial| {
            self.selected(trial).iter().flat_map(move |&seed| {
                PROFILES.map(|(profile, _)| Slot {
                    trial,
                    profile,
                    seed,
                })
            })
        })
    }
}

impl Slot {
    fn file(self) -> String {
        format!("{}-{}-{}.json", self.trial.name(), self.profile, self.seed)
    }
}

pub(in crate::filesystem::corpus) fn read(path: &Path, limit: u64) -> Result<String, Error> {
    let mut bytes = String::new();
    File::open(path)
        .and_then(|f| f.take(limit + 1).read_to_string(&mut bytes))
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    if bytes.len() as u64 > limit {
        return Err(format!("oversize evidence: {}", path.display()).into());
    }
    Ok(bytes)
}

pub(in crate::filesystem::corpus) fn publish(path: &Path, bytes: &str) -> Result<(), Error> {
    let mut temp = Builder::new()
        .prefix(".fsx18-")
        .suffix(".partial")
        .tempfile_in(path.parent().ok_or("missing evidence directory")?)?;
    temp.write_all(bytes.as_bytes())?;
    temp.persist_noclobber(path)
        .map_err(|e| format!("cannot publish {}: {}", path.display(), e.error))?;
    Ok(())
}

pub(in crate::filesystem::corpus) fn require(
    path: &Path,
    expected: &str,
    create: bool,
) -> Result<(), Error> {
    if create && !path.try_exists()? {
        publish(path, expected)
    } else if read(path, MAX_RECORD_BYTES)? == expected {
        Ok(())
    } else {
        Err(format!("stale, damaged or mixed-build evidence: {}", path.display()).into())
    }
}

pub(in crate::filesystem::corpus) fn inventory(
    dir: &Path,
    expected: &BTreeSet<String>,
    create: bool,
) -> Result<(), Error> {
    if create {
        fs::create_dir_all(dir)?;
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or("non-UTF8 evidence filename")?;
        if !(entry.file_type()?.is_file()
            && (expected.contains(name)
                || name.starts_with(".fsx18-") && name.ends_with(".partial")))
        {
            return Err(format!("unexpected filesystem evidence: {name}").into());
        }
    }
    Ok(())
}

pub(in crate::filesystem::corpus) fn encode(key: Json, report: Json) -> Result<String, Error> {
    let payload = object([("key", key), ("report", report)]);
    let encoded = object([
        ("sha256", Json::string(hash(&payload)?)),
        ("payload", payload),
    ])
    .to_canonical_compact()?;
    if encoded.len() > MAX_RAW_BYTES {
        return Err("filesystem slot exceeds raw report limit".into());
    }
    Ok(encoded)
}

pub(in crate::filesystem::corpus) fn decode<'a>(
    bytes: &str,
    saved: &'a Json,
    key: &Json,
) -> Result<&'a Json, Error> {
    let payload = field(saved, "payload")?;
    if field(payload, "key")? != key
        || text(saved, "sha256")? != hash(payload)?
        || saved.to_canonical_compact()? != bytes
    {
        return Err("stale, damaged or mixed-build filesystem slot".into());
    }
    field(payload, "report")
}

impl<'a> Archive<'a> {
    pub fn open(dir: &'a Path, plan: &Json, create: bool) -> Result<Self, Error> {
        let path = dir.join("plan.json");
        if create {
            fs::create_dir_all(dir)?;
            if !path.try_exists()? {
                inventory(dir, &BTreeSet::new(), false)?;
            }
        }
        require(&path, &plan.to_canonical_pretty()?, create)?;
        Ok(Self {
            dir,
            plan_sha256: hash(plan)?,
            extra: Vec::new(),
            ordinary: Json::Null,
        })
    }

    pub fn collect(
        &self,
        batch: Batch<'_>,
        links: &Links,
        check: &dyn Fn() -> Result<(), Error>,
    ) -> Result<(), Error> {
        let evidence = self.scan(batch, links, Some(&mut producer(batch, links)), check)?;
        println!(
            "FSX-18 {}: {} completed slots, manifest {}",
            evidence.tier,
            evidence.slots.len(),
            evidence.digest
        );
        Ok(())
    }

    pub fn load(&self, batch: Batch<'_>, links: &Links) -> Result<Evidence, Error> {
        self.scan(batch, links, None, &|| Ok(()))
    }

    fn key(&self, batch: Batch<'_>, slot: Slot) -> Json {
        object([
            ("plan_sha256", Json::string(&self.plan_sha256)),
            ("seed_set_id", Json::string(batch.id())),
            ("slot", Json::string(slot.file())),
        ])
    }

    fn scan(
        &self,
        batch: Batch<'_>,
        links: &Links,
        mut generate: Option<&mut Producer<'_>>,
        check: &dyn Fn() -> Result<(), Error>,
    ) -> Result<Evidence, Error> {
        let dir = self.dir.join(batch.folder());
        let manifest = dir.join("manifest.json");
        let filling = generate.is_some() && !manifest.try_exists()?;
        let mut names: BTreeSet<_> = batch.slots().map(Slot::file).collect();
        names.insert("manifest.json".into());
        inventory(&dir, &names, filling)?;
        if !filling && !manifest.try_exists()? {
            return Err(format!("unsealed {} evidence", batch.folder()).into());
        }
        let mut slots = BTreeMap::new();
        let mut networks = BTreeMap::<_, Samples>::new();
        let mut fixtures = BTreeMap::new();
        for slot in batch.slots() {
            let name = slot.file();
            let path = dir.join(&name);
            let key = self.key(batch, slot);
            let mut observe = |report: &Json| {
                networks
                    .entry(slot.profile)
                    .or_default()
                    .record(batch, slot, links, report)
                    .map_err(|e| format!("{name}: {e}"))
            };
            let (bytes, fixture) = if path.try_exists()? {
                let bytes = read(&path, MAX_RAW_BYTES as u64)?;
                let saved = Json::parse(&bytes)?;
                let raw = decode(&bytes, &saved, &key).map_err(|e| format!("{name}: {e}"))?;
                let fixture = observe(raw)?;
                (bytes, fixture)
            } else if filling && let Some(generate) = &mut generate {
                let raw = generate(slot).map_err(|e| format!("{name}: {e}"))?;
                let fixture = observe(&raw)?;
                let bytes = encode(key, raw)?;
                publish(&path, &bytes)?;
                println!("Collected {}/{name}", batch.folder());
                (bytes, fixture)
            } else {
                return Err(format!("incomplete filesystem evidence: missing {name}").into());
            };
            let draw = batch.draw(slot.trial, slot.seed)?;
            if fixtures
                .insert((slot.trial.name(), draw.data), fixture.clone())
                .is_some_and(|previous| previous != fixture)
            {
                return Err(format!("unmatched fixture or control history at {name}").into());
            }
            slots.insert(name, sha256_hex(bytes.as_bytes()));
        }
        let seal = object([
            ("plan_sha256", Json::string(&self.plan_sha256)),
            ("seed_set_id", Json::string(batch.id())),
            ("seeds", seed_list(batch.seeds())),
            (
                "slots",
                Json::Object(
                    slots
                        .iter()
                        .map(|(k, v)| (k.clone(), Json::string(v)))
                        .collect(),
                ),
            ),
        ])
        .to_canonical_pretty()?;
        check()?;
        require(&manifest, &seal, filling)?;
        Ok(Evidence {
            tier: batch.folder(),
            seeds: batch.seeds().to_vec(),
            networks,
            digest: sha256_hex(seal.as_bytes()),
            slots,
        })
    }

    /// Never satisfy a replay from the collection cache. A separate receipt
    /// commits only after comparing the newly generated canonical bytes.
    pub fn replay(
        &self,
        full: &Evidence,
        mut generate: Option<&mut Producer<'_>>,
    ) -> Result<(), Error> {
        let dir = self.dir.join("replay");
        inventory(
            &dir,
            &full.slots.keys().cloned().collect(),
            generate.is_some(),
        )?;
        for slot in Batch::Full.slots() {
            let name = slot.file();
            let receipt = object([
                ("full_sha256", Json::string(&full.digest)),
                ("slot", Json::string(&name)),
                (
                    "replayed_sha256",
                    Json::string(full.slots.get(&name).ok_or("missing Full observation")?),
                ),
            ])
            .to_canonical_compact()?;
            let path = dir.join(&name);
            if !path.try_exists()?
                && let Some(produce) = &mut generate
            {
                let fresh = encode(self.key(Batch::Full, slot), produce(slot)?)?;
                let frozen = read(&self.dir.join("full").join(&name), MAX_RAW_BYTES as u64)?;
                verify_freeze(frozen.as_bytes(), &fresh)?;
                if sha256_hex(fresh.as_bytes()) != full.slots[&name] {
                    return Err(format!("frozen Full slot changed during replay: {name}").into());
                }
                publish(&path, &receipt)?;
            } else {
                require(&path, &receipt, false)?;
            }
        }
        Ok(())
    }

    pub fn protect(&self, full: &Evidence, gate: Option<&Protected>) -> Result<Self, Error> {
        let path = self.dir.join("protected.json");
        let key = object([
            ("plan_sha256", Json::string(&self.plan_sha256)),
            ("frozen_full_sha256", Json::string(&full.digest)),
        ]);
        if !path.try_exists()?
            && let Some(gate) = gate
        {
            if sha256_hex(&gate.read_full()?) != full.digest {
                return Err("Full manifest changed during replay".into());
            }
            let report = object([
                ("extra_seeds", seed_list(&gate.extra)),
                ("ordinary", gate.ordinary_suites()?),
            ]);
            publish(&path, &encode(key.clone(), report)?)?;
        }
        let bytes = read(&path, MAX_RECORD_BYTES)?;
        let saved = Json::parse(&bytes)?;
        let report = decode(&bytes, &saved, &key)?;
        let extra = list(report, "extra_seeds")?
            .iter()
            .map(|s| s.as_u64().ok_or("invalid unseen seed"))
            .collect::<Result<Vec<_>, _>>()?;
        fresh(&extra)?;
        if gate.is_some_and(|args| args.extra != extra) {
            return Err("cannot reseed a protected run".into());
        }
        let ordinary = field(report, "ordinary")?;
        verify_floors(ordinary)?;
        Ok(Self {
            dir: self.dir,
            plan_sha256: sha256_hex(bytes.as_bytes()),
            extra,
            ordinary: ordinary.clone(),
        })
    }
}

fn verify_floors(ordinary: &Json) -> Result<(), Error> {
    let thresholds = fs::read_to_string("scorecard/thresholds.json")?;
    if text(ordinary, "thresholds_sha256")? != sha256_hex(thresholds.as_bytes()) {
        return Err("stale ordinary scorecard thresholds".into());
    }
    let stage = number(&Json::parse(&thresholds)?, "active_stage")?;
    for tier in [SuiteTier::Smoke, SuiteTier::Full, SuiteTier::Holdout] {
        let result = field(ordinary, tier.suite_name())?;
        let baseline = fs::read_to_string(format!("scorecard/baselines/{}.json", tier.label()))?;
        let base = Json::parse(&baseline)?;
        let provenance = field(&base, "provenance")?;
        if field(result, "passed")? != &Json::Bool(true)
            || number(result, "active_stage")? != stage
            || number(result, "metric_rows")? == 0
            || number(result, "profile_checks")? < tier.required_profiles().len() as u64
            || text(result, "baseline_sha256")? != sha256_hex(baseline.as_bytes())
            || text(result, "seed_set_id")? != tier.default_seed_set_id()
            || field(result, "seeds")? != &seed_list(tier.default_seeds())
            || text(result, "link_profile_sha256")? != text(provenance, "link_profile_sha256")?
            || text(result, "scenario_manifest_sha256")?
                != text(provenance, "scenario_manifest_sha256")?
        {
            return Err(format!("missing or failed ordinary {} checks", tier.label()).into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revision_build_policy_and_report_bytes_are_bound_before_resume() {
        let dir = tempfile::tempdir().unwrap();
        let plan = |git, build, policy| {
            object([
                ("git_commit", Json::string(git)),
                ("executable_sha256", Json::string(build)),
                ("policy_sha256", Json::string(policy)),
            ])
        };
        let first = plan("a", "b", "c");
        let archive = Archive::open(dir.path(), &first, true).unwrap();
        for changed in [
            plan("x", "b", "c"),
            plan("a", "x", "c"),
            plan("a", "b", "x"),
        ] {
            assert!(Archive::open(dir.path(), &changed, true).is_err());
        }
        let mut slots = Batch::Smoke.slots();
        let key = archive.key(Batch::Smoke, slots.next().unwrap());
        let other = archive.key(Batch::Smoke, slots.next().unwrap());
        let bytes = encode(key.clone(), Json::string("original")).unwrap();
        let saved = Json::parse(&bytes).unwrap();
        assert!(decode(&bytes, &saved, &key).is_ok());
        assert!(decode(&bytes, &saved, &other).is_err());
        let wrong = bytes.replace("original", "changed");
        assert!(decode(&wrong, &Json::parse(&wrong).unwrap(), &key).is_err());
    }

    #[test]
    fn synthetic_replay_resumes_only_byte_identical_slots_of_the_same_freeze() {
        let dir = tempfile::tempdir().unwrap();
        let archive = Archive::open(dir.path(), &Json::Null, true).unwrap();
        fs::create_dir(dir.path().join("full")).unwrap();
        let mut full = Evidence {
            tier: "full",
            seeds: Batch::Full.seeds().to_vec(),
            networks: BTreeMap::new(),
            slots: BTreeMap::new(),
            digest: "synthetic".into(),
        };
        let mut slots = Batch::Full.slots();
        let first = slots.next().unwrap();
        let second = slots.next().unwrap();
        for slot in [first, second] {
            let bytes = encode(archive.key(Batch::Full, slot), Json::uint(1)).unwrap();
            fs::write(dir.path().join("full").join(slot.file()), &bytes).unwrap();
            full.slots.insert(slot.file(), sha256_hex(bytes.as_bytes()));
        }
        let error = archive
            .replay(
                &full,
                Some(&mut |slot| {
                    Ok(Json::uint(if slot.profile == first.profile {
                        1
                    } else {
                        2
                    }))
                }),
            )
            .unwrap_err();
        assert!(error.to_string().contains("differs from replay"));
        let receipts = dir.path().join("replay");
        assert!(receipts.join(first.file()).exists());
        assert!(!receipts.join(second.file()).exists());
        let error = archive
            .replay(
                &full,
                Some(&mut |slot| {
                    assert_eq!(slot.file(), second.file());
                    Err("stopped at second".into())
                }),
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "stopped at second");
        full.digest = "changed".into();
        assert!(
            archive
                .replay(&full, Some(&mut |_| panic!("stale receipt")))
                .is_err()
        );
    }
}
