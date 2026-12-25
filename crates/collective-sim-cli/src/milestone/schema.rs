//! Canonical sorted-key JSON serialization and strict validation for
//! [`MilestoneRecord`], plus forward-compatible [`HistoryThresholds`] loading
//! for `collective-sim-cli history`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::compare::{
    ALL_DIMENSIONS, ALLOWED_PROFILES, ALLOWED_SUITES, DimensionRolloutSpec, DimensionStatus,
    METRIC_THRESHOLD_ALLOWED_KEYS, MetricDirection, MetricStatus, MetricUnit,
    THRESHOLD_ROOT_ALLOWED_KEYS,
};
use crate::json::JsonValue;

use super::{
    DeltaKind, DeltaVsPrevious, MILESTONE_RECORD_KIND, MILESTONE_SCHEMA_VERSION, MeasurementState,
    MilestoneDimensionRecord, MilestoneError, MilestoneMetricRecord, MilestoneProfileRecord,
    MilestoneProfileSafety, MilestoneProvenance, MilestoneRecord, MilestoneReferences,
    MilestoneSafetySummary, MilestoneUnit, default_definition_id, validate_milestone_id,
};

// ---------------------------------------------------------------------------
// MilestoneRecord canonical JSON serialization & parsing
// ---------------------------------------------------------------------------

impl MilestoneRecord {
    /// Parse and validate a canonical milestone record JSON document.
    #[cfg(test)]
    pub fn parse_str(input: &str) -> Result<Self, MilestoneError> {
        let root = JsonValue::parse(input)
            .map_err(|err| MilestoneError::invalid(format!("JSON error: {err}")))?;
        Self::from_json(&root)
    }

    /// Parse and validate a milestone record from a [`JsonValue`].
    pub fn from_json(root: &JsonValue) -> Result<Self, MilestoneError> {
        let obj = require_object(root, "milestone root")?;
        reject_unknown_keys(
            obj,
            "milestone root",
            &[
                "schema_version",
                "record_kind",
                "milestone_id",
                "title",
                "active_stage",
                "previous_milestone_id",
                "notes",
                "references",
                "dimensions",
                "provenance",
                "safety_invariants",
                "scenarios",
            ],
        )?;

        let schema_version = require_u64(obj, "schema_version", "milestone root")?;
        if schema_version != MILESTONE_SCHEMA_VERSION {
            return Err(MilestoneError::invalid(format!(
                "unsupported milestone schema_version {schema_version} (expected {MILESTONE_SCHEMA_VERSION})"
            )));
        }

        let record_kind = require_str(obj, "record_kind", "milestone root")?;
        if record_kind != MILESTONE_RECORD_KIND {
            return Err(MilestoneError::invalid(format!(
                "expected record_kind '{MILESTONE_RECORD_KIND}', found '{record_kind}'"
            )));
        }

        let milestone_id = require_non_empty_str(obj, "milestone_id", "milestone root")?;
        validate_milestone_id(milestone_id)?;

        let title = require_non_empty_str(obj, "title", "milestone root")?.to_owned();
        let active_stage = require_u64(obj, "active_stage", "milestone root")?;
        if !(1..=4).contains(&active_stage) {
            return Err(MilestoneError::invalid(format!(
                "active_stage must be in 1..=4, found {active_stage}"
            )));
        }

        let previous_milestone_id =
            optional_non_empty_str(obj, "previous_milestone_id", "milestone root")?
                .map(str::to_owned);
        let notes = optional_non_empty_str(obj, "notes", "milestone root")?.map(str::to_owned);

        let references = parse_references(require_field(obj, "references", "milestone root")?)?;
        let dimensions = parse_dimension_rollout(
            require_field(obj, "dimensions", "milestone root")?,
            active_stage,
        )?;
        let provenance = parse_provenance(require_field(obj, "provenance", "milestone root")?)?;
        let safety_invariants =
            parse_safety_summary(require_field(obj, "safety_invariants", "milestone root")?)?;
        let scenarios = parse_scenarios(
            require_field(obj, "scenarios", "milestone root")?,
            &provenance,
        )?;

        Ok(Self {
            schema_version,
            record_kind: record_kind.to_owned(),
            milestone_id: milestone_id.to_owned(),
            title,
            active_stage,
            previous_milestone_id,
            notes,
            references,
            dimensions,
            provenance,
            safety_invariants,
            scenarios,
        })
    }

    /// Build the canonical sorted-key [`JsonValue`] tree for this milestone.
    #[must_use]
    pub fn to_json(&self) -> JsonValue {
        let mut dims_obj = BTreeMap::new();
        for (dim_name, spec) in &self.dimensions {
            let mut d = BTreeMap::new();
            d.insert("stage".to_owned(), JsonValue::uint(spec.stage));
            d.insert("status".to_owned(), JsonValue::string(spec.status.as_str()));
            dims_obj.insert(dim_name.clone(), JsonValue::Object(d));
        }

        let mut refs_obj = BTreeMap::new();
        refs_obj.insert(
            "adr".to_owned(),
            opt_string_json(self.references.adr.as_deref()),
        );
        refs_obj.insert(
            "amendment".to_owned(),
            opt_string_json(self.references.amendment.as_deref()),
        );
        refs_obj.insert(
            "pr".to_owned(),
            opt_string_json(self.references.pr.as_deref()),
        );

        let mut prov_obj = BTreeMap::new();
        prov_obj.insert(
            "baseline_sha256".to_owned(),
            JsonValue::string(&self.provenance.baseline_sha256),
        );
        prov_obj.insert(
            "link_profile_sha256".to_owned(),
            JsonValue::string(&self.provenance.link_profile_sha256),
        );
        prov_obj.insert(
            "link_profiles_sha256".to_owned(),
            sha_map_to_json(&self.provenance.link_profiles_sha256),
        );
        prov_obj.insert(
            "rebaseline_id".to_owned(),
            opt_string_json(self.provenance.rebaseline_id.as_deref()),
        );
        prov_obj.insert(
            "scenario_manifest_sha256".to_owned(),
            JsonValue::string(&self.provenance.scenario_manifest_sha256),
        );
        prov_obj.insert(
            "scenario_manifests_sha256".to_owned(),
            sha_map_to_json(&self.provenance.scenario_manifests_sha256),
        );
        prov_obj.insert(
            "seed_set_id".to_owned(),
            JsonValue::string(&self.provenance.seed_set_id),
        );
        prov_obj.insert(
            "seeds".to_owned(),
            JsonValue::Array(
                self.provenance
                    .seeds
                    .iter()
                    .copied()
                    .map(JsonValue::uint)
                    .collect(),
            ),
        );
        prov_obj.insert(
            "simulator_version".to_owned(),
            JsonValue::string(&self.provenance.simulator_version),
        );
        prov_obj.insert(
            "suite".to_owned(),
            JsonValue::string(&self.provenance.suite),
        );
        prov_obj.insert(
            "thresholds_sha256".to_owned(),
            JsonValue::string(&self.provenance.thresholds_sha256),
        );

        let mut safety_profiles = BTreeMap::new();
        for (sc_name, prof_map) in &self.safety_invariants.profiles {
            let mut p_out = BTreeMap::new();
            for (prof_name, safety) in prof_map {
                let mut s = BTreeMap::new();
                s.insert("all_passed".to_owned(), JsonValue::Bool(safety.all_passed));
                s.insert(
                    "corrupt_accepted_total".to_owned(),
                    JsonValue::uint(safety.corrupt_accepted_total),
                );
                s.insert(
                    "duplicate_seed_trace_check_passed".to_owned(),
                    match safety.duplicate_seed_trace_check_passed {
                        Some(b) => JsonValue::Bool(b),
                        None => JsonValue::Null,
                    },
                );
                s.insert(
                    "pinned_eviction_total".to_owned(),
                    JsonValue::uint(safety.pinned_eviction_total),
                );
                s.insert(
                    "storage_budget_violations_total".to_owned(),
                    JsonValue::uint(safety.storage_budget_violations_total),
                );
                p_out.insert(prof_name.clone(), JsonValue::Object(s));
            }
            safety_profiles.insert(sc_name.clone(), JsonValue::Object(p_out));
        }
        let mut safety_obj = BTreeMap::new();
        safety_obj.insert(
            "all_passed".to_owned(),
            JsonValue::Bool(self.safety_invariants.all_passed),
        );
        safety_obj.insert("profiles".to_owned(), JsonValue::Object(safety_profiles));

        let mut scenarios_obj = BTreeMap::new();
        for (sc_name, prof_map) in &self.scenarios {
            let mut p_out = BTreeMap::new();
            for (prof_name, entry) in prof_map {
                let mut entry_dims = BTreeMap::new();
                for (dim_name, dim_rec) in &entry.dimensions {
                    let mut d = BTreeMap::new();
                    d.insert(
                        "status".to_owned(),
                        JsonValue::string(dim_rec.status.as_str()),
                    );
                    if let Some(rc) = dim_rec.recovery_completed {
                        d.insert("recovery_completed".to_owned(), JsonValue::Bool(rc));
                    }
                    if let Some(ec) = dim_rec.edit_converged {
                        d.insert("edit_converged".to_owned(), JsonValue::Bool(ec));
                    }
                    if dim_rec.status == DimensionStatus::Active {
                        let mut metrics_obj = BTreeMap::new();
                        for (m_name, m_rec) in &dim_rec.metrics {
                            metrics_obj.insert(m_name.clone(), metric_to_json(m_rec));
                        }
                        d.insert("metrics".to_owned(), JsonValue::Object(metrics_obj));
                    }
                    entry_dims.insert(dim_name.clone(), JsonValue::Object(d));
                }
                let mut p_obj = BTreeMap::new();
                p_obj.insert("dimensions".to_owned(), JsonValue::Object(entry_dims));
                p_obj.insert(
                    "link_profile_sha256".to_owned(),
                    JsonValue::string(&entry.link_profile_sha256),
                );
                p_obj.insert(
                    "scenario_manifest_sha256".to_owned(),
                    JsonValue::string(&entry.scenario_manifest_sha256),
                );
                p_out.insert(prof_name.clone(), JsonValue::Object(p_obj));
            }
            scenarios_obj.insert(sc_name.clone(), JsonValue::Object(p_out));
        }

        let mut root = BTreeMap::new();
        root.insert(
            "active_stage".to_owned(),
            JsonValue::uint(self.active_stage),
        );
        root.insert("dimensions".to_owned(), JsonValue::Object(dims_obj));
        root.insert(
            "milestone_id".to_owned(),
            JsonValue::string(&self.milestone_id),
        );
        root.insert("notes".to_owned(), opt_string_json(self.notes.as_deref()));
        root.insert(
            "previous_milestone_id".to_owned(),
            opt_string_json(self.previous_milestone_id.as_deref()),
        );
        root.insert("provenance".to_owned(), JsonValue::Object(prov_obj));
        root.insert(
            "record_kind".to_owned(),
            JsonValue::string(&self.record_kind),
        );
        root.insert("references".to_owned(), JsonValue::Object(refs_obj));
        root.insert(
            "safety_invariants".to_owned(),
            JsonValue::Object(safety_obj),
        );
        root.insert("scenarios".to_owned(), JsonValue::Object(scenarios_obj));
        root.insert(
            "schema_version".to_owned(),
            JsonValue::uint(self.schema_version),
        );
        root.insert("title".to_owned(), JsonValue::string(&self.title));
        JsonValue::Object(root)
    }

    /// Serialize this milestone record to deterministic sorted-key UTF-8 JSON.
    pub fn to_canonical_json(&self) -> Result<String, MilestoneError> {
        self.to_json()
            .to_canonical_pretty()
            .map_err(|err| MilestoneError::invalid(format!("JSON serialization error: {err}")))
    }
}

fn metric_to_json(m: &MilestoneMetricRecord) -> JsonValue {
    let mut obj = BTreeMap::new();
    obj.insert(
        "amendment".to_owned(),
        opt_string_json(m.amendment.as_deref()),
    );
    obj.insert("censored".to_owned(), JsonValue::Bool(m.censored));
    obj.insert(
        "definition_id".to_owned(),
        JsonValue::string(&m.definition_id),
    );
    obj.insert(
        "delta_vs_previous".to_owned(),
        match &m.delta_vs_previous {
            Some(d) => {
                let mut dm = BTreeMap::new();
                dm.insert("ci95_high".to_owned(), JsonValue::opt_float(d.ci95_high));
                dm.insert("ci95_low".to_owned(), JsonValue::opt_float(d.ci95_low));
                dm.insert("comparable".to_owned(), JsonValue::Bool(d.comparable));
                dm.insert(
                    "delta_unit".to_owned(),
                    opt_string_json(d.delta_unit.as_deref()),
                );
                dm.insert("kind".to_owned(), JsonValue::string(d.kind.as_str()));
                dm.insert(
                    "median_delta".to_owned(),
                    JsonValue::opt_float(d.median_delta),
                );
                dm.insert("reason".to_owned(), opt_string_json(d.reason.as_deref()));
                JsonValue::Object(dm)
            }
            None => JsonValue::Null,
        },
    );
    obj.insert(
        "direction".to_owned(),
        JsonValue::string(m.direction.as_str()),
    );
    obj.insert("floor".to_owned(), JsonValue::float(m.floor));
    obj.insert(
        "measurement_state".to_owned(),
        JsonValue::string(m.measurement_state.as_str()),
    );
    obj.insert("median".to_owned(), JsonValue::opt_float(m.median));
    obj.insert("p25".to_owned(), JsonValue::opt_float(m.p25));
    obj.insert("p75".to_owned(), JsonValue::opt_float(m.p75));
    obj.insert(
        "rebaseline_id".to_owned(),
        JsonValue::string(&m.rebaseline_id),
    );
    obj.insert("status".to_owned(), JsonValue::string(m.status.as_str()));
    obj.insert("target".to_owned(), JsonValue::float(m.target));
    obj.insert("unit".to_owned(), JsonValue::string(m.unit.as_str()));
    obj.insert("worst".to_owned(), JsonValue::opt_float(m.worst));
    obj.insert(
        "worst_seed_floor".to_owned(),
        JsonValue::opt_float(m.worst_seed_floor),
    );
    JsonValue::Object(obj)
}

fn sha_map_to_json(map: &BTreeMap<String, String>) -> JsonValue {
    let mut obj = BTreeMap::new();
    for (k, v) in map {
        obj.insert(k.clone(), JsonValue::string(v));
    }
    JsonValue::Object(obj)
}

fn opt_string_json(val: Option<&str>) -> JsonValue {
    match val {
        Some(s) => JsonValue::string(s),
        None => JsonValue::Null,
    }
}

fn parse_references(val: &JsonValue) -> Result<MilestoneReferences, MilestoneError> {
    let obj = require_object(val, "references")?;
    reject_unknown_keys(obj, "references", &["adr", "pr", "amendment"])?;
    Ok(MilestoneReferences {
        adr: optional_non_empty_str(obj, "adr", "references")?.map(str::to_owned),
        pr: optional_non_empty_str(obj, "pr", "references")?.map(str::to_owned),
        amendment: optional_non_empty_str(obj, "amendment", "references")?.map(str::to_owned),
    })
}

fn parse_dimension_rollout(
    val: &JsonValue,
    active_stage: u64,
) -> Result<BTreeMap<String, DimensionRolloutSpec>, MilestoneError> {
    let obj = require_object(val, "dimensions")?;
    let mut out = BTreeMap::new();
    for (dim_name, expected_stage) in ALL_DIMENSIONS {
        let dctx = format!("dimensions.{dim_name}");
        let dval = obj.get(dim_name).ok_or_else(|| {
            MilestoneError::invalid(format!(
                "dimensions: missing canonical dimension '{dim_name}'"
            ))
        })?;
        let dobj = require_object(dval, &dctx)?;
        reject_unknown_keys(dobj, &dctx, &["stage", "status"])?;
        let stage = require_u64(dobj, "stage", &dctx)?;
        if stage != expected_stage {
            return Err(MilestoneError::invalid(format!(
                "{dctx}.stage: expected {expected_stage}, found {stage}"
            )));
        }
        let status = parse_dimension_status(require_str(dobj, "status", &dctx)?, &dctx)?;
        let expected_status = if stage <= active_stage {
            DimensionStatus::Active
        } else {
            DimensionStatus::NotYetActive
        };
        if status != expected_status {
            return Err(MilestoneError::invalid(format!(
                "{dctx}.status: expected '{}' for active_stage={active_stage}, found '{}'",
                expected_status.as_str(),
                status.as_str()
            )));
        }
        out.insert(dim_name.to_owned(), DimensionRolloutSpec { stage, status });
    }
    if obj.len() != ALL_DIMENSIONS.len() {
        for key in obj.keys() {
            if !out.contains_key(key) {
                return Err(MilestoneError::invalid(format!(
                    "dimensions: unknown dimension '{key}'"
                )));
            }
        }
    }
    Ok(out)
}

fn parse_provenance(val: &JsonValue) -> Result<MilestoneProvenance, MilestoneError> {
    let ctx = "provenance";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "simulator_version",
            "suite",
            "scenario_manifest_sha256",
            "scenario_manifests_sha256",
            "link_profile_sha256",
            "link_profiles_sha256",
            "seed_set_id",
            "seeds",
            "baseline_sha256",
            "thresholds_sha256",
            "rebaseline_id",
        ],
    )?;

    let simulator_version = require_non_empty_str(obj, "simulator_version", ctx)?.to_owned();
    let suite = require_non_empty_str(obj, "suite", ctx)?.to_owned();
    let scenario_manifest_sha256 = require_sha256_hex(obj, "scenario_manifest_sha256", ctx)?;
    let scenario_manifests_sha256 = parse_sha256_map(
        require_field(obj, "scenario_manifests_sha256", ctx)?,
        "provenance.scenario_manifests_sha256",
    )?;
    let link_profile_sha256 = require_sha256_hex(obj, "link_profile_sha256", ctx)?;
    let link_profiles_sha256 = parse_sha256_map(
        require_field(obj, "link_profiles_sha256", ctx)?,
        "provenance.link_profiles_sha256",
    )?;
    let seed_set_id = require_non_empty_str(obj, "seed_set_id", ctx)?.to_owned();
    let seeds = parse_unique_seeds(require_field(obj, "seeds", ctx)?, "provenance.seeds")?;
    let baseline_sha256 = require_sha256_hex(obj, "baseline_sha256", ctx)?;
    let thresholds_sha256 = require_sha256_hex(obj, "thresholds_sha256", ctx)?;
    let rebaseline_id = optional_non_empty_str(obj, "rebaseline_id", ctx)?.map(str::to_owned);

    Ok(MilestoneProvenance {
        simulator_version,
        suite,
        scenario_manifest_sha256,
        scenario_manifests_sha256,
        link_profile_sha256,
        link_profiles_sha256,
        seed_set_id,
        seeds,
        baseline_sha256,
        thresholds_sha256,
        rebaseline_id,
    })
}

fn parse_safety_summary(val: &JsonValue) -> Result<MilestoneSafetySummary, MilestoneError> {
    let ctx = "safety_invariants";
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(obj, ctx, &["all_passed", "profiles"])?;
    let all_passed = require_bool(obj, "all_passed", ctx)?;
    let profiles_obj = require_object(
        require_field(obj, "profiles", ctx)?,
        "safety_invariants.profiles",
    )?;
    let mut profiles = BTreeMap::new();
    for (sc_name, sc_val) in profiles_obj {
        let sctx = format!("safety_invariants.profiles.{sc_name}");
        let sc_obj = require_object(sc_val, &sctx)?;
        let mut p_map = BTreeMap::new();
        for (prof_name, p_val) in sc_obj {
            let pctx = format!("{sctx}.{prof_name}");
            let pobj = require_object(p_val, &pctx)?;
            reject_unknown_keys(
                pobj,
                &pctx,
                &[
                    "all_passed",
                    "corrupt_accepted_total",
                    "storage_budget_violations_total",
                    "pinned_eviction_total",
                    "duplicate_seed_trace_check_passed",
                ],
            )?;
            let p_all = require_bool(pobj, "all_passed", &pctx)?;
            let corrupt = require_u64(pobj, "corrupt_accepted_total", &pctx)?;
            let budget = require_u64(pobj, "storage_budget_violations_total", &pctx)?;
            let pinned = require_u64(pobj, "pinned_eviction_total", &pctx)?;
            let dup = optional_bool(pobj, "duplicate_seed_trace_check_passed", &pctx)?;
            if p_all && (corrupt > 0 || budget > 0 || pinned > 0 || dup == Some(false)) {
                return Err(MilestoneError::invalid(format!(
                    "{pctx}.all_passed cannot be true when a zero-tolerance safety or determinism invariant failed"
                )));
            }
            if all_passed && !p_all {
                return Err(MilestoneError::invalid(format!(
                    "safety_invariants.all_passed cannot be true while {pctx}.all_passed is false"
                )));
            }
            p_map.insert(
                prof_name.clone(),
                MilestoneProfileSafety {
                    all_passed: p_all,
                    corrupt_accepted_total: corrupt,
                    storage_budget_violations_total: budget,
                    pinned_eviction_total: pinned,
                    duplicate_seed_trace_check_passed: dup,
                },
            );
        }
        profiles.insert(sc_name.clone(), p_map);
    }
    Ok(MilestoneSafetySummary {
        all_passed,
        profiles,
    })
}

fn parse_scenarios(
    val: &JsonValue,
    provenance: &MilestoneProvenance,
) -> Result<BTreeMap<String, BTreeMap<String, MilestoneProfileRecord>>, MilestoneError> {
    let scenarios_obj = require_object(val, "scenarios")?;
    if scenarios_obj.is_empty() {
        return Err(MilestoneError::invalid(
            "scenarios: milestone record must contain at least one scenario",
        ));
    }
    let mut scenarios = BTreeMap::new();
    for (sc_name, sc_val) in scenarios_obj {
        if sc_name.trim().is_empty() {
            return Err(MilestoneError::invalid(
                "scenarios contains empty scenario name",
            ));
        }
        let sctx = format!("scenarios.{sc_name}");
        let profs_obj = require_object(sc_val, &sctx)?;
        if profs_obj.is_empty() {
            return Err(MilestoneError::invalid(format!(
                "{sctx}: must contain at least one profile"
            )));
        }
        let mut prof_map = BTreeMap::new();
        for (prof_name, prof_val) in profs_obj {
            if !ALLOWED_PROFILES.contains(&prof_name.as_str()) {
                return Err(MilestoneError::invalid(format!(
                    "{sctx}: unsupported profile '{prof_name}' (expected one of {ALLOWED_PROFILES:?})"
                )));
            }
            let pctx = format!("{sctx}.{prof_name}");
            let pobj = require_object(prof_val, &pctx)?;
            reject_unknown_keys(
                pobj,
                &pctx,
                &[
                    "scenario_manifest_sha256",
                    "link_profile_sha256",
                    "dimensions",
                ],
            )?;
            let sc_sha = match pobj.get("scenario_manifest_sha256") {
                Some(_) => require_sha256_hex(pobj, "scenario_manifest_sha256", &pctx)?,
                None => provenance
                    .scenario_manifests_sha256
                    .get(sc_name)
                    .cloned()
                    .unwrap_or_else(|| provenance.scenario_manifest_sha256.clone()),
            };
            let lp_sha = match pobj.get("link_profile_sha256") {
                Some(_) => require_sha256_hex(pobj, "link_profile_sha256", &pctx)?,
                None => provenance
                    .link_profiles_sha256
                    .get(prof_name)
                    .cloned()
                    .unwrap_or_else(|| provenance.link_profile_sha256.clone()),
            };
            let dims_obj = require_object(
                require_field(pobj, "dimensions", &pctx)?,
                &format!("{pctx}.dimensions"),
            )?;
            let mut dim_map = BTreeMap::new();
            for (dim_name, dim_val) in dims_obj {
                if !ALL_DIMENSIONS.iter().any(|(n, _)| *n == dim_name) {
                    return Err(MilestoneError::invalid(format!(
                        "{pctx}.dimensions: unknown dimension '{dim_name}'"
                    )));
                }
                let dctx = format!("{pctx}.dimensions.{dim_name}");
                let dobj = require_object(dim_val, &dctx)?;
                reject_unknown_keys(
                    dobj,
                    &dctx,
                    &["status", "recovery_completed", "edit_converged", "metrics"],
                )?;
                let status = parse_dimension_status(require_str(dobj, "status", &dctx)?, &dctx)?;
                let recovery_completed = optional_bool(dobj, "recovery_completed", &dctx)?;
                let edit_converged = optional_bool(dobj, "edit_converged", &dctx)?;
                let mut metrics = BTreeMap::new();
                if status == DimensionStatus::Active {
                    let metrics_obj = require_object(
                        require_field(dobj, "metrics", &dctx)?,
                        &format!("{dctx}.metrics"),
                    )?;
                    if metrics_obj.is_empty() {
                        return Err(MilestoneError::invalid(format!(
                            "{dctx}.metrics: active dimension must contain at least one metric"
                        )));
                    }
                    for (m_name, m_val) in metrics_obj {
                        if m_name.trim().is_empty() {
                            return Err(MilestoneError::invalid(format!(
                                "{dctx}.metrics: empty metric name"
                            )));
                        }
                        let mctx = format!("{dctx}.metrics.{m_name}");
                        let parsed = parse_metric_record(m_val, &mctx)?;
                        metrics.insert(m_name.clone(), parsed);
                    }
                } else if let Some(m_val) = dobj.get("metrics")
                    && !m_val.is_null()
                {
                    let m_obj = require_object(m_val, &format!("{dctx}.metrics"))?;
                    if !m_obj.is_empty() {
                        return Err(MilestoneError::invalid(format!(
                            "{dctx}: not_yet_active dimension must not declare metrics"
                        )));
                    }
                }
                dim_map.insert(
                    dim_name.clone(),
                    MilestoneDimensionRecord {
                        status,
                        recovery_completed,
                        edit_converged,
                        metrics,
                    },
                );
            }
            prof_map.insert(
                prof_name.clone(),
                MilestoneProfileRecord {
                    scenario_manifest_sha256: sc_sha,
                    link_profile_sha256: lp_sha,
                    dimensions: dim_map,
                },
            );
        }
        scenarios.insert(sc_name.clone(), prof_map);
    }
    Ok(scenarios)
}

fn parse_metric_record(
    val: &JsonValue,
    ctx: &str,
) -> Result<MilestoneMetricRecord, MilestoneError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "direction",
            "unit",
            "definition_id",
            "rebaseline_id",
            "amendment",
            "measurement_state",
            "median",
            "p25",
            "p75",
            "worst",
            "censored",
            "floor",
            "worst_seed_floor",
            "target",
            "status",
            "delta_vs_previous",
        ],
    )?;

    let direction = parse_direction(
        require_str(obj, "direction", ctx)?,
        &format!("{ctx}.direction"),
    )?;
    let unit =
        MilestoneUnit::parse_lossless(require_str(obj, "unit", ctx)?, &format!("{ctx}.unit"))?;
    let definition_id = require_non_empty_str(obj, "definition_id", ctx)?.to_owned();
    let rebaseline_id = require_non_empty_str(obj, "rebaseline_id", ctx)?.to_owned();
    let amendment = optional_non_empty_str(obj, "amendment", ctx)?.map(str::to_owned);
    let measurement_state = MeasurementState::parse(
        require_str(obj, "measurement_state", ctx)?,
        &format!("{ctx}.measurement_state"),
    )?;
    let median = optional_finite_f64(obj, "median", ctx)?;
    let p25 = optional_finite_f64(obj, "p25", ctx)?;
    let p75 = optional_finite_f64(obj, "p75", ctx)?;
    let worst = optional_finite_f64(obj, "worst", ctx)?;
    let censored = require_bool(obj, "censored", ctx)?;
    let floor = require_finite_f64(obj, "floor", ctx)?;
    let worst_seed_floor = optional_finite_f64(obj, "worst_seed_floor", ctx)?;
    let target = require_finite_f64(obj, "target", ctx)?;
    let status = parse_metric_status(require_str(obj, "status", ctx)?, &format!("{ctx}.status"))?;

    match measurement_state {
        MeasurementState::Unmeasurable => {
            if median.is_some() {
                return Err(MilestoneError::invalid(format!(
                    "{ctx}: measurement_state 'unmeasurable' requires median == null"
                )));
            }
        }
        MeasurementState::Measured | MeasurementState::Failed => {
            if median.is_none() {
                return Err(MilestoneError::invalid(format!(
                    "{ctx}: measurement_state '{}' requires a numeric median",
                    measurement_state.as_str()
                )));
            }
        }
    }

    let delta_vs_previous = match obj.get("delta_vs_previous") {
        None | Some(JsonValue::Null) => None,
        Some(dv) => {
            let delta = parse_delta_vs_previous(dv, &format!("{ctx}.delta_vs_previous"))?;
            if let Some(ref du) = delta.delta_unit
                && du != unit.delta_unit_str()
            {
                return Err(MilestoneError::invalid(format!(
                    "{ctx}.delta_vs_previous.delta_unit: expected '{}' for unit '{}', found '{du}'",
                    unit.delta_unit_str(),
                    unit.as_str()
                )));
            }
            Some(delta)
        }
    };

    Ok(MilestoneMetricRecord {
        direction,
        unit,
        definition_id,
        rebaseline_id,
        amendment,
        measurement_state,
        median,
        p25,
        p75,
        worst,
        censored,
        floor,
        worst_seed_floor,
        target,
        status,
        delta_vs_previous,
    })
}

fn parse_delta_vs_previous(val: &JsonValue, ctx: &str) -> Result<DeltaVsPrevious, MilestoneError> {
    let obj = require_object(val, ctx)?;
    reject_unknown_keys(
        obj,
        ctx,
        &[
            "comparable",
            "kind",
            "delta_unit",
            "median_delta",
            "ci95_low",
            "ci95_high",
            "reason",
        ],
    )?;
    let comparable = require_bool(obj, "comparable", ctx)?;
    let kind = DeltaKind::parse(require_str(obj, "kind", ctx)?, &format!("{ctx}.kind"))?;
    let delta_unit = optional_non_empty_str(obj, "delta_unit", ctx)?.map(str::to_owned);
    let median_delta = optional_finite_f64(obj, "median_delta", ctx)?;
    let ci95_low = optional_finite_f64(obj, "ci95_low", ctx)?;
    let ci95_high = optional_finite_f64(obj, "ci95_high", ctx)?;
    let reason = optional_non_empty_str(obj, "reason", ctx)?.map(str::to_owned);

    if comparable {
        if kind == DeltaKind::NotComparable || median_delta.is_none() {
            return Err(MilestoneError::invalid(format!(
                "{ctx}: comparable delta requires kind != 'not_comparable' and numeric median_delta"
            )));
        }
    } else if kind != DeltaKind::NotComparable || median_delta.is_some() || reason.is_none() {
        return Err(MilestoneError::invalid(format!(
            "{ctx}: non-comparable delta requires kind == 'not_comparable', median_delta == null, and a non-empty reason"
        )));
    }

    Ok(DeltaVsPrevious {
        comparable,
        kind,
        delta_unit,
        median_delta,
        ci95_low,
        ci95_high,
        reason,
    })
}

// ---------------------------------------------------------------------------
// Forward-compatible thresholds loader for `collective-sim-cli history`
// ---------------------------------------------------------------------------

/// Per-metric current threshold used by `history` to render current Floor and
/// Target without ever making retrospective comparisons across incompatible
/// units, definitions, amendments, or explicit re-baseline identities.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryMetricThreshold {
    pub direction: MetricDirection,
    pub unit: MilestoneUnit,
    pub definition_id: String,
    pub amendment: Option<String>,
    pub rebaseline_id: Option<String>,
    pub floor: f64,
    pub worst_seed_floor: Option<f64>,
    pub target: f64,
}

/// Map of metric name -> [`HistoryMetricThreshold`] inside one dimension.
pub type HistoryDimensionThresholds = BTreeMap<String, HistoryMetricThreshold>;

/// Map of dimension name -> [`HistoryDimensionThresholds`] inside one profile.
pub type HistoryProfileThresholds = BTreeMap<String, HistoryDimensionThresholds>;

/// Map of profile name -> [`HistoryProfileThresholds`] inside one scenario.
pub type HistoryScenarioThresholds = BTreeMap<String, HistoryProfileThresholds>;

/// Forward-compatible parsed `scorecard/thresholds.json` for `history`.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryThresholds {
    pub active_stage: u64,
    pub dimensions: BTreeMap<String, DimensionRolloutSpec>,
    pub suites: Option<BTreeMap<String, BTreeSet<String>>>,
    pub scenarios: BTreeMap<String, HistoryScenarioThresholds>,
}

impl HistoryThresholds {
    /// Load and parse a thresholds JSON file for `history`.
    pub fn from_path(path: &Path) -> Result<Self, MilestoneError> {
        let text = fs::read_to_string(path).map_err(|err| {
            MilestoneError::io(format!(
                "failed to read thresholds file '{}': {err}",
                path.display()
            ))
        })?;
        Self::parse_str(&text).map_err(|err| {
            MilestoneError::invalid(format!("invalid thresholds '{}': {err}", path.display()))
        })
    }

    /// Parse a thresholds JSON document for `history`, supporting both current
    /// Stage 1–2 thresholds and forward-compatible future metrics or optional
    /// `definition_id` / `amendment` / `rebaseline_id` metadata.
    pub fn parse_str(input: &str) -> Result<Self, MilestoneError> {
        let root = JsonValue::parse(input)
            .map_err(|err| MilestoneError::invalid(format!("JSON error: {err}")))?;
        let obj = require_object(&root, "thresholds root")?;
        reject_unknown_keys(obj, "thresholds root", THRESHOLD_ROOT_ALLOWED_KEYS)?;

        let version = require_u64(obj, "schema_version", "thresholds root")?;
        if version != MILESTONE_SCHEMA_VERSION {
            return Err(MilestoneError::invalid(format!(
                "unsupported thresholds schema_version {version} (expected {MILESTONE_SCHEMA_VERSION})"
            )));
        }
        let active_stage = require_u64(obj, "active_stage", "thresholds root")?;
        if !(1..=4).contains(&active_stage) {
            return Err(MilestoneError::invalid(format!(
                "active_stage must be in 1..=4, found {active_stage}"
            )));
        }
        let dimensions = parse_dimension_rollout(
            require_field(obj, "dimensions", "thresholds root")?,
            active_stage,
        )?;

        let suites = match obj.get("suites") {
            None | Some(JsonValue::Null) => None,
            Some(sv) => {
                let sobj = require_object(sv, "suites")?;
                let mut map = BTreeMap::new();
                for (suite_name, list_val) in sobj {
                    if !ALLOWED_SUITES.contains(&suite_name.as_str()) {
                        return Err(MilestoneError::invalid(format!(
                            "suites: unsupported suite '{suite_name}'"
                        )));
                    }
                    let arr = require_array(list_val, &format!("suites.{suite_name}"))?;
                    let mut set = BTreeSet::new();
                    for (idx, item) in arr.iter().enumerate() {
                        let sc = item.as_str().ok_or_else(|| {
                            MilestoneError::invalid(format!(
                                "suites.{suite_name}[{idx}]: expected string"
                            ))
                        })?;
                        if sc.trim().is_empty() {
                            return Err(MilestoneError::invalid(format!(
                                "suites.{suite_name}[{idx}]: empty scenario name"
                            )));
                        }
                        set.insert(sc.to_owned());
                    }
                    map.insert(suite_name.clone(), set);
                }
                Some(map)
            }
        };

        let scenarios_obj = require_object(
            require_field(obj, "scenarios", "thresholds root")?,
            "scenarios",
        )?;
        let mut scenarios = BTreeMap::new();
        for (sc_name, sc_val) in scenarios_obj {
            let sctx = format!("scenarios.{sc_name}");
            let profs_obj = require_object(sc_val, &sctx)?;
            let mut prof_map = BTreeMap::new();
            for (prof_name, prof_val) in profs_obj {
                let pctx = format!("{sctx}.{prof_name}");
                let dims_obj = require_object(prof_val, &pctx)?;
                let mut dim_map = BTreeMap::new();
                for (dim_name, dim_val) in dims_obj {
                    let dctx = format!("{pctx}.{dim_name}");
                    let metrics_obj = require_object(dim_val, &dctx)?;
                    let mut m_map = BTreeMap::new();
                    for (m_name, m_val) in metrics_obj {
                        let mctx = format!("{dctx}.{m_name}");
                        let mobj = require_object(m_val, &mctx)?;
                        reject_unknown_keys(mobj, &mctx, METRIC_THRESHOLD_ALLOWED_KEYS)?;
                        let direction = parse_direction(
                            require_str(mobj, "direction", &mctx)?,
                            &format!("{mctx}.direction"),
                        )?;
                        let unit = MilestoneUnit::parse_lossless(
                            require_str(mobj, "unit", &mctx)?,
                            &format!("{mctx}.unit"),
                        )?;
                        let definition_id = optional_non_empty_str(mobj, "definition_id", &mctx)?
                            .map_or_else(
                                || default_definition_id(dim_name, m_name, &unit),
                                str::to_owned,
                            );
                        let amendment =
                            optional_non_empty_str(mobj, "amendment", &mctx)?.map(str::to_owned);
                        let rebaseline_id = optional_non_empty_str(mobj, "rebaseline_id", &mctx)?
                            .map(str::to_owned);
                        let floor = require_finite_f64(mobj, "floor", &mctx)?;
                        let worst_seed_floor =
                            optional_finite_f64(mobj, "worst_seed_floor", &mctx)?;
                        let target = require_finite_f64(mobj, "target", &mctx)?;

                        match direction {
                            MetricDirection::LowerIsBetter => {
                                if target > floor {
                                    return Err(MilestoneError::invalid(format!(
                                        "{mctx}: lower_is_better target ({target}) must be <= floor ({floor})"
                                    )));
                                }
                                if let Some(ws) = worst_seed_floor
                                    && ws < floor
                                {
                                    return Err(MilestoneError::invalid(format!(
                                        "{mctx}: lower_is_better worst_seed_floor ({ws}) must be >= floor ({floor})"
                                    )));
                                }
                            }
                            MetricDirection::HigherIsBetter => {
                                if target < floor {
                                    return Err(MilestoneError::invalid(format!(
                                        "{mctx}: higher_is_better target ({target}) must be >= floor ({floor})"
                                    )));
                                }
                                if let Some(ws) = worst_seed_floor
                                    && ws > floor
                                {
                                    return Err(MilestoneError::invalid(format!(
                                        "{mctx}: higher_is_better worst_seed_floor ({ws}) must be <= floor ({floor})"
                                    )));
                                }
                            }
                        }

                        if unit == MilestoneUnit::Known(MetricUnit::Rate) {
                            for (label, v) in [("floor", floor), ("target", target)] {
                                if !(0.0..=1.0).contains(&v) {
                                    return Err(MilestoneError::invalid(format!(
                                        "{mctx}.{label}: rate value {v} must be in [0.0, 1.0]"
                                    )));
                                }
                            }
                            if let Some(ws) = worst_seed_floor
                                && !(0.0..=1.0).contains(&ws)
                            {
                                return Err(MilestoneError::invalid(format!(
                                    "{mctx}.worst_seed_floor: rate value {ws} must be in [0.0, 1.0]"
                                )));
                            }
                        }

                        m_map.insert(
                            m_name.clone(),
                            HistoryMetricThreshold {
                                direction,
                                unit,
                                definition_id,
                                amendment,
                                rebaseline_id,
                                floor,
                                worst_seed_floor,
                                target,
                            },
                        );
                    }
                    dim_map.insert(dim_name.clone(), m_map);
                }
                prof_map.insert(prof_name.clone(), dim_map);
            }
            scenarios.insert(sc_name.clone(), prof_map);
        }

        Ok(Self {
            active_stage,
            dimensions,
            suites,
            scenarios,
        })
    }

    /// Look up the current threshold for `(suite, scenario, profile, dimension, metric)`.
    #[must_use]
    pub fn lookup(
        &self,
        suite: &str,
        scenario: &str,
        profile: &str,
        dimension: &str,
        metric: &str,
    ) -> Option<&HistoryMetricThreshold> {
        if let Some(suites) = &self.suites
            && !suites
                .get(suite)
                .is_some_and(|assigned| assigned.contains(scenario))
        {
            return None;
        }
        self.scenarios
            .get(scenario)?
            .get(profile)?
            .get(dimension)?
            .get(metric)
    }
}

// ---------------------------------------------------------------------------
// Shared JSON parsing helpers
// ---------------------------------------------------------------------------

fn require_object<'a>(
    val: &'a JsonValue,
    ctx: &str,
) -> Result<&'a BTreeMap<String, JsonValue>, MilestoneError> {
    val.as_object().ok_or_else(|| {
        MilestoneError::invalid(format!("{ctx}: expected object, found {}", val.type_name()))
    })
}

fn require_array<'a>(val: &'a JsonValue, ctx: &str) -> Result<&'a [JsonValue], MilestoneError> {
    val.as_array().ok_or_else(|| {
        MilestoneError::invalid(format!("{ctx}: expected array, found {}", val.type_name()))
    })
}

fn require_field<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a JsonValue, MilestoneError> {
    obj.get(key)
        .ok_or_else(|| MilestoneError::invalid(format!("{ctx}: missing required field '{key}'")))
}

fn reject_unknown_keys(
    obj: &BTreeMap<String, JsonValue>,
    ctx: &str,
    allowed: &[&str],
) -> Result<(), MilestoneError> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(MilestoneError::invalid(format!(
                "{ctx}: unknown field '{key}'"
            )));
        }
    }
    Ok(())
}

fn require_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, MilestoneError> {
    let val = require_field(obj, key, ctx)?;
    val.as_str().ok_or_else(|| {
        MilestoneError::invalid(format!(
            "{ctx}.{key}: expected string, found {}",
            val.type_name()
        ))
    })
}

fn require_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<&'a str, MilestoneError> {
    let s = require_str(obj, key, ctx)?;
    if s.trim().is_empty() {
        return Err(MilestoneError::invalid(format!(
            "{ctx}.{key}: must not be empty"
        )));
    }
    Ok(s)
}

fn optional_non_empty_str<'a>(
    obj: &'a BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<&'a str>, MilestoneError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let s = val.as_str().ok_or_else(|| {
                MilestoneError::invalid(format!(
                    "{ctx}.{key}: expected string or null, found {}",
                    val.type_name()
                ))
            })?;
            if s.trim().is_empty() {
                return Err(MilestoneError::invalid(format!(
                    "{ctx}.{key}: must not be empty when present"
                )));
            }
            Ok(Some(s))
        }
    }
}

fn require_u64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<u64, MilestoneError> {
    let val = require_field(obj, key, ctx)?;
    val.as_u64().ok_or_else(|| {
        MilestoneError::invalid(format!(
            "{ctx}.{key}: expected unsigned integer, found {}",
            val.type_name()
        ))
    })
}

fn require_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<bool, MilestoneError> {
    let val = require_field(obj, key, ctx)?;
    val.as_bool().ok_or_else(|| {
        MilestoneError::invalid(format!(
            "{ctx}.{key}: expected boolean, found {}",
            val.type_name()
        ))
    })
}

fn optional_bool(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, MilestoneError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => val.as_bool().map(Some).ok_or_else(|| {
            MilestoneError::invalid(format!(
                "{ctx}.{key}: expected boolean or null, found {}",
                val.type_name()
            ))
        }),
    }
}

fn require_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<f64, MilestoneError> {
    let val = require_field(obj, key, ctx)?;
    let n = val.as_f64().ok_or_else(|| {
        MilestoneError::invalid(format!(
            "{ctx}.{key}: expected number, found {}",
            val.type_name()
        ))
    })?;
    if !n.is_finite() {
        return Err(MilestoneError::invalid(format!(
            "{ctx}.{key}: number must be finite"
        )));
    }
    Ok(n)
}

fn optional_finite_f64(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<Option<f64>, MilestoneError> {
    match obj.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => {
            let n = val.as_f64().ok_or_else(|| {
                MilestoneError::invalid(format!(
                    "{ctx}.{key}: expected number or null, found {}",
                    val.type_name()
                ))
            })?;
            if !n.is_finite() {
                return Err(MilestoneError::invalid(format!(
                    "{ctx}.{key}: number must be finite"
                )));
            }
            Ok(Some(n))
        }
    }
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn require_sha256_hex(
    obj: &BTreeMap<String, JsonValue>,
    key: &str,
    ctx: &str,
) -> Result<String, MilestoneError> {
    let s = require_str(obj, key, ctx)?;
    if !is_sha256_hex(s) {
        return Err(MilestoneError::invalid(format!(
            "{ctx}.{key}: expected 64-char lowercase hex SHA-256 digest"
        )));
    }
    Ok(s.to_owned())
}

fn parse_sha256_map(
    val: &JsonValue,
    ctx: &str,
) -> Result<BTreeMap<String, String>, MilestoneError> {
    let obj = require_object(val, ctx)?;
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        let s = v.as_str().ok_or_else(|| {
            MilestoneError::invalid(format!(
                "{ctx}.{k}: expected hex string, found {}",
                v.type_name()
            ))
        })?;
        if !is_sha256_hex(s) {
            return Err(MilestoneError::invalid(format!(
                "{ctx}.{k}: expected 64-char lowercase hex SHA-256 digest"
            )));
        }
        out.insert(k.clone(), s.to_owned());
    }
    Ok(out)
}

fn parse_unique_seeds(val: &JsonValue, ctx: &str) -> Result<Vec<u64>, MilestoneError> {
    let arr = require_array(val, ctx)?;
    if arr.is_empty() {
        return Err(MilestoneError::invalid(format!("{ctx}: must not be empty")));
    }
    let mut seeds = Vec::with_capacity(arr.len());
    let mut seen = BTreeSet::new();
    for (idx, item) in arr.iter().enumerate() {
        let seed = item.as_u64().ok_or_else(|| {
            MilestoneError::invalid(format!(
                "{ctx}[{idx}]: expected u64, found {}",
                item.type_name()
            ))
        })?;
        if !seen.insert(seed) {
            return Err(MilestoneError::invalid(format!(
                "{ctx}[{idx}]: duplicate seed {seed}"
            )));
        }
        seeds.push(seed);
    }
    Ok(seeds)
}

fn parse_direction(raw: &str, ctx: &str) -> Result<MetricDirection, MilestoneError> {
    match raw {
        "lower_is_better" => Ok(MetricDirection::LowerIsBetter),
        "higher_is_better" => Ok(MetricDirection::HigherIsBetter),
        other => Err(MilestoneError::invalid(format!(
            "{ctx}: invalid direction '{other}' (expected 'lower_is_better' or 'higher_is_better')"
        ))),
    }
}

fn parse_dimension_status(raw: &str, ctx: &str) -> Result<DimensionStatus, MilestoneError> {
    match raw {
        "active" => Ok(DimensionStatus::Active),
        "not_yet_active" => Ok(DimensionStatus::NotYetActive),
        other => Err(MilestoneError::invalid(format!(
            "{ctx}: invalid status '{other}' (expected 'active' or 'not_yet_active')"
        ))),
    }
}

fn parse_metric_status(raw: &str, ctx: &str) -> Result<MetricStatus, MilestoneError> {
    match raw {
        "TARGET_MET" => Ok(MetricStatus::TargetMet),
        "PASS" => Ok(MetricStatus::Pass),
        "FLOOR_FAIL" => Ok(MetricStatus::FloorFail),
        "INVARIANT_FAIL" => Ok(MetricStatus::InvariantFail),
        "NOT_YET_ACTIVE" => Ok(MetricStatus::NotYetActive),
        other => Err(MilestoneError::invalid(format!(
            "{ctx}: invalid metric status '{other}'"
        ))),
    }
}
