use super::*;

fn sample(trial: &Trial, wait: u64) -> Json {
    let axes = trial.axes;
    let objects = axes.objects;
    object([
        (
            "measurements",
            object([
                (
                    "mean_durable_bytes",
                    Json::uint(3 * axes.logical + 100 * objects),
                ),
                (
                    "interface_bytes",
                    Json::uint(4 * axes.logical + 2 * trial.requested + axes.peers),
                ),
                ("requests", Json::uint(10 * objects + axes.hours)),
                ("placement_ns", Json::uint(100 * axes.logical)),
                ("uplink_queue_wait_ns", Json::uint(wait)),
            ]),
        ),
        (
            "objects_pulled_by_slot",
            object([("1", Json::uint(objects)), ("2", Json::uint(objects))]),
        ),
        ("verified_reads", Json::uint(4)),
        ("budget_stops", Json::uint(0)),
        ("retries", Json::uint(0)),
        ("failures", object([("failed_passes", Json::uint(0))])),
    ])
}

#[test]
fn held_back_queue_miss_cannot_refit_or_be_hidden_by_another_seed() -> Result<(), Error> {
    let (trials, _) = trials()?;
    let mut cells = trials
        .iter()
        .map(|(&id, trial)| (id, sample(trial, 0)))
        .collect();
    let mut fit = Calibration::default();
    fit.compare(1000, &trials, &cells)?;
    assert!(!fit.unsupported);
    let storage = field(field(&fit.runs[0], "outputs")?, "mean_durable_bytes")?;
    assert_eq!(
        field(storage, "overlap_delta_within_uncertainty")?,
        &Json::Bool(true)
    );
    cells.insert("check_shape", sample(&trials["check_shape"], 5_000_000));
    fit.compare(1001, &trials, &cells)?;
    assert!(fit.unsupported);
    let queue = field(field(&fit.runs[1], "outputs")?, "uplink_queue_wait_ns")?;
    let comparison = field(field(queue, "comparisons")?, "check_shape")?;
    assert_eq!(field(comparison, "prediction")?.as_f64(), Some(0.0));
    assert_eq!(field(comparison, "within_limit")?, &Json::Bool(false));
    assert_eq!(field(queue, "overlap_rank_changed")?, &Json::Bool(true));
    cells.insert("check_shape", sample(&trials["check_shape"], 0));
    fit.compare(1002, &trials, &cells)?;
    let report = fit.finish("test");
    assert_eq!(
        field(&report, "overlap_status")?.as_str(),
        Some("unsupported")
    );
    assert!(field(&report, "promoted_candidate")?.is_null());
    Ok(())
}

#[test]
fn changed_actions_or_failures_veto_matching_costs() -> Result<(), Error> {
    let (trials, _) = trials()?;
    for (field_name, changed) in [
        ("budget_stops", Json::uint(1)),
        ("failures", object([("failed_passes", Json::uint(1))])),
    ] {
        let mut cells: BTreeMap<_, _> = trials
            .iter()
            .map(|(&id, trial)| (id, sample(trial, 0)))
            .collect();
        let Json::Object(row) = cells.get_mut("check_size").unwrap() else {
            unreachable!()
        };
        row.insert(field_name.to_string(), changed);
        let mut fit = Calibration::default();
        fit.compare(1000, &trials, &cells)?;
        assert!(fit.unsupported);
        assert_eq!(fit.worst, [0; OUTPUTS.len()]);
        cells.remove("check_shape");
        assert!(fit.compare(1001, &trials, &cells).is_err());
    }
    Ok(())
}
