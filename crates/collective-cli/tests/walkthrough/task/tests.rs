use super::*;

const MANIFEST: &[u8] = include_bytes!("../../../../../scenarios/walkthrough/day1-public.json");
const TRACE: &[u8] =
    include_bytes!("../../../../../scenarios/walkthrough/synthetic/day1-public-linux.json");

fn inputs() -> (Value, Value) {
    (
        serde_json::from_slice(MANIFEST).unwrap(),
        serde_json::from_slice(TRACE).unwrap(),
    )
}

fn steps(plan: &mut Value) -> &mut Vec<Value> {
    plan["task"]["phases"][0]["steps"].as_array_mut().unwrap()
}

fn events(trace: &mut Value) -> &mut Vec<Value> {
    trace["phases"][0]["events"].as_array_mut().unwrap()
}

// Bind edited test traces to the edited plan so the digest alone can't
// mask a missing semantic check.
fn edited(plan: &Value, trace: &Value) -> Result<Value, String> {
    let bytes = serde_json::to_vec(plan).unwrap();
    let mut trace = trace.clone();
    trace["walkthrough_manifest_sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
    replay(&bytes, &serde_json::to_vec(&trace).unwrap())
}

#[test]
fn standalone_visit_counts_the_prompt_open_once_and_separates_the_owner() {
    let report = replay(MANIFEST, TRACE).unwrap();
    assert_eq!(report["install_to_first_page_steps"], 4);
    assert_eq!(report["owner_actions"], 3);
    let visitor: Vec<_> = report["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|step| step["actor"] == "newcomer")
        .map(|step| step["id"].as_str().unwrap())
        .collect();
    assert_eq!(visitor, ["install", "copy-link", "join", "open"]);
    assert_eq!(
        report["walkthrough_manifest_sha256"],
        format!("{:x}", Sha256::digest(MANIFEST))
    );

    let (plan, mut trace) = inputs();
    trace["platform"] = json!("macos");
    trace["ci_scripted_duration_ms"] = json!(57);
    let report = edited(&plan, &trace).unwrap();
    assert_eq!(report["platform"], "macos");
    assert_eq!(report["ci_scripted_duration_ms"], 57);
    assert_eq!(report.get("human_completion_rate"), Some(&Value::Null));
    assert_eq!(report.get("human_ttfp_p50_s"), Some(&Value::Null));
}

#[test]
fn each_extra_command_prompt_and_manual_prerequisite_costs_an_action() {
    for (index, action) in [
        (
            5,
            json!({"rubric_category": "cli_command", "argv": ["collective", "--version"]}),
        ),
        (
            4,
            json!({"rubric_category": "config_edit", "setting": "add_install_directory_to_path"}),
        ),
        (
            3,
            json!({"rubric_category": "setup_or_mount", "task": "create_install_directory"}),
        ),
        (
            3,
            json!({"rubric_category": "prompt_response", "prompt": "installer", "answer": "y"}),
        ),
        (
            3,
            json!({"rubric_category": "manual_action", "task": "locate_download"}),
        ),
        (
            3,
            json!({"rubric_category": "open_file", "target": "quickstart"}),
        ),
    ] {
        let (mut plan, mut trace) = inputs();
        steps(&mut plan).insert(
            index,
            json!({
                "id": "extra", "actor": "newcomer", "action": action,
                "expect": "complete", "step_count": 1
            }),
        );
        assert!(edited(&plan, &trace).is_err());
        events(&mut trace).insert(
            index,
            json!({
                "id": "extra", "actor": "newcomer", "action": action, "observation": "complete"
            }),
        );
        assert_eq!(
            edited(&plan, &trace).unwrap()["install_to_first_page_steps"],
            5
        );
    }
}

#[test]
fn transfer_counts_each_value_not_the_number_of_transfer_events() {
    let (mut plan, mut trace) = inputs();
    let artifacts = json!(["public_link", "page_path", "peer_address"]);
    steps(&mut plan)[4]["action"]["transferred_artifacts"] = artifacts.clone();
    events(&mut trace)[4]["action"]["transferred_artifacts"] = artifacts;
    assert!(edited(&plan, &trace).unwrap_err().contains("step_count"));
    steps(&mut plan)[4]["step_count"] = json!(3);
    assert_eq!(
        edited(&plan, &trace).unwrap()["install_to_first_page_steps"],
        6
    );
}

#[test]
fn refuses_disguised_actions_even_when_plan_and_trace_agree() {
    for (index, field, value) in [
        (
            5,
            "argv",
            json!(["sh", "-c", "collective join @public_link"]),
        ),
        (
            5,
            "argv",
            json!(["collective", "join", "@public_link", "--version"]),
        ),
        (
            5,
            "argv",
            json!(["collective", "join", "@public_link; collective status"]),
        ),
        (6, "argv", json!(["open", "town/page-07.txt\nstatus"])),
        (6, "rubric_category", json!("cli_command")),
        (3, "rubric_category", json!("helper")),
        (3, "script", json!("install and configure")),
        (2, "answer", json!("y\nstatus")),
        (4, "transferred_artifacts", json!([])),
        (4, "transferred_artifacts", json!(["public_link page_path"])),
        (4, "transferred_artifacts", json!(["page_path"])),
    ] {
        let (mut plan, mut trace) = inputs();
        steps(&mut plan)[index]["action"][field] = value.clone();
        events(&mut trace)[index]["action"][field] = value;
        assert!(edited(&plan, &trace).is_err(), "accepted {index}/{field}");
    }
}

#[test]
fn setup_cannot_preconfigure_or_impersonate_the_newcomer() {
    for (field, value) in [
        ("newcomer", json!("already_installed")),
        ("owner", json!("same_account")),
        (
            "remote_setup",
            json!({"dataset": "town-v1", "target": "newcomer"}),
        ),
        (
            "remote_setup",
            json!({"dataset": "town-v1", "target": "owner", "argv": ["collective", "host"]}),
        ),
    ] {
        let (mut plan, mut trace) = inputs();
        plan["task"]["preconditions"][field] = value.clone();
        trace["preconditions"][field] = value;
        assert!(edited(&plan, &trace).is_err());
    }
    for actor in ["owner", "remote_setup"] {
        let (mut plan, mut trace) = inputs();
        steps(&mut plan)[3]["actor"] = json!(actor);
        events(&mut trace)[3]["actor"] = json!(actor);
        assert!(edited(&plan, &trace).is_err());
    }
}

#[test]
fn enforces_versions_provenance_and_scope_before_counting() {
    let (plan, trace) = inputs();
    let duplicate = std::str::from_utf8(MANIFEST).unwrap().replacen(
        "\"schema_version\": 1",
        "\"schema_version\": 2, \"schema_version\": 1",
        1,
    );
    assert!(parse::<Manifest>(duplicate.as_bytes(), "manifest").is_err());
    let mut changed = MANIFEST.to_vec();
    changed.push(b'\n');
    assert!(replay(&changed, TRACE).is_err());
    for (field, value) in [
        ("schema_version", json!(2)),
        ("task_version", json!(0)),
        ("rubric", json!("other")),
        ("total", json!(4)),
    ] {
        let mut invalid = plan.clone();
        invalid[field] = value;
        assert!(edited(&invalid, &trace).is_err());
    }
    for (field, value) in [
        ("schema_version", json!(2)),
        ("platform", json!("any")),
        ("source", json!("real_machine")),
        ("human_ttfp_p50_s", json!(1)),
    ] {
        let mut invalid = trace.clone();
        invalid[field] = value;
        assert!(edited(&plan, &invalid).is_err());
    }
    for (scope, reason) in [
        ("real_machine", "separate evidence"),
        ("future_unsupported", "unsupported"),
    ] {
        let mut unsupported = plan.clone();
        unsupported["task"] = json!({"scope": scope});
        assert!(edited(&unsupported, &trace).unwrap_err().contains(reason));
    }
}

#[test]
fn refuses_partial_duplicate_and_reordered_actions() {
    let (mut plan, trace) = inputs();
    steps(&mut plan)[3]
        .as_object_mut()
        .unwrap()
        .remove("step_count");
    assert!(edited(&plan, &trace).is_err());

    let (mut plan, mut trace) = inputs();
    steps(&mut plan)[3]["id"] = json!("owner-install");
    events(&mut trace)[3]["id"] = json!("owner-install");
    assert!(edited(&plan, &trace).is_err());

    let (mut plan, mut trace) = inputs();
    events(&mut trace).swap(2, 3);
    assert!(edited(&plan, &trace).is_err());
    events(&mut trace).swap(2, 3);
    steps(&mut plan).pop();
    assert!(edited(&plan, &trace).is_err());
    events(&mut trace).pop();
    assert!(edited(&plan, &trace).unwrap_err().contains("incomplete"));
}

#[test]
fn checks_file_bytes_and_each_root_receipt_on_independent_streams() {
    let (plan, trace) = inputs();
    let mut bad_bytes = trace.clone();
    events(&mut bad_bytes)[6]["observation"]["terminal"]["stdout_bytes"] = json!(b"1890");
    assert!(edited(&plan, &bad_bytes).unwrap_err().contains("stdout"));
    let mut unverified = trace.clone();
    events(&mut unverified)[6]["observation"]["terminal"]["stderr"] = json!("[/] reader> ");
    assert!(edited(&plan, &unverified).unwrap_err().contains("stderr"));
    for index in [5, 6] {
        let mut old_prompt = trace.clone();
        let stderr = &mut events(&mut old_prompt)[index]["observation"]["terminal"]["stderr"];
        *stderr = json!(stderr.as_str().unwrap().replace("[/] reader> ", "reader> "));
        assert!(edited(&plan, &old_prompt).unwrap_err().contains("stderr"));

        let mut wrong_root = trace.clone();
        let stderr = &mut events(&mut wrong_root)[index]["observation"]["terminal"]["stderr"];
        let root = plan["task"]["target"]["root"].as_str().unwrap();
        *stderr = json!(stderr.as_str().unwrap().replace(root, "other"));
        assert!(edited(&plan, &wrong_root).unwrap_err().contains("stderr"));
    }
}

#[test]
fn offline_lookup_needs_isolation_and_a_failure_is_not_a_shorter_read() {
    let (mut plan, mut trace) = inputs();
    let mut step = steps(&mut plan).pop().unwrap();
    let mut event = events(&mut trace).pop().unwrap();
    step["action"]["argv"] = json!(["open", "town/absent.txt"]);
    step["expect"] = json!("name_absent");
    event["action"] = step["action"].clone();
    let root = plan["task"]["target"]["root"].as_str().unwrap();
    event["observation"] = json!({"terminal": {
        "stdout_bytes": [],
        "stderr": format!(
            "No such name in the verified directory. List it with 'ls' and check spelling and case. (exit 3)\n\
             Edition: {root}\nDRAFT PUBLIC | Local cache; 0 peer requests\n[/] reader> "
        )
    }});
    plan["task"]["phases"]
        .as_array_mut()
        .unwrap()
        .push(json!({"network": "offline", "steps": [step]}));
    trace["phases"].as_array_mut().unwrap().push(json!({
        "network": {"offline": {
            "transports_disabled": true, "connections_closed": true, "peer_requests_total": 0
        }},
        "events": [event]
    }));
    let report = edited(&plan, &trace).unwrap();
    assert_eq!(report["failure"], "name_absent");
    assert_eq!(report["newcomer_actions"], 4);
    assert_eq!(
        report.get("install_to_first_page_steps"),
        Some(&Value::Null)
    );
    for (field, value) in [
        ("connections_closed", json!(false)),
        ("transports_disabled", json!(false)),
        ("peer_requests_total", json!(1)),
    ] {
        let mut unsafe_trace = trace.clone();
        unsafe_trace["phases"][1]["network"]["offline"][field] = value;
        assert!(edited(&plan, &unsafe_trace).is_err());
    }
}
