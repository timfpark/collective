use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;

use collective_object::WriteEncryption;

use super::config::sha256_hex;
use super::fixture::{Book, Collection, Page};
use super::harness::{
    BIN_PATH, TempTestDir, TestJson, assert_compare_succeeded, repo_root, run_cli, sha256_hex_file,
};

type Row = BTreeMap<String, TestJson>;

// Rebuild both siblings and the unrelated book independently of the driver.
fn expected_path(number: u64) -> [TestJson; 3] {
    let page = |text| {
        Page::from_text(text)
            .encode_draft_object(WriteEncryption::None)
            .unwrap()
    };
    let town = Book::new(
        "Town history",
        BTreeMap::from([
            (7, page("1890\n").public_ref()),
            (8, page("1891\n").public_ref()),
        ]),
    );
    let book = town.encode_draft_object(WriteEncryption::None).unwrap();
    let atlas = Book::new("Atlas", BTreeMap::from([(7, page("North\n").public_ref())]))
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    let root = Collection::empty()
        .with_book("Atlas", atlas.public_ref())
        .with_book("Town history", book.public_ref())
        .encode_draft_object(WriteEncryption::None)
        .unwrap();
    [root.cid(), book.cid(), town.page(number).unwrap().cid()]
        .map(|cid| TestJson::Str(cid.to_text()))
}

fn check_traffic(row: &Row, limits: &Row, direct: bool, exchange: bool) {
    let mut wire = 0;
    let mut control = 0;
    let mut messages = 0;
    let mut peers = BTreeSet::new();
    for event in row["events"].arr() {
        let e = event.obj();
        peers.insert(e["peer"].as_str());
        let tx = e["request_bytes"].as_u64();
        let rx = e["reply_bytes"].as_u64();
        wire += tx + rx;
        assert_eq!(
            e["route"].as_str(),
            if direct { "direct-tcp" } else { "tor" }
        );
        if tx == 0 {
            assert!(e["selected_path"].is_null());
            assert_eq!(e["result"].as_str(), "unreachable");
        } else {
            assert_eq!(
                e["selected_path"].as_str(),
                if direct { "sim" } else { "tor" }
            );
        }
        let op = e["op"].as_str();
        if op != "v1.object.get" {
            assert!(
                matches!(op, "bootstrap.open" | "v1.object.has")
                    || (exchange && op == "bootstrap.introduce")
            );
            control += tx + rx;
            messages += u64::from(tx > 0) + u64::from(rx > 0);
        }
    }
    assert_eq!(peers.len() as u64, row["peers_tried"].as_u64());
    assert_eq!(wire, row["wire_bytes"].as_u64());
    assert_eq!(control, row["control_bytes"].as_u64());
    assert_eq!(messages, row["control_messages"].as_u64());
    if !row["search"].is_null() {
        let search = row["search"].obj();
        if !direct && !row["supplied"].arr().is_empty() {
            let rejected = search["sources"]
                .arr()
                .iter()
                .find(|s| s.obj()["source"].as_u64() == 3)
                .unwrap()
                .obj();
            assert!(rejected["contacts"].as_u64() > 0);
            assert_eq!(rejected["accepted"].as_u64(), 0);
            assert_eq!(rejected["attempts"].as_u64(), 0);
        }
        assert!(search["elapsed_ns"].as_u64() <= limits["search_timeout_ns"].as_u64());
        assert!(search["attempts"].as_u64() <= limits["max_attempts"].as_u64());
        assert!(search["charged_bytes"].as_u64() <= limits["max_control_bytes"].as_u64());
        assert_eq!(
            search["sources"]
                .arr()
                .iter()
                .map(|s| s.obj()["attempts"].as_u64())
                .sum::<u64>(),
            search["attempts"].as_u64()
        );
    }
}

fn check_anchor(control: &Row, exchange: &Row, path: &[TestJson]) {
    assert!(!control["eligible_neighbor_ns"].is_null());
    assert!(control["verified_root_ns"].is_null());
    assert_eq!(control["outcome"].as_str(), "root_unavailable");
    assert!(
        control["events"]
            .arr()
            .iter()
            .all(|e| e.obj()["cid"].is_null())
    );

    assert!(exchange["verified_root_ns"].as_u64() > exchange["eligible_neighbor_ns"].as_u64());
    assert!(exchange["verified_page_ns"].as_u64() > exchange["verified_root_ns"].as_u64());
    assert_eq!(exchange["verified_path"].arr(), path);
    assert_eq!(exchange["page_sha256"].as_str(), sha256_hex(b"1890\n"));
    let events: Vec<_> = exchange["events"].arr().iter().map(TestJson::obj).collect();
    let probe = events
        .iter()
        .find(|e| e["op"].as_str() == "v1.object.has")
        .unwrap();
    assert_eq!(probe["cid"], path[0]);
    let peer = &probe["peer"];
    assert!(
        !exchange["supplied"]
            .arr()
            .iter()
            .any(|h| &h.obj()["peer"] == peer)
    );
    let intro = events
        .iter()
        .position(|e| e["referrals"].arr().contains(peer))
        .unwrap();
    assert!(
        events[..=intro]
            .iter()
            .all(|e| &e["peer"] != peer && e["cid"].is_null())
    );
    let gets = events
        .iter()
        .filter(|e| e["op"].as_str() == "v1.object.get")
        .map(|e| &e["cid"]);
    assert!(gets.eq(path));
}

fn check_replacement(visits: &[TestJson], path: &[TestJson]) {
    let [lost, supplied, asleep, returning, retained] = visits else {
        panic!("missing visit")
    };
    for v in [lost.obj(), asleep.obj()] {
        assert_eq!(v["outcome"].as_str(), "no_contact");
        assert!(v["eligible_neighbor_ns"].is_null());
        assert!(v["search"].obj()["retries"].as_u64() > 0);
        assert!(v["search"].obj()["charged_bytes"].as_u64() > 0);
    }
    assert_eq!(supplied.obj()["verified_path"].arr(), path);
    let sources = supplied.obj()["sources"].obj();
    assert_eq!(sources["distinct_sources"].as_u64(), 2);
    assert_eq!(sources["accepted_contacts"].as_u64(), 3);
    assert_eq!(sources["largest_source_share"].as_f64(), 2.0 / 3.0);
    assert_eq!(
        supplied.obj()["search"].obj()["neighbors"].arr()[0].obj()["source"].as_u64(),
        2
    );
    assert!(asleep.obj()["supplied"].arr().is_empty());
    assert!(returning.obj()["supplied"].arr().is_empty());
    let returning = returning.obj();
    let next = expected_path(8);
    assert_eq!(returning["verified_path"].arr(), &next);
    assert_eq!(returning["local_hits"].as_u64(), 2);
    assert_eq!(returning["verified_root_ns"].as_u64(), 0);
    assert!(returning["verified_page_ns"].as_u64() > 0);
    assert!(
        returning["events"]
            .arr()
            .iter()
            .filter(|e| !e.obj()["cid"].is_null())
            .all(|e| e.obj()["cid"] == next[2])
    );
    let retained = retained.obj();
    assert_eq!(retained["verified_path"].arr(), path);
    assert_eq!(retained["local_hits"].as_u64(), 3);
    assert!(retained["search"].is_null());
    assert!(retained["events"].arr().is_empty());
    assert_eq!(retained["wire_bytes"].as_u64(), 0);
}

// Two seeds, one cold start per case. Neither the successful replacement nor
// the two later successes with a warm cache belong in the primary sample.
fn check_scores(profile: &Row, private: bool) {
    let cases = profile["cases"].obj();
    let scores = profile["cold_start"].obj();
    let n = if private { 12 } else { 11 };
    for (arm, pages) in [("hints_only", 0), ("bounded_exchange", 1)] {
        let cold: Vec<_> = cases
            .values()
            .flat_map(TestJson::arr)
            .map(|p| p.obj()[arm].obj()["visits"].arr()[0].obj())
            .collect();
        let pooled = scores[arm].obj();
        let metrics = profile["across_seeds"].obj()[arm].obj();
        assert_eq!(pooled["eligible_attempts"].as_u64(), 2 * n);
        for (metric, numerator) in [
            ("eligible_peer_rate", 8),
            ("verified_root_rate", 3 + pages),
            ("verified_page_rate", pages),
        ] {
            assert_eq!(pooled[metric].as_f64(), numerator as f64 / n as f64);
            let pairs = metrics[metric].obj()["per_seed_counts"].arr();
            assert_eq!(pairs.len(), 2);
            for counts in pairs {
                assert_eq!(counts.arr()[0].as_u64(), numerator);
                assert_eq!(counts.arr()[1].as_u64(), n);
            }
        }
        assert_eq!(pooled["failed_attempts"].as_u64(), 2 * (n - pages));
        assert_eq!(pooled["failures"].obj()["bad_bytes"].as_u64(), 4);
        for field in [
            "peers_tried",
            "wire_bytes",
            "control_messages",
            "control_bytes",
        ] {
            let total: u64 = cold.iter().map(|visit| visit[field].as_u64()).sum();
            assert_eq!(pooled[field].as_u64(), total);
        }
        assert!(pooled["dials"].as_u64() > pooled["peers_tried"].as_u64());
        assert!(pooled["search_retries"].as_u64() > 0);
        let none =
            cases["no_hints"].arr()[0].obj()[arm].obj()["visits"].arr()[0].obj()["sources"].obj();
        assert_eq!(none["distinct_sources"].as_u64(), 0);
        assert!(none["largest_source_share"].is_null());
        assert!(pooled["p50_censored"].as_bool() && pooled["p95_censored"].as_bool());
        assert_eq!(pooled["latency_unmeasurable"].as_bool(), pages == 0);
        if pages == 0 {
            assert!(pooled["p50_ns"].is_null() && pooled["p95_ns"].is_null());
        } else {
            let mut times: Vec<_> = cold
                .iter()
                .filter(|v| v["outcome"].as_str() == "verified_page")
                .map(|v| v["verified_page_ns"].as_u64())
                .collect();
            assert_eq!(times.len(), 2);
            times.sort_unstable();
            assert_eq!(pooled["p50_ns"].as_u64(), times[0]);
            assert_eq!(pooled["p95_ns"].as_u64(), times[1]);
        }
    }
    let change = scores["paired_verified_page_rate"].obj();
    assert_eq!(change["classification"].as_str(), "INSUFFICIENT_SEEDS");
    assert_eq!(change["median_pp"].as_f64(), 100.0 / n as f64);
    assert_eq!(change["wilcoxon_p_two_sided"].as_f64(), 0.5);
}

#[test]
fn bootstrap_replays_observable_introductions_and_verified_reads_across_processes() {
    let temp = TempTestDir::new("bootstrap");
    let run = |name| {
        let path = temp.path(name);
        let output = Command::new(BIN_PATH)
            .current_dir(repo_root())
            .args(["bootstrap-experiment", "--seeds", "1004,1000", "--output"])
            .arg(&path)
            .output()
            .unwrap();
        assert_compare_succeeded("bootstrap-experiment", &output);
        fs::read_to_string(path).unwrap()
    };
    let data = run("first.json");
    assert_eq!(data, run("replay.json"));
    let json = TestJson::parse_and_assert_canonical_key_order(&data);
    let report = json.obj();
    let path = expected_path(7);
    for name in ["direct", "tor", "dual"] {
        let profile = report["profiles"].obj()[name].obj();
        assert_eq!(
            profile["link_profile_sha256"].as_str(),
            sha256_hex_file(&repo_root().join(format!("scenarios/profiles/{name}.json")))
        );
        check_scores(profile, name == "dual");
        let cases = profile["cases"].obj();
        for case in ["surviving_anchor", "replacement", "biased_cycle"] {
            assert!(cases.contains_key(case));
        }
        for (case, pairs) in cases {
            assert_eq!(pairs.arr().len(), 2);
            for (pair, seed) in pairs.arr().iter().zip([1004, 1000]) {
                let pair = pair.obj();
                assert_eq!(pair["seed"].as_u64(), seed);
                if case != "invalid_links" {
                    assert_eq!(pair["root_cid"], path[0]);
                }
                let visits = |arm: &str| pair[arm].obj()["visits"].arr();
                let control = visits("hints_only");
                let exchange = visits("bounded_exchange");
                assert_eq!(control.len(), exchange.len());
                for (a, b) in control.iter().zip(exchange) {
                    for field in ["start_ns", "page", "supplied"] {
                        assert_eq!(a.obj()[field], b.obj()[field]);
                    }
                    check_traffic(a.obj(), report["conditions"].obj(), name == "direct", false);
                    check_traffic(b.obj(), report["conditions"].obj(), name == "direct", true);
                }
                match case.as_str() {
                    "surviving_anchor" => check_anchor(control[0].obj(), exchange[0].obj(), &path),
                    "replacement" => {
                        check_replacement(control, &path);
                        check_replacement(exchange, &path);
                    }
                    "biased_cycle" => {
                        let row = exchange[0].obj();
                        assert_eq!(row["outcome"].as_str(), "root_unavailable");
                        let introductions: Vec<_> = row["events"]
                            .arr()
                            .iter()
                            .map(TestJson::obj)
                            .filter(|e| !e["referrals"].arr().is_empty())
                            .collect();
                        let [anchor, second] = introductions.as_slice() else {
                            panic!("cycle not exercised")
                        };
                        assert!(anchor["referrals"].arr().contains(&second["peer"]));
                        assert!(second["referrals"].arr().contains(&anchor["peer"]));
                        assert!(
                            row["events"]
                                .arr()
                                .iter()
                                .any(|e| e.obj()["result"].as_str() == "unreachable"
                                    && e.obj()["request_bytes"].as_u64() > 0)
                        );
                        assert!(row["search"].obj()["retries"].as_u64() > 0);
                    }
                    _ => {}
                }
            }
        }
        for (case, outcome, checked) in [
            ("no_hints", "no_contact", 0),
            ("outbound_only", "no_contact", 0),
            ("no_holder", "root_unavailable", 0),
            ("missing_page", "page_unavailable", 2),
            ("not_listed", "page_not_listed", 2),
            ("invalid_links", "invalid_links", 0),
            ("corrupt_root", "bad_bytes", 0),
            ("corrupt_page", "bad_bytes", 2),
        ] {
            for arm in ["hints_only", "bounded_exchange"] {
                let row = cases[case].arr()[0].obj()[arm].obj()["visits"].arr()[0].obj();
                assert_eq!(row["outcome"].as_str(), outcome);
                assert_eq!(row["verified_path"].arr(), &path[..checked]);
                assert!(row["verified_page_ns"].is_null());
                assert_eq!(
                    row["corrupt_rejections"].as_u64(),
                    u64::from(outcome == "bad_bytes")
                );
            }
        }
        if name == "dual" {
            let row =
                cases["denied"].arr()[0].obj()["bounded_exchange"].obj()["visits"].arr()[0].obj();
            assert_eq!(row["outcome"].as_str(), "admission_denied");
            assert!(
                row["events"]
                    .arr()
                    .iter()
                    .all(|e| e.obj()["op"].as_str() == "bootstrap.open"
                        && e.obj()["reply_bytes"].as_u64() == 0)
            );
        }
    }
}

#[test]
fn bootstrap_cannot_run_protected_seeds_or_select_a_scorecard_scenario() {
    for arg in [
        "holdout",
        "--seeds=90000",
        "--scenario=stage1-opening-speed",
    ] {
        assert_eq!(
            run_cli(&["bootstrap-experiment", arg]).status.code(),
            Some(2)
        );
    }
}
