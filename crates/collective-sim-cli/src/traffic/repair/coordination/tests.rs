use super::*;
use crate::config::{LoadedLinkProfile, LoadedScenario};
use crate::runner::run_single_seed;
use crate::traffic::repair::SCENARIO;
use collective_object::Cid;
use std::path::Path;

#[test]
fn independent_repairs_race_for_one_loss_only_when_both_desktops_are_awake() -> Result<(), Error> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scenarios");
    let source = LoadedScenario::from_path(&root.join(format!("smoke/{SCENARIO}.json")))?;
    for name in ["direct", "tor", "dual"] {
        let link = LoadedLinkProfile::from_path(&root.join(format!("profiles/{name}.json")))?;
        for case in ["simultaneous", "shifted"] {
            let trial = fixture::Trial::new(&source, 1000, case)?;
            let a = Observation::new(&trial, &link.config, 1000, Arm::Independent)?;
            let r = &a.run;
            assert_eq!(
                r.result,
                run_single_seed(&trial.manifest, &link.config, 1000)?
            );
            let gaps = &r.score.opportunities;
            assert_eq!(gaps.len(), 3);
            assert!(
                gaps.iter()
                    .all(|o| o.missing == 1 && o.trigger == "departure" && !o.missed())
            );
            let redundant = r.score.rows.iter().filter(|r| r.redundant).count();
            assert_eq!(a.overlapping_loss(), case == "simultaneous");
            assert_eq!(redundant > 0, case == "simultaneous");
            assert_eq!(a.excess > 0, case == "simultaneous");
        }
    }
    Ok(())
}

#[test]
fn an_offer_never_extends_to_another_root_host_or_expiry_instant() {
    let local = policy::Local::default();
    let root = Cid::from_draft_sha256(b"current");
    let other = Cid::from_draft_sha256(b"later");
    local.begin(&root, 1, true);
    let end = 1 + policy::LIFETIME;
    assert_eq!(local.remaining(&root, end - 1), 1);
    assert_eq!(local.remaining(&other, end - 1), 0);
    assert_eq!(policy::Local::default().remaining(&root, end - 1), 0);
    assert_eq!(local.remaining(&root, end), 0);
    local.begin(&other, end, false);
    assert_eq!(local.remaining(&other, end), 0);
}

#[test]
fn savings_cannot_excuse_a_regression_or_missing_evidence() {
    let mut screen = Screen {
        a: 100,
        candidate: 70,
        ..Screen::default()
    };
    assert!(screen.passes(true));
    assert!(!screen.passes(false));
    screen.candidate += 1;
    assert!(!screen.passes(true));
    screen.candidate = 0;
    screen.regressions = 1;
    assert!(!screen.passes(true));
    assert!(!Screen::default().passes(true));
}
