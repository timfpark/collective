//! FSX-16/17/18: freeze the questions before building the retrieval graph.
//! Only the fault injector and post-read audit may consult the complete proof.

use collective_fs::draft::catalog::PAGE_SIZE;

use super::combined::GAP;
use super::manifests::PERIOD;
use super::{
    Case, Edit, Error, Fault, Op, Origin, PATCH, Request, SCAN, Source, WINDOW, Workload, splice,
};

const LAST: &str = "item-000256";
// Both lengths end a repeated group whether the anchor fires at 8 or 16.
// FSX-18 needs occurrence 257 to leave the adaptive flat manifest.
pub(super) fn populate(w: &mut Workload, adaptive: bool) -> Result<(), Error> {
    let cut = if adaptive { 256 } else { 32 } * WINDOW;
    let base = w.add(
        "repeated",
        Origin::Import(vec![(SCAN, Source::Text(PERIOD, cut / PERIOD.len()))]),
    )?;
    let file = w.add(
        "anchored",
        Origin::Change(base, splice(SCAN, cut, 0, PATCH)),
    )?;
    w.add(
        "undo-tail",
        Origin::Change(file, splice(SCAN, cut, PATCH.len(), "")),
    )?;
    let names = w.add("names-256", Origin::Catalog(256))?;
    let wide = w.add(
        "names-257",
        Origin::Change(names, Edit::Create(LAST, Source::Text("last", 1))),
    )?;
    w.add("undo-name", Origin::Change(wide, Edit::Remove(LAST)))?;
    Ok(())
}

pub(super) fn schedule(w: &mut Workload) -> Result<(), Error> {
    // Run the one-object controls before any overlap can change jitter draws.
    for (target, checkpoint) in w.checkpoints.iter().enumerate() {
        w.requests.push(Request {
            target,
            path: String::new(),
            op: Op::List(None),
            expected: checkpoint.image.answer("", &Op::List(None))?,
            fault: None,
        });
    }
    let mut historical = None;
    for (target, checkpoint) in w.checkpoints.iter().enumerate() {
        let mut ask = |path: &str, op: Op, fault| -> Result<(), Error> {
            w.requests.push(Request {
                target,
                path: path.into(),
                expected: checkpoint.image.answer(path, &op)?,
                op,
                fault,
            });
            Ok(())
        };
        match checkpoint.id {
            "names-257" => {
                ask("", Op::List(Some(PAGE_SIZE)), None)?;
                for name in ["item-000127", LAST, GAP] {
                    ask(name, Op::Lookup, None)?;
                }
                for fault in [
                    Fault::Missing,
                    Fault::Corrupt,
                    Fault::DropOnce,
                    Fault::Interrupt,
                ] {
                    ask(GAP, Op::Lookup, Some(fault))?;
                }
            }
            "anchored" => {
                historical = Some(target);
                ask(SCAN, Op::Range(0..WINDOW, "file_prefix"), None)?;
                let end = checkpoint.inventory.largest.1;
                let crossing = end - PATCH.len() - WINDOW / 2..end;
                for (label, fault) in [
                    ("sibling_seek", None),
                    ("missing_index", Some(Fault::Missing)),
                    ("corrupt_index", Some(Fault::Corrupt)),
                ] {
                    ask(SCAN, Op::Range(crossing.clone(), label), fault)?;
                }
                ask(SCAN, Op::Read, Some(Fault::Corrupt))?;
            }
            _ => {}
        }
    }
    let target = historical.ok_or("missing anchored file citation")?;
    w.requests.push(Request {
        target,
        path: SCAN.into(),
        op: Op::Read,
        expected: w.checkpoints[target].image.answer(SCAN, &Op::Read)?,
        fault: None,
    });
    Ok(())
}

pub(super) enum FaultPoint {
    Last,
    LeftNeighbor,
    LastIndex,
}

impl FaultPoint {
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Last => "last_required",
            Self::LeftNeighbor => "left_gap_leaf",
            Self::LastIndex => "last_intersecting_index_page",
        }
    }
}

impl Request {
    pub(super) fn fault_point(&self, case: Case) -> FaultPoint {
        match (case, &self.op, self.fault) {
            (Case::Parallel | Case::Batch, Op::Lookup, Some(Fault::DropOnce)) => {
                FaultPoint::LeftNeighbor
            }
            (Case::Parallel | Case::Batch, Op::Range(..), Some(_)) => FaultPoint::LastIndex,
            _ => FaultPoint::Last,
        }
    }
}
