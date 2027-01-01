//! ADR 0012 section 2b, reader reference v1. The candidate names are the
//! listener's own earlier visitors, not a roster of simulated machines.

use collective_object::Cid;
use collective_runtime::{DurationNs, InstantNs};
use collective_transport::{PeerContext, TransportError, TransportKind};

use super::{Error, GAP, OBSERVED_PER_PEER, SAMPLED, VISITORS};

const LOOKBACK: DurationNs = DurationNs::from_secs(10);

#[derive(PartialEq, Eq)]
enum Handle {
    Direct([u8; 16]),
    Window([u8; 32]),
}

#[derive(PartialEq, Eq)]
struct Arrival {
    handle: Handle,
    page: Cid,
    at: InstantNs,
}

/// Created only at sampled listeners. Never serialize or debug-print this.
#[derive(Default, PartialEq, Eq)]
pub(super) struct Transcript(Vec<Arrival>);

impl Transcript {
    pub(super) fn receive(
        &mut self,
        ctx: &PeerContext,
        page: &Cid,
        at: InstantNs,
    ) -> Result<(), TransportError> {
        let reject = TransportError::Rejected;
        if self.0.len() == VISITORS + OBSERVED_PER_PEER
            || self.0.last().is_some_and(|last| at < last.at)
        {
            return Err(reject);
        }
        // The unscoped direct fixture supplies random endpoint labels, never
        // the simulator's eight-byte slots. Tor admits only a proved window.
        let handle = match (ctx.transport(), ctx.source(), ctx.peer_id()) {
            (TransportKind::Sim, Some(address), None) => {
                Handle::Direct(address.as_bytes().try_into().map_err(|_| reject)?)
            }
            (TransportKind::Tor, None, Some(window)) => {
                Handle::Window(window.as_bytes().try_into().map_err(|_| reject)?)
            }
            _ => return Err(reject),
        };
        self.0.push(Arrival {
            handle,
            page: page.clone(),
            at,
        });
        Ok(())
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn seen_before(&self, request: usize) -> bool {
        let index = VISITORS + request;
        self.0[..index]
            .iter()
            .any(|p| p.handle == self.0[index].handle)
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct Prediction {
    pub visitor: Option<usize>,
    pub candidates: usize,
}

/// Exact endpoint/window equality first. Otherwise use the calibrated
/// singleton rule on the two shared public pages. No match leaves the
/// whole local cohort possible. Never break ties with arrival order.
fn link(prior: &[Arrival], request: &Arrival) -> Prediction {
    if let Some(i) = prior.iter().position(|p| p.handle == request.handle) {
        return Prediction {
            visitor: Some(i),
            candidates: 1,
        };
    }
    let mut matches = prior
        .iter()
        .enumerate()
        .filter(|(_, p)| p.page == request.page && request.at <= p.at.saturating_add(LOOKBACK));
    let first = matches.next().map(|(i, _)| i);
    let candidates = if first.is_some() {
        1 + matches.count()
    } else {
        prior.len()
    };
    Prediction {
        visitor: first.filter(|_| candidates == 1),
        candidates,
    }
}

pub(super) fn predict(tapes: &[Transcript]) -> Result<Vec<Vec<Prediction>>, Error> {
    if tapes.len() != SAMPLED {
        return Err(GAP.into());
    }
    tapes
        .iter()
        .map(|tape| {
            if tape.len() != VISITORS + OBSERVED_PER_PEER {
                return Err(GAP.into());
            }
            let (prior, requests) = tape.0.split_at(VISITORS);
            if prior
                .iter()
                .enumerate()
                .any(|(i, p)| prior[..i].iter().any(|other| other.handle == p.handle))
            {
                return Err(GAP.into());
            }
            Ok(requests
                .iter()
                .map(|request| link(prior, request))
                .collect())
        })
        .collect()
}

#[test]
fn reader_privacy_does_not_link_a_stale_page_repeat() {
    let prior = std::array::from_fn::<_, VISITORS, _>(|i| Arrival {
        handle: Handle::Window([i as u8; 32]),
        page: Cid::from_draft_sha256(&[u8::from(i == 0)]),
        at: InstantNs::ZERO,
    });
    let mut repeat = Arrival {
        handle: Handle::Window([9; 32]),
        page: prior[0].page.clone(),
        at: InstantNs::ZERO.saturating_add(LOOKBACK),
    };
    assert_eq!(link(&prior, &repeat).visitor, Some(0));
    repeat.at = repeat.at.saturating_add(DurationNs::from_nanos(1));
    let stale = link(&prior, &repeat);
    assert_eq!((stale.visitor, stale.candidates), (None, VISITORS));
}
