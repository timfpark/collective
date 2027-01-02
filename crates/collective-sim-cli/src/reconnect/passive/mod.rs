//! Bounded reader-linkability experiment, independent of the exhaustive
//! scoped-session audit. One logical read is one retained lookup or one
//! GetObject attempt, including failed attempts. No retries or fan-out.

mod fixture;
mod observer;
#[cfg(test)]
mod tests;

use collective_runtime::{ChaCha20RngSource, DeterministicRng, DeterministicRngExt};
use collective_sim::TraceFingerprint;

use super::Error;
use crate::config::{LinkProfileConfig, sha256_hex};
use observer::{Prediction, Transcript};

pub(crate) const PEERS: usize = 20;
pub(crate) const SAMPLED: usize = 2;
pub(crate) const VISITORS: usize = 4;
pub(crate) const OFFLINE: usize = PEERS * VISITORS;
// A read in the original window, one after reset, one after switching
// collection, one unavailable page and one deadline before delivery.
pub(crate) const REMOTE_PER_PEER: usize = 3 * VISITORS + 2;
pub(crate) const OBSERVED_PER_PEER: usize = REMOTE_PER_PEER - 1;
pub(crate) const GAP: &str = "[INVARIANT_FAIL] incomplete reader privacy coverage";

#[derive(Clone)]
struct Visits {
    readers: [usize; VISITORS],
    initial: [u8; VISITORS],
    returns: [u8; VISITORS],
    orders: [[usize; VISITORS]; 3],
}

struct Schedule {
    observers: [usize; SAMPLED],
    visits: [Visits; PEERS],
}

impl Schedule {
    fn new(seed: u64) -> Self {
        let source = ChaCha20RngSource::new(seed);
        let mut sample = source.derive_chacha("reader-privacy-v1/observers");
        let mut workload = source.derive_chacha("reader-privacy-v1/visits");
        // One draw per ten peers, independently of transport. The same
        // strata become direct and Tor destinations on the mixed profile.
        let stratum = PEERS / SAMPLED;
        let observers = std::array::from_fn(|i| i * stratum + sample.gen_range_usize(0, stratum));
        let visits = std::array::from_fn(|destination| {
            let mut eligible: Vec<_> = (0..PEERS)
                .filter(|&i| i != destination && !observers.contains(&i))
                .collect();
            workload.shuffle(&mut eligible);
            let initial = std::array::from_fn(|_| workload.next_u64_below(2) as u8);
            Visits {
                readers: std::array::from_fn(|i| eligible[i]),
                initial,
                returns: initial.map(|page| page ^ u8::from(workload.gen_bool_ratio(1, 32))),
                orders: std::array::from_fn(|_| {
                    let mut order = std::array::from_fn(|i| i);
                    workload.shuffle(&mut order);
                    order
                }),
            }
        });
        Self { observers, visits }
    }

    fn digest(&self, seed: u64) -> String {
        let mut bytes = seed.to_le_bytes().to_vec();
        bytes.extend(self.observers.map(|i| i as u8));
        for visit in &self.visits {
            bytes.extend(visit.readers.map(|i| i as u8));
            bytes.extend(visit.initial);
            bytes.extend(visit.returns);
            bytes.extend(visit.orders.into_iter().flatten().map(|i| i as u8));
        }
        sha256_hex(&bytes)
    }
}

pub(crate) fn input_digest(seed: u64) -> String {
    Schedule::new(seed).digest(seed)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Reuse,
    Reset,
    Switch,
    Unavailable,
    TimedOut,
}

#[derive(PartialEq, Eq)]
struct Attempt {
    visitor: usize,
    phase: Phase,
}

#[derive(PartialEq, Eq)]
struct Run {
    transcripts: Vec<Transcript>,
    answers: Vec<Vec<Attempt>>,
    offline: u64,
    offline_requests: u64,
    circuits: u64,
    trace: TraceFingerprint,
}

/// The only result crossing into product evidence. Histogram bin i counts
/// observed remote reads with i+1 indistinguishable earlier visitors.
#[derive(Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub offline: u64,
    pub offline_requests: u64,
    pub remote: u64,
    pub unavailable: u64,
    pub censored: u64,
    pub circuits: u64,
    pub reused: u64,
    pub linked_after_reset: u64,
    pub linked_after_switch: u64,
    pub anonymity: [u64; VISITORS],
    pub incorrect: u64,
}

fn evaluate(
    run: &Run,
    sampled: &[usize; SAMPLED],
    predictions: &[Vec<Prediction>],
) -> Result<Counts, Error> {
    let mut counts = Counts {
        offline: run.offline,
        offline_requests: run.offline_requests,
        circuits: run.circuits,
        ..Counts::default()
    };
    for attempt in run.answers.iter().flatten() {
        counts.remote += 1;
        counts.unavailable += u64::from(attempt.phase == Phase::Unavailable);
        counts.censored += u64::from(attempt.phase == Phase::TimedOut);
    }
    if predictions.len() != sampled.len() || run.transcripts.len() != sampled.len() {
        return Err(GAP.into());
    }
    for ((&peer, guesses), tape) in sampled.iter().zip(predictions).zip(&run.transcripts) {
        // This fixture serializes each destination independently. Only the
        // final, timed-out call was not dispatched to its listener.
        let (last, delivered) = run.answers[peer].split_last().ok_or(GAP)?;
        if last.phase != Phase::TimedOut || guesses.len() != delivered.len() {
            return Err(GAP.into());
        }
        for (i, (guess, actual)) in guesses.iter().zip(delivered).enumerate() {
            counts.anonymity[guess.candidates - 1] += 1;
            counts.incorrect += u64::from(guess.visitor.is_some_and(|i| i != actual.visitor));
            if tape.seen_before(i) {
                match actual.phase {
                    Phase::Reuse => counts.reused += 1,
                    Phase::Reset => counts.linked_after_reset += 1,
                    Phase::Switch => counts.linked_after_switch += 1,
                    Phase::Unavailable => {}
                    Phase::TimedOut => return Err(GAP.into()),
                }
            }
        }
    }
    Ok(counts)
}

fn checked_replay(first: &Run, replay: &Run) -> Result<Vec<Vec<Prediction>>, Error> {
    let predictions = observer::predict(&first.transcripts)?;
    if first != replay || predictions != observer::predict(&replay.transcripts)? {
        return Err("[INVARIANT_FAIL] reader privacy replay mismatch".into());
    }
    Ok(predictions)
}

pub(crate) fn measure(profile: &LinkProfileConfig, seed: u64) -> Result<(Counts, String), Error> {
    let schedule = Schedule::new(seed);
    let first = fixture::run(profile, seed, &schedule)?;
    let replay = fixture::run(profile, seed, &schedule)?;
    let predictions = checked_replay(&first, &replay)?;
    let counts = evaluate(&first, &schedule.observers, &predictions)?;
    Ok((counts, first.trace.to_hex()))
}
