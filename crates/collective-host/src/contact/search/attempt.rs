//! One bounded round. Work and reply buffers stay with the caller so even
//! partially received, cancelled replies are charged to the same search.

use collective_runtime::{CancellationToken, InstantNs, select_biased, select_biased_all};
use collective_transport::TransportError;

use super::{Action, Context, Exclusion, Permission, ScopedSessions, Work};
use crate::contact::{ContactBounds, ContactCall, Referrals, ScopedSession};

pub(super) struct Round<'a> {
    pub ctx: &'a Context,
    pub sessions: &'a dyn ScopedSessions,
    pub reader: &'a Permission,
    pub cancel: &'a CancellationToken,
    pub attempt_bytes: usize,
}

pub(super) struct Attempt {
    pub work: Work,
    pub reply: Referrals,
    pub started: bool,
    pub result: Option<Result<(InstantNs, Permission), TransportError>>,
    deadline: InstantNs,
}

impl Attempt {
    pub fn new(
        work: Work,
        deadline: InstantNs,
        count: usize,
        bytes: usize,
        bounds: ContactBounds,
    ) -> Self {
        Self {
            work,
            reply: Referrals::new(count, bytes, bounds),
            started: false,
            result: None,
            deadline,
        }
    }

    async fn execute(&mut self, round: &Round<'_>) -> bool {
        let ctx = round.ctx;
        let hint = &self.work.hint;
        let peer = match ctx.check(&hint.contact, hint.referred) {
            Ok(peer) => peer,
            Err(reason) => {
                if matches!(reason, Exclusion::Denied) {
                    self.result = Some(Err(TransportError::Rejected));
                }
                return false;
            }
        };
        let call = ContactCall {
            deadline: self.deadline.min(peer.until).min(round.reader.until),
            cancel: ctx.withdrawn.child_token(),
            attempt_bytes: round.attempt_bytes,
        };
        let _guard = call.cancel.drop_guard();
        let exchange = async {
            round.check()?;
            self.started = true;
            let mut session = round.sessions.open(&hint.contact, &call).await?;
            let verify = |session: &dyn ScopedSession| {
                let reader = round.check()?;
                if session.verified_contact() != Some(&hint.contact) {
                    return Err(TransportError::MalformedResponse);
                }
                let now = ctx.clock.now();
                let mut proof = session
                    .admission()
                    .filter(|p| p.current(now))
                    .ok_or(TransportError::Rejected)?;
                let current = ctx
                    .check(&hint.contact, hint.referred)
                    .map_err(|_| TransportError::Rejected)?;
                proof.until = proof
                    .until
                    .min(current.until)
                    .min(peer.until)
                    .min(reader.until);
                if !peer.current(now) {
                    return Err(TransportError::Rejected);
                }
                if now >= call.deadline {
                    return Err(TransportError::TimedOut);
                }
                Ok(proof)
            };
            let mut proof = verify(&*session)?;
            if self.reply.remaining_contacts() > 0 && self.reply.remaining_bytes() > 0 {
                select_biased! {
                    _ = proof.revoked.cancelled() => Err(TransportError::Rejected),
                    _ = ctx.clock.sleep_until(proof.until) => Err(TransportError::Rejected),
                    result = session.introductions(&call, &mut self.reply) => result,
                }?;
                proof.until = proof.until.min(verify(&*session)?.until);
            }
            Ok((ctx.clock.now(), proof))
        };
        let result = select_biased! {
            _ = peer.revoked.cancelled() => Err(TransportError::Rejected),
            _ = ctx.clock.sleep_until(peer.until) => Err(TransportError::Rejected),
            _ = ctx.clock.sleep_until(self.deadline) => Err(TransportError::TimedOut),
            result = exchange => result,
        };
        if matches!(result, Err(TransportError::Cancelled)) {
            round.cancel.cancel();
        }
        if ctx.clock.now() >= ctx.expiry(&hint.contact) {
            return false;
        }
        let verified = result.is_ok();
        self.result = Some(result);
        verified
    }
}

impl Round<'_> {
    fn check(&self) -> Result<Permission, TransportError> {
        if self.ctx.withdrawn.is_cancelled() || self.cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        if !self.reader.current(self.ctx.clock.now()) {
            return Err(TransportError::Rejected);
        }
        self.ctx
            .permit(Action::Search)
            .ok_or(TransportError::Rejected)
    }

    pub async fn run(&self, batch: &mut [Attempt], needed: usize) {
        let mut running: Vec<_> = batch
            .iter_mut()
            .map(|job| Box::pin(job.execute(self)))
            .collect();
        let mut verified = 0;
        while !running.is_empty() && verified < needed && !self.cancel.is_cancelled() {
            let (_, success, remaining) = select_biased_all(running).await;
            verified += usize::from(success);
            running = remaining;
        }
    }
}
