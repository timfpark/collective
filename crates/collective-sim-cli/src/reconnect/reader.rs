//! The laptop knows its introductions and one update source, not the service
//! schedule, expected successor, eligibility or physical location of any peer.

use std::sync::Arc;

use collective_host::contact::history::{
    ContactHistory, Decision, HistoryError, KeyLoss, KeyStatus, Owner, Recovery, Route,
    SignedUpdate,
};
use collective_host::{DagNode, Host, HostCapabilities, ObjectEncryption};
use collective_object::{Cid, CompressionCodec};
use collective_runtime::{Clock, DurationNs, InstantNs};
use collective_sim::HostContext;
use collective_transport::{
    Bytes, CallOptions, ContactError, ContactRevision, ContactTimeNs, ContactUpdate, PeerId,
    PeerTransport, ScopedPeer, TransportError,
};

use super::evidence::{Channels, Notice, Statements};
use super::network::{Client, Contact, UPDATE, time};
use super::{Arm, DEADLINE, Error, LIMITS, RETURN, SLEEP};
use crate::runner::workload_host_config;

pub(super) const REQUEST_TIMEOUT: DurationNs = DurationNs::from_millis(2500);
pub(super) const BACKOFF: DurationNs = DurationNs::from_millis(100);
pub(super) const MAX_UPDATES: u8 = 3;
pub(super) const MAX_RETRIES: u8 = 1;
pub(super) const MAX_REPLY: usize = 256;
pub(super) const MAX_UPDATE_BYTES: u64 =
    (MAX_UPDATES + MAX_RETRIES) as u64 * (1 + MAX_REPLY as u64);

#[derive(Clone)]
pub(super) struct Inputs {
    pub statements: Arc<Statements>,
    pub initial: Arc<Notice>,
    pub forwarder: Arc<Notice>,
    pub loss_notice: bool,
    pub new_introduction: Option<Arc<Notice>>,
}

#[derive(PartialEq, Eq)]
pub(super) struct Verified {
    pub at: InstantNs,
    pub server: ScopedPeer,
    pub revision: ContactRevision,
    pub lineage: PeerId,
    pub previous_service: Option<ContactTimeNs>,
}

#[derive(PartialEq, Eq)]
pub(super) enum Outcome {
    Verified(Verified),
    Failed(&'static str),
}

impl Outcome {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Verified(_) => "verified",
            Self::Failed(reason) => reason,
        }
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct Pull {
    pub cursor: u8,
    pub start: InstantNs,
    pub end: InstantNs,
    pub result: &'static str,
    pub request_bytes: u64,
    pub reply_bytes: u64,
}

#[derive(PartialEq, Eq)]
pub(super) struct Observation {
    pub pin: Cid,
    pub original_service: ContactTimeNs,
    pub remembered: &'static str,
    pub outcome: Outcome,
    pub end: InstantNs,
    pub pulls: Vec<Pull>,
    pub lookups: Vec<(ScopedPeer, Option<ContactRevision>)>,
}

struct Reader<'a> {
    clock: Arc<dyn Clock>,
    history: ContactHistory<'a>,
    client: Client,
    intended: ScopedPeer,
    lookups: Vec<(ScopedPeer, Option<ContactRevision>)>,
}

impl Reader<'_> {
    async fn introduce(&mut self, contact: &Notice) -> Result<(), Error> {
        let body = contact.body();
        let now = time(&*self.clock);
        self.history
            .introduce(
                &body.subject,
                body.verification_key.clone(),
                Owner::Remote,
                now,
            )
            .await?;
        self.history
            .receive(&body.subject, &contact.update, now)
            .await?;
        self.intended = body.subject.clone();
        Ok(())
    }

    async fn resolve(&mut self) -> Result<Route, HistoryError> {
        let result = self
            .history
            .resolve(&self.intended, time(&*self.clock))
            .await;
        self.lookups.push((
            self.intended.clone(),
            result.as_ref().ok().map(|route| route.revision.clone()),
        ));
        result
    }

    async fn attempt(&mut self) -> Result<Outcome, Error> {
        let route = match self.resolve().await {
            Ok(route) => route,
            Err(HistoryError::Contact(ContactError::Expired)) => {
                return Ok(Outcome::Failed("expired"));
            }
            Err(HistoryError::Contact(ContactError::Frozen)) => {
                return Ok(Outcome::Failed("conflict"));
            }
            Err(HistoryError::Contact(ContactError::FreshEvidenceRequired)) => {
                return Ok(Outcome::Failed("missing_contact"));
            }
            Err(HistoryError::Retired) => {
                return Ok(Outcome::Failed(
                    match self.history.identity(&self.intended)?.status {
                        KeyStatus::Withdrawn => "withdrawn",
                        KeyStatus::Retired(_) => "key_loss",
                        _ => return Err("unexpected retired contact".into()),
                    },
                ));
            }
            Err(e) => return Err(e.into()),
        };
        let session = match self.client.dial(route.session_route(), DEADLINE).await {
            Ok(session) => session,
            Err(TransportError::Unreachable) => return Ok(Outcome::Failed("unreachable")),
            Err(TransportError::Rejected) => return Ok(Outcome::Failed("proof_rejected")),
            Err(TransportError::TimedOut) => return Ok(Outcome::Failed("deadline")),
            Err(e) => return Err(e.into()),
        };
        let at = self.clock.now();
        let identity = self.history.identity(&self.intended)?;
        let verified = Verified {
            at,
            server: session.verified().server().clone(),
            revision: session.verified().revision().clone(),
            lineage: identity.lineage.clone(),
            previous_service: identity.last_service,
        };
        self.history
            .record_service(&route, &session, time(&*self.clock))
            .await?;
        Ok(Outcome::Verified(verified))
    }

    async fn apply(&mut self, update: &SignedUpdate) -> Result<&'static str, Error> {
        let decision = self
            .history
            .receive(&self.intended, update, time(&*self.clock))
            .await;
        Ok(match decision {
            Ok(Decision::Contact(ContactUpdate::Installed { .. })) => "installed",
            Ok(Decision::Contact(ContactUpdate::Unchanged)) => "duplicate",
            Ok(Decision::Contact(ContactUpdate::Frozen { .. })) => "conflict",
            Ok(Decision::Withdrawn) => "withdrawn",
            Ok(Decision::Rotated) => {
                let SignedUpdate::Rotation { transition, .. } = update else {
                    return Err("rotation without a transition".into());
                };
                self.intended = transition.successor.clone();
                "rotated"
            }
            Err(HistoryError::Contact(ContactError::OlderRevision)) => "older_revision",
            Err(HistoryError::Contact(ContactError::Frozen)) => "frozen",
            Err(HistoryError::Contact(ContactError::WrongSubject)) => "wrong_subject",
            Err(HistoryError::Retired) => "retired_key",
            Err(e) => return Err(e.into()),
        })
    }

    async fn refresh(
        &mut self,
        forwarder: &Contact,
        statements: &Statements,
        pulls: &mut Vec<Pull>,
    ) -> Result<Outcome, Error> {
        self.lookups.push((
            forwarder.route.peer().clone(),
            Some(forwarder.route.record().accepted.clone()),
        ));
        let session = match self.client.dial(&forwarder.route, DEADLINE).await {
            Ok(session) => session,
            Err(TransportError::TimedOut) => return Ok(Outcome::Failed("deadline")),
            Err(TransportError::Unreachable) => return Ok(Outcome::Failed("source_unreachable")),
            Err(TransportError::Rejected) => return Ok(Outcome::Failed("source_rejected")),
            Err(e) => return Err(e.into()),
        };
        let mut cursor = 0;
        let mut retries = 0;
        while cursor < MAX_UPDATES {
            let start = self.clock.now();
            if start >= DEADLINE {
                return Ok(Outcome::Failed("deadline"));
            }
            let timeout = REQUEST_TIMEOUT.min(DEADLINE.saturating_duration_since(start));
            let reply = session
                .request(
                    &forwarder.route.peer().peer_id,
                    UPDATE,
                    Bytes::from(vec![cursor]),
                    CallOptions::new(timeout, MAX_REPLY).with_idempotent(true),
                )
                .await;
            let end = self.clock.now();
            let mut pull = Pull {
                cursor,
                start,
                end,
                result: "timeout",
                request_bytes: 0,
                reply_bytes: 0,
            };
            match reply {
                Ok(bytes) => {
                    let (&more, frame) = bytes.split_first().ok_or("empty update frame")?;
                    let update = statements
                        .decode(frame)
                        .ok_or("unrecognized update bytes")?;
                    pull.result = self.apply(update).await?;
                    pulls.push(pull);
                    match more {
                        0 => return self.attempt().await,
                        1 => cursor += 1,
                        _ => return Err("invalid update continuation".into()),
                    }
                }
                Err(TransportError::TimedOut) => {
                    pulls.push(pull);
                    if end >= DEADLINE {
                        return Ok(Outcome::Failed("deadline"));
                    }
                    if retries >= MAX_RETRIES {
                        return Ok(Outcome::Failed("update_timeout"));
                    }
                    retries += 1;
                    self.clock
                        .sleep_until(end.saturating_add(BACKOFF).min(DEADLINE))
                        .await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err("update feed exceeded the statement budget".into())
    }
}

pub(super) async fn visit(
    ctx: HostContext,
    inputs: Inputs,
    channels: Arc<Channels>,
    arm: Arm,
) -> Result<Observation, Error> {
    let clock = ctx.clock_arc();
    let host = Host::new(
        workload_host_config(ctx.peer_id().clone()),
        HostCapabilities::new(
            clock.clone(),
            ctx.rng_source_arc(),
            ctx.tasks().child_group(),
            ctx.transport_arc(),
            ctx.store_arc(),
        ),
    );
    host.start()?;
    let (retained, reference) = host.encode_dag_node(
        &DagNode::leaf(b"retained offline"),
        CompressionCodec::NONE,
        ObjectEncryption::Public,
    )?;
    let pin = reference.cid().clone();
    host.write_objects([retained], std::slice::from_ref(&pin))
        .await?;
    let mut recovery = Recovery::New;
    let intended = inputs.initial.body().subject.clone();
    let history = host
        .contact_history(
            intended.scope,
            intended.role,
            LIMITS,
            inputs.statements.clone(),
            &mut recovery,
        )
        .await?;
    let client = Client::new(&ctx, clock.clone(), intended.scope, &channels)?;
    let forwarder = Contact::new(clock.clone(), &inputs.statements, &inputs.forwarder)?;
    let mut reader = Reader {
        clock: clock.clone(),
        history,
        client,
        intended,
        lookups: Vec::new(),
    };
    reader.introduce(&inputs.initial).await?;
    let route = reader.resolve().await?;
    let before = reader.client.dial(route.session_route(), SLEEP).await?;
    let original_service = ContactTimeNs(clock.now().0);
    reader
        .history
        .record_service(&route, &before, time(&*clock))
        .await?;

    clock.sleep_until(RETURN).await;
    if clock.now() != RETURN || before.verified().check().is_ok() {
        return Err("laptop woke late or retained its old session".into());
    }
    if inputs.loss_notice {
        reader
            .history
            .retire(&reader.intended, KeyLoss::Lost)
            .await?;
    }
    let first = reader.attempt().await?;
    let remembered = first.label();
    let mut pulls = Vec::new();
    let outcome = match first {
        Outcome::Verified(_) => first,
        _ if let Some(contact) = &inputs.new_introduction => {
            reader.introduce(contact).await?;
            reader.attempt().await?
        }
        _ if arm == Arm::Scoped => {
            reader
                .refresh(&forwarder, &inputs.statements, &mut pulls)
                .await?
        }
        _ => first,
    };
    host.shutdown();
    Ok(Observation {
        pin,
        original_service,
        remembered,
        outcome,
        end: clock.now(),
        pulls,
        lookups: reader.lookups,
    })
}
