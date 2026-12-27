//! The reader gets a citation, a page request and this visit's introductions.
//! It has no scenario, fault schedule, provider directory or other stores.

use std::collections::BTreeMap;
use std::sync::Arc;

use collective_host::contact::{Contact, ContactPolicy, SearchLimits, SearchOutcome, SearchReport};
use collective_host::{
    DagTraversalError, Host, PeerClientError, ReadError, ReadTelemetry, StepError,
};
use collective_object::{Cid, ObjectError, ObjectRef};
use collective_runtime::{CancellationToken, InstantNs};
use collective_transport::{PeerId, TransportError};

use super::session::{Dialer, restrictions};
use super::{Error, GOAL};
use crate::fixture::{LibraryNavError, build_library_path_step};

pub(super) type Hints = BTreeMap<u64, Vec<Contact>>;

pub(super) struct Reader {
    host: Host,
    contacts: ContactPolicy,
    dialer: Arc<Dialer>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Verified(Vec<u8>),
    NoContact,
    Denied,
    Unavailable(Cid),
    NotListed,
    BadBytes,
    InvalidLinks,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Read {
    pub search: Option<SearchReport>,
    pub checked: Vec<(Cid, InstantNs)>,
    pub outcome: Outcome,
    pub telemetry: ReadTelemetry,
}

impl Read {
    pub fn label(&self) -> &'static str {
        match self.outcome {
            Outcome::Verified(_) => "verified_page",
            Outcome::NoContact => "no_contact",
            Outcome::Denied => "admission_denied",
            Outcome::Unavailable(_) if self.checked.is_empty() => "root_unavailable",
            Outcome::Unavailable(_) => "page_unavailable",
            Outcome::NotListed => "page_not_listed",
            Outcome::BadBytes => "bad_bytes",
            Outcome::InvalidLinks => "invalid_links",
        }
    }
}

impl Reader {
    pub fn new(host: Host, limits: SearchLimits, dialer: Arc<Dialer>) -> Result<Self, Error> {
        let contacts = host.contact_policy(
            restrictions(dialer.gate.pool),
            limits,
            dialer.gate.clone(),
            dialer.clone(),
        )?;
        Ok(Self {
            host,
            contacts,
            dialer,
        })
    }

    pub async fn read(
        &mut self,
        root: &ObjectRef,
        title: &str,
        page: u64,
        hints: &Hints,
    ) -> Result<Read, Error> {
        let mut read = self.walk(root, title, page, Vec::new()).await?;
        let Outcome::Unavailable(missing) = &read.outcome else {
            return Ok(read);
        };
        let report = self
            .contacts
            .search(hints, GOAL, &CancellationToken::new())
            .await;
        match report.outcome {
            SearchOutcome::NoContact => read.outcome = Outcome::NoContact,
            SearchOutcome::AdmissionDenied => read.outcome = Outcome::Denied,
            SearchOutcome::Cancelled => return Err("bootstrap search cancelled".into()),
            SearchOutcome::VerifiedSession => {
                let providers = self.find_providers(&report, missing).await?;
                if !providers.is_empty() {
                    self.host.set_known_peers(providers);
                    let result = self.walk(root, title, page, read.checked).await;
                    self.host.set_known_peers([]);
                    read = result?;
                }
            }
        }
        self.dialer.close();
        read.search = Some(report);
        Ok(read)
    }

    // Fixed rule for both arms: one HasObject for the first local miss on
    // each willing, rechecked neighbor. Try positive leads in that order
    // for the remainder of this path only. No recursive provider lookup.
    async fn find_providers(
        &mut self,
        report: &SearchReport,
        missing: &Cid,
    ) -> Result<Vec<PeerId>, Error> {
        let mut providers = Vec::new();
        for neighbor in &report.neighbors {
            if self.dialer.admit(neighbor).await?
                && self
                    .host
                    .peer_client()
                    .has_object(&neighbor.peer, missing)
                    .await?
                    .is_present()
            {
                providers.push(neighbor.peer.clone());
            }
        }
        Ok(providers)
    }

    async fn walk(
        &mut self,
        root: &ObjectRef,
        title: &str,
        page: u64,
        mut checked: Vec<(Cid, InstantNs)>,
    ) -> Result<Read, Error> {
        let config = self.host.config();
        let mut step = build_library_path_step(title, page, config.bounds, config.policy);
        let result = self
            .host
            .resolve_dag_path(root, |depth, node, decoded| {
                let decision = step(depth, node, decoded);
                // Preserve the first verification time of a local prefix.
                // A missing entry still proves its parent; invalid links do not.
                if depth == checked.len() && !matches!(decision, Err(StepError::InvalidObject(_))) {
                    checked.push((node.cid().clone(), self.host.clock().now()));
                }
                decision
            })
            .await;
        let (outcome, telemetry) = match result {
            Ok(path) => (
                Outcome::Verified(path.value.content().to_vec()),
                path.telemetry,
            ),
            Err(err) => {
                let telemetry = *err.telemetry();
                let outcome = match err {
                    DagTraversalError::Callback {
                        error: LibraryNavError::PageNotInBook { .. },
                        ..
                    } => Outcome::NotListed,
                    DagTraversalError::Read {
                        source:
                            ReadError::UnavailableLocally { cid, .. }
                            | ReadError::FetchFailed {
                                cid,
                                last_error: PeerClientError::Transport(TransportError::NotFound),
                                ..
                            },
                        ..
                    } => Outcome::Unavailable(cid),
                    DagTraversalError::Read {
                        source:
                            ReadError::FetchFailed {
                                last_error: PeerClientError::IntegrityMismatch { .. },
                                ..
                            },
                        ..
                    } => Outcome::BadBytes,
                    DagTraversalError::Read {
                        source:
                            ReadError::Object {
                                source: ObjectError::LinkMismatch { .. },
                                ..
                            },
                        ..
                    } => Outcome::InvalidLinks,
                    other => return Err(other.into()),
                };
                (outcome, telemetry)
            }
        };
        Ok(Read {
            search: None,
            checked,
            outcome,
            telemetry,
        })
    }
}
