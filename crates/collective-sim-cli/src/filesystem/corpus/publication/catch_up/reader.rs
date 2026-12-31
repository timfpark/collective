//! No timeline, inventory, oracle or failure script here. Start with the
//! verified P1 binding. Only signed predecessors and public commits can
//! supply the next lookup. A proof is never submitted as a new current head.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::File;
use collective_fs::draft::reader::{PageSource, ReadError as FileError, Reader as Files, Resolved};
use collective_host::{
    CollectionStateError, CollectionVerifier, HeadRejection, Host, PeerClientError, ReadError,
};
use collective_object::{
    Cid, CollectionError, CommitBounds, ObjectBounds, ObjectRef, PolicyChainInput, PolicyChainStep,
    SignedHead, compute_signed_head_hash, decode_commit_object, decode_policy_endorsement,
    decode_signed_head, verify_signed_head,
};
use collective_transport::{Bytes, OperationId, PeerId, TransportError};

use super::super::fixture::POST;
use super::super::history::{BOUNDS, Verify, collection};
use super::super::{DRAFT, GENESIS};
use super::wire::{CERT, PROOF, TIPS};
use super::{Arm, Error, MAX_HEADS, MAX_TEMP, MAX_TREE_OBJECTS, PAUSED_PREFIX};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Fixed,
    Updated,
    PolicyGap,
    ProofGap,
    BadSignature,
    Stale,
    Conflict,
    MissingIntermediate,
    MissingRoot,
    CorruptRoot,
}

impl Outcome {
    pub fn name(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Updated => "updated",
            Self::PolicyGap => "policy_gap",
            Self::ProofGap => "proof_gap",
            Self::BadSignature => "invalid_signature",
            Self::Stale => "stale_head",
            Self::Conflict => "conflicting_heads",
            Self::MissingIntermediate => "unavailable_intermediate",
            Self::MissingRoot => "unavailable_root",
            Self::CorruptRoot => "corrupt_root",
        }
    }
}

pub(super) enum Check {
    Stay(Outcome),
    /// Newest first; one entry for each verified public commit, not refresh.
    Proved(Vec<ObjectRef>),
}

pub(super) struct Reader {
    host: Arc<Host>,
    peer: PeerId,
    arm: Arm,
    prior: SignedHead,
    selected: ObjectRef,
    paused: Option<(BoundFile, Vec<u8>)>,
    touched: BTreeSet<Cid>,
    reused: u64,
    held: usize,
    peak: usize,
}

struct BoundFile {
    root: ObjectRef,
    file: File,
}

struct Source<'a> {
    host: &'a Host,
    touched: &'a mut BTreeSet<Cid>,
    largest: &'a mut usize,
}

impl PageSource for Source<'_> {
    type Bytes = Arc<[u8]>;
    type Error = ReadError;
    const OFFER_SIBLINGS: bool = false;

    async fn fetch_page(
        &mut self,
        cid: &Cid,
        _: &[Cid],
    ) -> Result<Self::Bytes, FileError<ReadError>> {
        let object =
            self.host
                .fetch_object_bytes(cid)
                .await
                .map_err(|source| FileError::Fetch {
                    cid: cid.clone(),
                    source,
                })?;
        self.touched.insert(cid.clone());
        *self.largest = (*self.largest).max(object.raw_bytes.len());
        Ok(object.raw_bytes)
    }
}

pub(super) struct Page {
    pub outcome: Outcome,
    pub number: u64,
    pub root: Cid,
    pub bytes: Vec<u8>,
    pub completed: u64,
    pub usable: Option<u64>,
    pub resumed: Option<(Cid, Vec<u8>)>,
    pub touched: BTreeSet<Cid>,
    pub reused: u64,
    pub peak: usize,
}

fn public_root(cid: &Cid, bytes: &[u8], parent: Option<&Cid>) -> Result<ObjectRef, Error> {
    let (object, commit) = decode_commit_object(
        cid,
        bytes,
        None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        DRAFT,
    )?;
    if !commit.data_root().is_public()
        || object.links() != std::slice::from_ref(commit.data_root().cid())
        || commit.parents().iter().any(|p| !p.is_bare())
        || commit.parents().iter().map(|p| p.cid()).ne(parent)
    {
        return Err("broken public commit ancestry or directory link".into());
    }
    Ok(commit.data_root().clone())
}

fn missing(err: &ReadError) -> bool {
    matches!(
        err,
        ReadError::FetchFailed {
            last_error: PeerClientError::Transport(TransportError::NotFound),
            ..
        }
    )
}

impl Reader {
    pub async fn join(
        host: Arc<Host>,
        peer: PeerId,
        prior: SignedHead,
        arm: Arm,
    ) -> Result<Self, Error> {
        let id = collection()?;
        host.accept_policy_chain(&id, PolicyChainInput::genesis_only(GENESIS), &Verify)
            .await?;
        host.accept_head(&id, &prior, &Verify).await?;
        if prior.prev_head_hash().is_some() || prior.seq() != 1 || prior.history_index().is_some() {
            return Err("invalid starting publication".into());
        }
        let commit = host.fetch_object_bytes(prior.target_cid()).await?;
        let selected = public_root(prior.target_cid(), &commit.raw_bytes, None)?;
        let root = host.fetch_object_bytes(selected.cid()).await?;
        Directory::decode(&selected, &root.raw_bytes, DRAFT)?;
        if host.promote_readable_head(&id, &Verify, None).await? != prior {
            return Err("wrong initial pin".into());
        }
        Ok(Self {
            host,
            peer,
            arm,
            prior,
            selected,
            paused: None,
            touched: BTreeSet::new(),
            reused: 0,
            held: 0,
            peak: 0,
        })
    }

    // Logical working bytes: staged root identifiers and paused output,
    // plus the current encoded response / verified page buffers. Not RSS.
    fn sample(&mut self, scratch: usize) -> Result<(), Error> {
        self.peak = self.peak.max(self.held + scratch);
        if self.peak > MAX_TEMP {
            return Err("temporary reader budget exceeded".into());
        }
        Ok(())
    }

    async fn request(&self, op: OperationId, key: &[u8]) -> Result<Bytes, TransportError> {
        let client = self.host.peer_client();
        client
            .transport()
            .request(
                &self.peer,
                op,
                Bytes::copy_from_slice(key),
                client
                    .default_call_options()
                    .with_max_response_bytes(MAX_TEMP),
            )
            .await
    }

    pub async fn check(&mut self, pause: bool) -> Result<Check, Error> {
        if pause {
            let bound = self.bind().await?;
            let prefix = self.read(&bound, Some(0..PAUSED_PREFIX)).await?;
            self.held = prefix.len();
            self.paused = Some((bound, prefix));
        }
        if self.arm == Arm::Fixed {
            return Ok(Check::Stay(Outcome::Fixed));
        }
        let id = collection()?;
        let summary = self.request(TIPS, id.as_canonical_bytes()).await?;
        self.sample(summary.len())?;
        let mut rest = summary.as_ref();
        let mut heads = Vec::new();
        while !rest.is_empty() {
            if heads.len() == 2 {
                return Err("too many advertised candidates".into());
            }
            let (size, tail) = rest
                .split_first_chunk::<2>()
                .ok_or("truncated head length")?;
            let (raw, next) = tail
                .split_at_checked(u16::from_be_bytes(*size).into())
                .ok_or("truncated head")?;
            heads.push(decode_signed_head(raw, &BOUNDS, DRAFT)?);
            rest = next;
        }
        let tip = heads.first().ok_or("empty summary")?;
        if tip.collection_id() != &id || tip.policy_seq() != self.prior.policy_seq() + 1 {
            return Err("unsupported collection or policy window".into());
        }
        let raw = self.request(CERT, id.as_canonical_bytes()).await?;
        let cert = decode_policy_endorsement(&raw, &BOUNDS, DRAFT)?;
        if cert.collection_id() != &id || cert.policy_cid() != tip.policy_cid() {
            return Err("endorsement for a different update".into());
        }
        let policy = match self.host.fetch_object_bytes(cert.policy_cid()).await {
            Ok(policy) => policy,
            Err(err) if missing(&err) => return Ok(Check::Stay(Outcome::PolicyGap)),
            Err(err) => return Err(err.into()),
        };
        self.sample(summary.len() + raw.len() + policy.raw_bytes.len())?;
        let step = PolicyChainStep {
            raw_policy_bytes: &policy.raw_bytes,
            endorsement: &cert,
        };
        self.host
            .accept_policy_chain(&id, PolicyChainInput::new(GENESIS, &[step]), &Verify)
            .await?;
        for head in &heads {
            match self.host.accept_head(&id, head, &Verify).await {
                Ok(_) => {}
                Err(CollectionStateError::Head(HeadRejection::Conflict)) => {
                    return Ok(Check::Stay(Outcome::Conflict));
                }
                Err(CollectionStateError::Verification(CollectionError::InvalidSignature {
                    ..
                })) => return Ok(Check::Stay(Outcome::BadSignature)),
                Err(err) => return Err(err.into()),
            }
        }
        let state = self.host.collection_state(&id, &Verify).await?;
        if state.latest_verified_head.as_ref() != Some(tip)
            || state.active_readable_head.as_ref() != Some(&self.prior)
        {
            return Err("update did not preserve separate verified and readable heads".into());
        }
        if self
            .host
            .head_freshness(tip)
            .ok_or("no display clock")?
            .is_stale()
        {
            return Ok(Check::Stay(Outcome::Stale));
        }
        let chain = state.policy_chain;
        let start = compute_signed_head_hash(&self.prior, chain.active_hash_algorithm(), DRAFT)?;
        let mut current = tip.clone();
        let mut roots = Vec::new();
        for _ in 0..MAX_HEADS {
            let hash = current.prev_head_hash().ok_or("missing predecessor hash")?;
            let previous = if hash == &start {
                self.prior.clone()
            } else {
                let raw = match self.request(PROOF, hash.as_canonical_bytes()).await {
                    Ok(raw) => raw,
                    Err(TransportError::NotFound) => return Ok(Check::Stay(Outcome::ProofGap)),
                    Err(err) => return Err(err.into()),
                };
                self.sample(raw.len())?;
                let predecessor = decode_signed_head(&raw, &BOUNDS, DRAFT)?;
                let verified = verify_signed_head(
                    &predecessor,
                    &chain,
                    None,
                    &BOUNDS,
                    DRAFT,
                    |k, body, sig| Verify.verify_publisher(k, body, sig),
                )?;
                if &verified.head_hash != hash {
                    return Err("wrong signed predecessor".into());
                }
                predecessor
            };
            let contiguous = if current.policy_seq() == previous.policy_seq() {
                previous.seq().checked_add(1) == Some(current.seq())
            } else {
                previous.policy_seq().checked_add(1) == Some(current.policy_seq())
                    && current.seq() == chain.active_policy().min_head_seq()
            };
            if !contiguous || current.history_index().is_some() {
                return Err("unsupported or discontinuous head history".into());
            }
            if current.target_cid() != previous.target_cid() {
                let cid = current.target_cid();
                let block = self.host.fetch_object_bytes(cid).await?;
                let root = public_root(cid, &block.raw_bytes, Some(previous.target_cid()))?;
                self.held += root.cid().as_canonical_bytes().len();
                self.sample(block.raw_bytes.len())?;
                roots.push(root);
            }
            if hash == &start {
                return Ok(Check::Proved(roots));
            }
            current = previous;
        }
        Err("signed history exceeded the proof limit".into())
    }

    async fn select(&mut self, roots: &[ObjectRef]) -> Result<Outcome, Error> {
        let newest = roots.first().ok_or("no successor publication")?;
        let count = if self.arm == Arm::Every {
            roots.len()
        } else {
            1
        };
        for root in roots[..count].iter().rev() {
            let block = match self.host.fetch_object_bytes(root.cid()).await {
                Ok(block) => block,
                Err(err) if missing(&err) => {
                    return Ok(if root == newest {
                        Outcome::MissingRoot
                    } else {
                        Outcome::MissingIntermediate
                    });
                }
                Err(err) if err.telemetry().corrupt_rejections == 1 => {
                    if self.host.store().contains_object(root.cid()).await? {
                        return Err("corrupt root cached".into());
                    }
                    return Ok(Outcome::CorruptRoot);
                }
                Err(err) => return Err(err.into()),
            };
            self.sample(block.raw_bytes.len())?;
            Directory::decode(root, &block.raw_bytes, DRAFT)?;
            if self.arm == Arm::Every {
                let tree = self
                    .host
                    .fetch_dag_subtree_bytes(root.cid(), Some(MAX_TREE_OBJECTS))
                    .await?;
                if !tree.complete {
                    return Err("reference tree exceeded its object limit".into());
                }
                let mut largest = 0;
                let mut ids = 0;
                let mut total = 0u64;
                for cid in &tree.visited_cids {
                    ids += cid.as_canonical_bytes().len();
                    let size = self.host.store().object_size(cid).await?;
                    total += size;
                    largest = largest.max(size);
                }
                self.sample(ids + usize::try_from(largest)?)?;
                // Count a shared object once per tree. The directory was
                // fetched before the walk, not reused from another release.
                self.reused += total
                    .checked_sub(block.telemetry.bytes_fetched + tree.telemetry.bytes_fetched)
                    .ok_or("reference fetched more bytes than its verified tree")?;
            }
        }
        let installed = self
            .host
            .promote_readable_head(&collection()?, &Verify, None)
            .await?;
        // Promotion pins a target in today's host. Release only that provisional
        // claim; neither online strategy asked to keep another edition offline.
        self.host.unpin_root(installed.target_cid()).await?;
        self.selected = newest.clone();
        Ok(Outcome::Updated)
    }

    fn files<'a>(
        &'a mut self,
        root: &ObjectRef,
        largest: &'a mut usize,
    ) -> Result<Files<Source<'a>>, Error> {
        Ok(Files::from_page_source(
            root.clone(),
            DRAFT,
            Source {
                host: &self.host,
                touched: &mut self.touched,
                largest,
            },
        )?)
    }

    async fn bind(&mut self) -> Result<BoundFile, Error> {
        let mut largest = 0;
        let root = self.selected.clone();
        let Resolved::File(file) = self.files(&root, &mut largest)?.resolve(POST).await? else {
            return Err("requested post is not a file".into());
        };
        self.sample(largest)?;
        Ok(BoundFile { root, file })
    }

    async fn read(
        &mut self,
        bound: &BoundFile,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, Error> {
        let mut largest = 0;
        let bytes = self
            .files(&bound.root, &mut largest)?
            .read_file_root(&bound.file, range)
            .await?;
        self.sample(largest + bytes.len())?;
        Ok(bytes)
    }

    pub async fn open(mut self, check: Check) -> Result<Page, Error> {
        let (outcome, mut number) = match check {
            Check::Stay(reason) => (reason, 1),
            Check::Proved(roots) => (self.select(&roots).await?, 1 + roots.len() as u64),
        };
        let usable = if outcome == Outcome::Updated {
            Some(self.host.clock().now().as_nanos())
        } else {
            number = 1;
            None
        };
        self.held = self.paused.as_ref().map_or(0, |(_, prefix)| prefix.len());
        let selected = self.bind().await?;
        let bytes = self.read(&selected, None).await?;
        let completed = self.host.clock().now().as_nanos();
        let resumed = if let Some((bound, mut prefix)) = self.paused.take() {
            self.held += bytes.len();
            let suffix = self
                .read(&bound, Some(prefix.len() as u64..bound.file.byte_len()))
                .await?;
            prefix.extend(suffix);
            Some((bound.root.cid().clone(), prefix))
        } else {
            None
        };
        Ok(Page {
            outcome,
            number,
            root: selected.root.cid().clone(),
            bytes,
            completed,
            usable,
            resumed,
            touched: self.touched,
            reused: self.reused,
            peak: self.peak,
        })
    }
}
