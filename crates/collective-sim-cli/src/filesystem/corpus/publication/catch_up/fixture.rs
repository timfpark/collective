//! Driver-only answers. The first two releases and private saves are the
//! publication trial's. Repeat the personal-web edits with a numbered heading so
//! a later correction cannot accidentally warm an entire earlier tree.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_host::CollectionVerifier;
use collective_object::{
    Cid, ConflictBounds, HeadVersion, ObjectBounds, PolicyChainInput, PolicyChainStep,
    PublisherSignature, SignatureBytes, SignedHead, SignedHeadParams, VerifiedPolicyChain,
    compute_signed_head_hash, decode_governance_fork_conflict, encode_policy_endorsement,
    encode_signed_head, signed_head_signing_transcript, verify_policy_chain,
};
use collective_runtime::{DurationNs, InstantNs};
use collective_sim::{DEFAULT_SCENARIO_EPOCH_UNIX_SECS, HostId, HostState, Simulator};
use collective_storage::LocalStore;
use collective_transport::Bytes;

use super::super::fixture::{POST, Plan, Release};
use super::super::history::{BOUNDS, Verify, collection, ticket};
use super::super::{self as publication, DRAFT, GENESIS, Site};
use super::wire::Grant;
use super::{Case, Error, Fault, Json, object, ready, sha256_hex};
use crate::filesystem::corpus::graph::Objects;
use crate::filesystem::corpus::{Answer, Node, Op, Request, Workload, personal_web};

const SUCCESSOR: &[u8] = include_bytes!(
    "../../../../../../../spec/vectors/draft-collection-conflict-v0/fixtures/ctx-b-p1a.bin"
);
const CERTIFICATES: &[u8] = include_bytes!(
    "../../../../../../../spec/vectors/draft-collection-conflict-v0/valid/governance-fork-conflict-1of2-default.bin"
);
const EPOCH: u64 = DEFAULT_SCENARIO_EPOCH_UNIX_SECS;

pub(super) struct Trial {
    pub case: Case,
    pub plan: Plan,
    pub releases: Vec<Release>,
    pub heads: Vec<SignedHead>,
    pub grant: Arc<Grant>,
    pub path: BTreeSet<Cid>,
    pub inputs: Json,
}

fn blog(plan: &Plan, missed: usize) -> Result<Vec<Release>, Error> {
    let mut releases = plan.releases.to_vec();
    let mut story = Workload::default();
    let [_, correction, heading, undo_heading, undo_year, ..] =
        personal_web::blog(&mut story, false)?;
    let cycle = [heading, undo_heading, undo_year, correction];
    let rows = |i: usize| {
        let mut rows = story.checkpoints[i]
            .image
            .entries()
            .collect::<BTreeMap<_, _>>();
        rows.insert("blog/next.html".into(), Node::file(b"Next\n".to_vec()));
        rows
    };
    let mut previous = rows(correction);
    for n in 3..=missed + 1 {
        let mut files = rows(cycle[(n - 3) % cycle.len()]);
        let path = format!("blog/{POST}");
        let Some(Node::File(post)) = files.get(&path) else {
            return Err("missing generated post".into());
        };
        let mut bytes = format!("<p>Update {n}</p>\n").into_bytes();
        bytes.extend_from_slice(&post.range(0..post.len()));
        files.insert(path, Node::file(bytes));
        let prior = releases.last().ok_or("missing previous publication")?;
        releases.push(Release::approved(
            &files,
            Some((&previous, prior)),
            "",
            false,
        )?);
        previous = files;
    }
    Ok(releases)
}

fn sign(
    chain: &VerifiedPolicyChain,
    previous: Option<&SignedHead>,
    target: &Cid,
    issued: u64,
    stale: bool,
) -> Result<SignedHead, Error> {
    let policy = chain.active_policy();
    let signer = policy.publisher_keys().first().ok_or("no fixture signer")?;
    let mut params = SignedHeadParams {
        head_version: HeadVersion::DRAFT_V1,
        collection_id: chain.collection_id().clone(),
        policy_cid: chain.active_policy_cid().clone(),
        policy_seq: chain.active_policy_seq(),
        seq: previous
            .filter(|h| h.policy_seq() == chain.active_policy_seq())
            .map_or(policy.min_head_seq(), |h| h.seq() + 1),
        prev_head_hash: previous
            .map(|h| compute_signed_head_hash(h, chain.active_hash_algorithm(), DRAFT))
            .transpose()?,
        target_cid: target.clone(),
        history_index: None,
        issued_at: Some(issued),
        valid_until: stale.then_some(issued + 1),
        publisher_signatures: vec![PublisherSignature {
            public_key: signer.clone(),
            signature: SignatureBytes::from_slice(&[0; 32], &BOUNDS)?,
        }],
    };
    let body = signed_head_signing_transcript(&SignedHead::new(params.clone(), &BOUNDS, DRAFT)?);
    params.publisher_signatures[0].signature =
        SignatureBytes::from_slice(ticket(signer, &body).digest(), &BOUNDS)?;
    Ok(SignedHead::new(params, &BOUNDS, DRAFT)?)
}

impl Case {
    fn spacing(self) -> u64 {
        self.days * 86_400 / (self.missed as u64 + 1)
    }

    fn save_at(self, i: usize) -> u64 {
        self.spacing() * i as u64 / (self.skipped as u64 + 1)
    }
}

impl Trial {
    pub fn new(case: Case) -> Result<Self, Error> {
        let plan = Plan::new(publication::Case {
            tiny: false,
            skipped: case.skipped,
            archive: false,
        })?;
        plan.audit()?;
        let releases = blog(&plan, case.missed)?;
        let newest = releases.last().ok_or("no public releases")?;
        if case.fault == Fault::MidRead {
            let first = &releases[0].post;
            let cut = super::PAUSED_PREFIX as usize;
            if first[..cut] == newest.post[..cut] || first[cut..] == newest.post[cut..first.len()] {
                return Err("a mixed-root read could pass the page oracle".into());
            }
        }
        let path = Request {
            target: case.missed,
            path: POST.into(),
            op: Op::Read,
            expected: Answer::Bytes(newest.post.clone()),
            fault: None,
        }
        .planned_lookups(&newest.tree)?
        .into_iter()
        .collect();
        let mut objects = Objects::new();
        for release in &releases {
            plan.audit_commit(&release.commit, &release.grant[&release.commit], release)?
                .require_clean()?;
            objects.extend(release.grant.clone());
        }

        // Select just the approved A successor and its detached certificate,
        // never the rival from the conflict test vector.
        let certificates = decode_governance_fork_conflict(
            CERTIFICATES,
            &BOUNDS,
            &ConflictBounds::DRAFT_DEFAULT,
            DRAFT,
        )?;
        let cert = certificates
            .endorsements()
            .iter()
            .find(|c| c.policy_cid().verify_raw_bytes(SUCCESSOR).is_ok())
            .ok_or("no endorsement for the policy step")?;
        let certificate = encode_policy_endorsement(cert, &BOUNDS, DRAFT)?;
        let mut chain = verify_policy_chain(
            &collection()?,
            PolicyChainInput::genesis_only(GENESIS),
            None,
            &ObjectBounds::DRAFT_DEFAULT,
            &BOUNDS,
            DRAFT,
            |k, body, sig| Verify.verify_governance(k, body, sig),
        )?;
        let mut heads = vec![sign(&chain, None, &releases[0].commit, EPOCH, false)?];
        chain.verify_and_append(
            PolicyChainStep {
                raw_policy_bytes: SUCCESSOR,
                endorsement: cert,
            },
            &ObjectBounds::DRAFT_DEFAULT,
            &BOUNDS,
            DRAFT,
            |k, body, sig| Verify.verify_governance(k, body, sig),
        )?;
        objects.insert(cert.policy_cid().clone(), Arc::from(SUCCESSOR));
        // One refresh in the new epoch leaves the publication number at 1.
        let spacing = case.spacing();
        heads.push(sign(
            &chain,
            heads.last(),
            &releases[0].commit,
            EPOCH + spacing,
            false,
        )?);
        for (i, release) in releases.iter().enumerate().skip(1) {
            heads.push(sign(
                &chain,
                heads.last(),
                &release.commit,
                EPOCH + spacing * i as u64,
                i == case.missed && case.fault == Fault::Stale,
            )?);
        }

        let tip = heads.last().ok_or("no latest head")?;
        let mut summary = Vec::new();
        let mut append = |head| -> Result<(), Error> {
            let raw = encode_signed_head(head, &BOUNDS, DRAFT)?;
            summary.extend_from_slice(&u16::try_from(raw.len())?.to_be_bytes());
            summary.extend(raw);
            Ok(())
        };
        append(tip)?;
        if case.fault == Fault::Conflict {
            let rival = sign(
                &chain,
                Some(&heads[heads.len() - 2]),
                &newest.commit,
                tip.issued_at().ok_or("missing fixture timestamp")? + 1,
                false,
            )?;
            append(&rival)?;
        }
        if case.fault == Fault::BadSignature {
            *summary.last_mut().ok_or("empty head")? ^= 1;
        }
        let mut proofs = BTreeMap::new();
        let mut ordered_heads = Vec::new();
        for (i, head) in heads.iter().enumerate() {
            let raw = encode_signed_head(head, &BOUNDS, DRAFT)?;
            plan.check_raw(&raw)?;
            let hash = compute_signed_head_hash(head, chain.active_hash_algorithm(), DRAFT)?;
            ordered_heads.push(object([
                (
                    "at_s",
                    Json::uint(head.issued_at().ok_or("missing head time")? - EPOCH),
                ),
                ("policy_seq", Json::uint(head.policy_seq())),
                ("seq", Json::uint(head.seq())),
                ("target", Json::string(head.target_cid().to_text())),
                ("body", Json::string(hash.to_hex())),
                ("signed_sha256", Json::string(sha256_hex(&raw))),
            ]));
            if i > 0 && i + 1 < heads.len() {
                proofs.insert(hash.as_canonical_bytes().to_vec(), Bytes::from(raw));
            }
        }
        let mut withheld = BTreeSet::new();
        match case.fault {
            Fault::Intermediate => {
                for cid in releases[1].tree.objects.keys() {
                    if !releases[0].tree.objects.contains_key(cid)
                        && !newest.tree.objects.contains_key(cid)
                    {
                        withheld.insert(cid.clone());
                    }
                }
                if !withheld.contains(releases[1].tree.root.cid()) {
                    return Err("no intermediate-only tree to withhold".into());
                }
            }
            Fault::Root => {
                withheld.insert(newest.tree.root.cid().clone());
            }
            Fault::Policy => {
                withheld.insert(cert.policy_cid().clone());
            }
            _ => {}
        }
        let missing_proof = (case.fault == Fault::Proof)
            .then(|| compute_signed_head_hash(&heads[2], chain.active_hash_algorithm(), DRAFT))
            .transpose()?;
        for (cid, raw) in &objects {
            cid.verify_raw_bytes(raw)?;
            if plan.private.contains(cid) {
                return Err("draft-only object in grant".into());
            }
            plan.check_raw(raw)?;
        }
        plan.check_raw(&summary)?;
        plan.check_raw(&certificate)?;
        let inputs = object([
            ("days", Json::uint(case.days)),
            ("missed_publications", Json::uint(case.missed as u64)),
            ("skipped_private_saves", Json::uint(case.skipped as u64)),
            ("fault", Json::string(case.fault.name())),
            (
                "ordered_saves",
                Json::Array(
                    plan.saves
                        .iter()
                        .enumerate()
                        .map(|(i, save)| {
                            object([
                                ("at_s", Json::uint(case.save_at(i))),
                                ("folder_sha256", Json::string(save.tree.digest())),
                                (
                                    "note_sha256",
                                    Json::string(sha256_hex(save.note.as_bytes())),
                                ),
                            ])
                        })
                        .collect(),
                ),
            ),
            ("ordered_heads", Json::Array(ordered_heads)),
            (
                "publications",
                Json::Array(
                    releases
                        .iter()
                        .map(|r| {
                            object([
                                ("number", Json::uint(r.number)),
                                ("commit", Json::string(r.commit.to_text())),
                                ("root", Json::string(r.tree.root.cid().to_text())),
                                ("tree_sha256", Json::string(r.tree.digest())),
                                ("post_sha256", Json::string(sha256_hex(&r.post))),
                            ])
                        })
                        .collect(),
                ),
            ),
            ("endorsement_sha256", Json::string(sha256_hex(&certificate))),
            ("summary_sha256", Json::string(sha256_hex(&summary))),
            (
                "withheld",
                Json::Array(withheld.iter().map(|c| Json::string(c.to_text())).collect()),
            ),
            (
                "missing_proof",
                missing_proof
                    .as_ref()
                    .map_or(Json::Null, |h| Json::string(h.to_hex())),
            ),
        ]);
        let grant = Arc::new(Grant {
            id: collection()?.as_canonical_bytes().to_vec(),
            summary: summary.into(),
            certificate: certificate.into(),
            proofs,
            missing_proof,
            objects,
            withheld,
        });
        Ok(Self {
            case,
            plan,
            releases,
            heads,
            grant,
            path,
            inputs,
        })
    }

    pub fn newest(&self) -> &Release {
        &self.releases[self.case.missed]
    }

    /// All notices fall in the absence. There is no queue of notifications
    /// or server-side subscription to replay on wake.
    pub fn publish(
        &self,
        sim: &mut Simulator,
        sam: &mut Site,
        reader: HostId,
    ) -> Result<(), Error> {
        Plan::select(sam.ctx.store(), &self.plan.saves[0], &self.releases[0])?;
        for i in 1..self.plan.saves.len() {
            let at = self.case.save_at(i);
            sim.run_until(InstantNs(DurationNs::from_secs(at).0))?;
            ready(sam.save(&self.plan, i))?;
        }
        let store = sam.ctx.store();
        Plan::select(
            store,
            self.plan.saves.last().ok_or("no selected save")?,
            &self.releases[1],
        )?;
        for (head, release) in self.heads[1..].iter().zip(&self.releases) {
            let at = head.issued_at().ok_or("missing publication time")? - EPOCH;
            sim.run_until(InstantNs(DurationNs::from_secs(at).0))?;
            if sim.host_state(reader)? != HostState::Sleeping
                || head.target_cid() != &release.commit
            {
                return Err("reader awake or wrong target at publication".into());
            }
            ready(async {
                for (cid, bytes) in &release.grant {
                    store.put_object(cid, bytes.clone()).await?;
                }
                Ok(())
            })?;
        }
        ready(async {
            store
                .put_object(&Cid::from_draft_sha256(SUCCESSOR), Arc::from(SUCCESSOR))
                .await?;
            store.flush().await?;
            Ok(())
        })
    }
}
