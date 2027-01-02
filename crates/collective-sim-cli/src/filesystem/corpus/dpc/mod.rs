//! DPC-5. Freeze a logical fixture before encoding; share immutable archives,
//! never hosts, caches or measurements, between independent network runs.

mod codec;
mod evidence;
mod fixture;
mod grants;
#[cfg(test)]
mod interop;
mod local;
mod network;
mod reads;
mod report;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use collective_object::{Cid, ObjectKey};
use collective_storage::pin_record_bytes;
use sha2::{Digest, Sha256};

use super::compression::Codec;
use super::graph::Objects;
use super::{Edit, Error, Json, MIB, Origin, hash, object};
use crate::recipient::AUDIENCES;
use codec::{BOUNDS, CIPHER, Policy};
pub(crate) use evidence::Args;
use fixture::{FAMILY, Files, Inputs, group, parent};
use grants::Grants;

type Result<T> = std::result::Result<T, Error>;
const CODECS: [Codec; 3] = [Codec::None, Codec::Lz4, Codec::Brotli];
const GROUPS: [&str; 5] = ["blog", "dense", "mixed", "access", "all"];
const HOSTS: usize = 6;
const COPIES: usize = 3;
const BUDGET: u64 = 128 << 20;
const INITIAL_S: u64 = 600;
const EDIT_S: u64 = 120;
const REPAIR_S: u64 = 165;
const WIDTH: usize = 4;
const USEFUL_PERCENT: u64 = 5;
const P95_PERCENT: u64 = 5;
const P95_NS: u64 = 1_000_000;

fn count(n: usize) -> Json {
    Json::uint(n as u64)
}

fn ratio(bytes: u64, useful: u64) -> Json {
    Json::opt_float((useful != 0).then(|| bytes as f64 / useful as f64))
}

fn review() -> Json {
    object([
        ("status", Json::string("missing")),
        ("independent_human", Json::Bool(false)),
        (
            "scope",
            Json::string(
                "composition, private compression policy, key handling, recipient anonymity and observable metadata",
            ),
        ),
        (
            "visible",
            Json::string("links, reuse, lengths, headers, slot counts and request timing"),
        ),
        ("durable_shortlist", Json::Array(vec![])),
        (
            "reason",
            Json::string(
                "unaudited CTX implementation; neither complete HPKE envelope has independent review or anonymity evidence",
            ),
        ),
    ])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Recipients {
    Public,
    MlKem(usize),
    XWing(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Arm {
    codec: Codec,
    recipients: Recipients,
}

impl Arm {
    fn matrix() -> impl Iterator<Item = Self> {
        CODECS.into_iter().flat_map(|codec| {
            [Recipients::Public]
                .into_iter()
                .chain(AUDIENCES.map(Recipients::MlKem))
                .chain(AUDIENCES.map(Recipients::XWing))
                .map(move |recipients| Self { codec, recipients })
        })
    }

    fn policy(self) -> Policy {
        Policy {
            codec: self.codec,
            private: self.recipients != Recipients::Public,
        }
    }

    fn audience(self) -> (&'static str, usize) {
        match self.recipients {
            Recipients::Public => ("none", 0),
            Recipients::MlKem(n) => ("mlkem768", n),
            Recipients::XWing(n) => ("xwing", n),
        }
    }

    fn id(self) -> String {
        let (kem, n) = self.audience();
        if n == 0 {
            format!("public-{}", self.codec.name())
        } else {
            format!("orion_ctx-{kem}-{n}-{}", self.codec.name())
        }
    }

    fn json(self) -> Json {
        let private = self.policy().private;
        let (kem, n) = self.audience();
        let role = match (private, self.codec == Codec::None) {
            (false, true) => "public_uncompressed",
            (false, false) => "public_compressed",
            (true, true) => "private_uncompressed",
            (true, false) => "private_adaptive",
        };
        object([
            ("id", Json::string(self.id())),
            ("role", Json::string(role)),
            ("codec", Json::string(self.codec.name())),
            ("settings", Json::string(self.codec.settings())),
            (
                "encryption",
                Json::string(if private { CIPHER.id() } else { "none" }),
            ),
            ("kem", Json::string(kem)),
            ("initial_readers", count(n)),
            ("experiment_only", Json::Bool(true)),
            ("durable_eligibility", Json::string("blocked")),
        ])
    }
}

struct Step {
    id: &'static str,
    pins: Vec<Cid>,
    members: BTreeSet<Cid>,
    new: Vec<Cid>,
    edit: bool,
    useful: u64,
    change: u64,
}

struct Trial {
    arm: Arm,
    input: Arc<Inputs>,
    objects: Objects,
    grants: Grants,
    body: BTreeMap<Cid, u64>,
    steps: Vec<Step>,
    paths: Vec<Option<Vec<Cid>>>,
    storage: Json,
}

impl Trial {
    fn citation(&self, request: &super::Request) -> Result<&Cid> {
        let id = self.input.w.checkpoints[request.target].id;
        self.steps
            .iter()
            .find(|step| step.id == id)
            .and_then(|step| step.pins.first())
            .ok_or_else(|| "missing retained citation".into())
    }

    fn build(arm: Arm, input: &Arc<Inputs>, files: &Files, bench: bool) -> Result<Self> {
        let grants = Grants::issue(arm, input, files, bench)?;
        let mut objects = files.objects.clone();
        objects.extend(grants.objects.clone());
        let mut digest = Sha256::new();
        let mut largest = 0;
        for (cid, raw) in &objects {
            cid.verify_raw_bytes(raw)?;
            largest = largest.max(raw.len());
            digest.update(cid.as_canonical_bytes());
        }
        if largest > BOUNDS.max_raw_object_bytes {
            return Err("4 MiB object limit exceeded".into());
        }
        let size = |cid: &Cid| objects[cid].len() as u64;
        let mut seen = BTreeSet::new();
        let mut steps = Vec::new();
        let mut rows = Vec::new();
        let mut paths = files.paths.clone();
        if arm.policy().private {
            for path in paths.iter_mut().flatten() {
                path.insert(0, grants.roots[&path[0]].clone());
            }
        }
        for (c, frame) in input.w.checkpoints.iter().zip(&files.frames) {
            let Some(frame) = frame else {
                rows.push(object([
                    ("id", Json::string(c.id)),
                    ("status", Json::string("unsupported")),
                ]));
                continue;
            };
            let root = frame.root.cid();
            let mut pins = vec![if arm.policy().private {
                grants.roots[root].clone()
            } else {
                root.clone()
            }];
            if c.id == FAMILY {
                pins.extend_from_slice(&grants.extras);
            }
            let mut members: BTreeSet<_> = frame.refs.values().map(|r| r.cid().clone()).collect();
            members.extend(pins.iter().cloned());
            let prior = parent(c).and_then(|i| files.frames[i].as_ref());
            let shared: BTreeSet<_> = prior
                .into_iter()
                .flat_map(|f| f.refs.values())
                .map(|r| r.cid())
                .collect();
            let reused = members.iter().filter(|cid| shared.contains(*cid)).count();
            let changed = members
                .iter()
                .filter(|cid| !shared.contains(*cid))
                .map(size)
                .sum();
            let new: Vec<_> = members.difference(&seen).cloned().collect();
            seen.extend(new.iter().cloned());
            let stored = members.iter().map(size).sum();
            let change = match c.origin {
                Origin::Change(
                    _,
                    Edit::Splice {
                        insert,
                        copies,
                        remove,
                        ..
                    },
                ) => (insert.len() * copies).max(remove) as u64,
                Origin::Change(_, Edit::Rename(..)) => 0,
                _ => frame.useful,
            };
            rows.push(object([
                ("id", Json::string(c.id)),
                ("status", Json::string("verified")),
                ("logical_bytes", Json::uint(c.inventory.bytes)),
                ("stored_bytes", Json::uint(stored)),
                ("stored_per_logical_byte", ratio(stored, c.inventory.bytes)),
                ("changed_bytes", Json::uint(changed)),
                ("changed_per_edit_byte", ratio(changed, change)),
                ("edit_bytes", Json::uint(change)),
                ("reused_objects", count(reused)),
                ("changed_objects", count(members.len() - reused)),
                ("new_retained_bytes", Json::uint(new.iter().map(size).sum())),
                (
                    "access_bytes",
                    Json::uint(
                        pins.iter()
                            .filter(|cid| grants.objects.contains_key(*cid))
                            .map(size)
                            .sum(),
                    ),
                ),
            ]));
            steps.push(Step {
                id: c.id,
                pins,
                members,
                new,
                edit: prior.is_some(),
                useful: frame.useful,
                change,
            });
        }
        if seen.iter().ne(objects.keys()) {
            return Err("unaccounted archive object".into());
        }
        let mut retained = BTreeMap::new();
        let (_, n) = arm.audience();
        for label in GROUPS {
            let selected = steps
                .iter()
                .filter(|s| label == "all" || group(s.id) == label);
            let members: BTreeSet<_> = selected.clone().flat_map(|s| &s.members).collect();
            let pins: BTreeSet<_> = selected.clone().flat_map(|s| &s.pins).collect();
            let pin_bytes: u64 = pins.into_iter().map(pin_record_bytes).sum();
            let mut key_bytes = grants.card_bytes + grants.key_bytes;
            if !matches!(label, "all" | "access") {
                key_bytes = key_bytes / (n + 2) * n;
            }
            let raw: u64 = members.into_iter().map(size).sum();
            let total = raw + pin_bytes + key_bytes as u64;
            let useful = if label == "all" {
                selected.map(|s| s.useful).sum()
            } else {
                files.useful_by_group[label]
            };
            retained.insert(
                label.into(),
                object([
                    ("object_bytes", Json::uint(raw)),
                    ("pin_bytes", Json::uint(pin_bytes)),
                    ("separate_key_bytes", count(key_bytes)),
                    ("retained_bytes", Json::uint(total)),
                    ("useful_bytes", Json::uint(useful)),
                    ("stored_per_useful_byte", ratio(total, useful)),
                ]),
            );
        }
        let storage = object([
            (
                "archive_sha256",
                Json::string(format!("{:x}", digest.finalize())),
            ),
            ("objects", count(objects.len())),
            ("largest_object_bytes", count(largest)),
            ("access_audit", Json::Array(grants.audit.clone())),
            (
                "identity",
                Json::string(if arm.policy().private {
                    "fresh changed objects; only immediate-parent reuse"
                } else {
                    "same-policy roots and all reachable bytes matched clean imports"
                }),
            ),
            ("checkpoints", Json::Array(rows)),
            ("retained", Json::Object(retained)),
            ("content_body_bytes", Json::uint(files.body.values().sum())),
            (
                "file_graph_bytes",
                count(files.objects.values().map(|v| v.len()).sum()),
            ),
            ("compressed_leaves", count(files.compressed)),
            ("dense_skips", count(files.dense)),
            (
                "child_key_bytes",
                count(files.references * ObjectKey::RECOMMENDED_LEN),
            ),
            (
                "nonce_and_tag_bytes",
                count(files.objects.len() * arm.policy().overhead()),
            ),
            (
                "access_bytes",
                count(grants.objects.values().map(|v| v.len()).sum()),
            ),
            ("slot_records", count(grants.slots)),
            ("slot_record_bytes", count(grants.record_bytes)),
            ("new_card_bytes", count(grants.card_bytes)),
            ("private_credential_bytes", count(grants.key_bytes)),
            ("padding_bytes", Json::uint(0)),
        ]);
        Ok(Self {
            arm,
            input: Arc::clone(input),
            objects,
            grants,
            body: files.body.clone(),
            steps,
            paths,
            storage,
        })
    }
}
