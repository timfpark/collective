//! Resolve the same citations on the pinned publisher, a reader after
//! publisher loss and finally that reader with no peers. The expected path
//! and answer never supply bytes or providers to a read.

use std::sync::{Arc, Mutex};

use collective_fs::draft::catalog::Reader as CatalogReader;
use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::File;
use collective_fs::draft::reader::{ReadError as FsError, Reader as FileReader};
use collective_host::{Host, ReadError};
use collective_object::{Cid, ObjectRef};
use collective_sim::Simulator;

use super::inputs::{Probe, Publication, Reader, Step};
use super::{Error, Json, object};
use crate::experiment::copies::{Cluster, traffic};
use crate::filesystem::DRAFT;
use crate::filesystem::corpus::Answer;
use crate::filesystem::corpus::graph::reader_answer;

struct Access {
    host: Arc<Host>,
    path: Mutex<Vec<Cid>>,
}

impl Access {
    async fn fetch(&self, cid: &Cid) -> Result<Arc<[u8]>, ReadError> {
        self.path
            .lock()
            .expect("path log poisoned")
            .push(cid.clone());
        self.host
            .fetch_object_bytes(cid)
            .await
            .map(|object| object.raw_bytes)
    }
}

async fn open(
    access: &Arc<Access>,
    root: ObjectRef,
    policy: Reader,
    probe: &Probe,
) -> Result<Answer, Error> {
    let source = Arc::clone(access);
    match policy {
        Reader::Files(profile) => {
            let mut reader =
                FileReader::new(root, DRAFT, async move |cid| source.fetch(cid).await)?
                    .with_file_schema(profile.file_schema());
            reader_answer(&mut reader, profile, probe.path, &probe.op).await
        }
        Reader::Directory(layout) => {
            let mut reader = CatalogReader::new(layout, root, DRAFT, async move |cid| {
                source.fetch(cid).await
            })?;
            let Some(entry) = reader.lookup(probe.path).await? else {
                return Ok(Answer::Absent);
            };
            if entry.kind != EntryKind::File {
                return Err("expected a catalog file".into());
            }
            let cid = entry.child.cid();
            let bytes = access.fetch(cid).await.map_err(|source| FsError::Fetch {
                cid: cid.clone(),
                source,
            })?;
            let file = File::decode(&entry.child, &bytes, DRAFT)?;
            Ok(Answer::Bytes(
                file.inline_bytes().ok_or("expected inline data")?.to_vec(),
            ))
        }
    }
}

struct Visit {
    paths: Vec<Option<Vec<Cid>>>,
    verified: u64,
    json: Json,
}

fn visit(
    sim: &mut Simulator,
    host: Arc<Host>,
    publication: &Publication,
    steps: &[Step],
    offline: bool,
    reference: Option<&Visit>,
) -> Result<Visit, Error> {
    if offline {
        host.set_known_peers([]);
    }
    let id = sim
        .host_id_for_peer(&host.config().local_peer_id)
        .ok_or("unknown reader")?;
    let store = sim.host_store(id)?;
    let start_ns = sim.now().as_nanos();
    let before = sim.network_telemetry();
    let mut paths = Vec::new();
    let mut rows = Vec::new();
    let mut verified = 0;
    for (step, snapshot) in steps.iter().zip(&publication.snapshots) {
        for probe in &step.probes {
            let expected = reference.map(|v| &v.paths[paths.len()]);
            if expected.is_some_and(Option::is_none) {
                paths.push(None);
                continue;
            }
            let access = Arc::new(Access {
                host: Arc::clone(&host),
                path: Mutex::default(),
            });
            let source = Arc::clone(&access);
            let root = snapshot.root.clone();
            let policy = publication.reader;
            let question = probe.clone();
            let start = sim.now();
            let answer =
                sim.block_on(async move { open(&source, root, policy, &question).await })?;
            let path = std::mem::take(&mut *access.path.lock().expect("path log poisoned"));
            let failure = match answer {
                Ok(answer) if answer == probe.expected => None,
                Ok(_) => return Err(format!("wrong answer for {}: {}", step.id, probe.path).into()),
                Err(error) => match error.downcast_ref::<FsError<ReadError>>() {
                    Some(FsError::Fetch {
                        cid,
                        source: ReadError::UnavailableLocally { .. } | ReadError::FetchFailed { .. },
                    }) if !offline && path.last() == Some(cid) => Some(error.to_string()),
                    _ => return Err(error),
                },
            };
            if path.first() != Some(snapshot.root.cid())
                || path.iter().any(|cid| !snapshot.objects.contains_key(cid))
                || (failure.is_none()
                    && path.iter().any(|cid| {
                        store.get_durable_object(cid).as_ref() != snapshot.objects.get(cid)
                    }))
                || expected.and_then(Option::as_ref).is_some_and(|prior| {
                    if failure.is_some() {
                        !prior.starts_with(&path)
                    } else {
                        *prior != path
                    }
                })
            {
                return Err(
                    format!("invalid citation path for {}: {}", step.id, probe.path).into(),
                );
            }
            rows.push(object([
                ("edition", Json::string(step.id)),
                ("path", Json::string(probe.path)),
                ("verified", Json::Bool(failure.is_none())),
                ("failure", failure.as_ref().map_or(Json::Null, Json::string)),
                (
                    "elapsed_ns",
                    Json::uint(sim.now().as_nanos() - start.as_nanos()),
                ),
                (
                    "lookup_cids",
                    Json::Array(path.iter().map(|cid| Json::string(cid.to_text())).collect()),
                ),
            ]));
            verified += u64::from(failure.is_none());
            paths.push(failure.is_none().then_some(path));
        }
    }
    let after = sim.network_telemetry();
    if offline && before != after {
        return Err("retained offline read used the network".into());
    }
    Ok(Visit {
        paths,
        verified,
        json: object([
            ("start_ns", Json::uint(start_ns)),
            ("attempts", Json::uint(rows.len() as u64)),
            ("verified", Json::uint(verified)),
            ("wire", traffic(&before, &after)?),
            ("reads", Json::Array(rows)),
        ]),
    })
}

pub(super) fn after_edits(
    cluster: &mut Cluster,
    publication: &Publication,
    steps: &[Step],
    converged: bool,
) -> Result<(Json, Option<&'static str>), Error> {
    let publisher = cluster.publisher();
    let pinned = visit(&mut cluster.sim, publisher, publication, steps, true, None)?;
    if !converged {
        return Ok((
            object([
                ("publisher_offline", pinned.json),
                ("repair", Json::Null),
                ("reader", Json::Null),
                ("reader_offline", Json::Null),
            ]),
            None,
        ));
    }
    let repair = cluster.lose_publisher()?;
    // Freeze the deadline result first. Late replies cannot earn a repair
    // success or be mistaken for traffic caused by the cold reader.
    let deadline = cluster.sim.network_telemetry();
    cluster.sim.run_until_idle()?;
    let late = traffic(&deadline, &cluster.sim.network_telemetry())?;
    let reader = cluster.reader();
    let remote = visit(
        &mut cluster.sim,
        Arc::clone(&reader),
        publication,
        steps,
        false,
        Some(&pinned),
    )?;
    let cached = visit(
        &mut cluster.sim,
        reader,
        publication,
        steps,
        true,
        Some(&remote),
    )?;
    let failed = if repair.elapsed_ns.is_none() {
        Some("repair")
    } else if remote.verified != pinned.verified {
        Some("read")
    } else {
        None
    };
    let results = object([
        ("publisher_offline", pinned.json),
        ("repair", repair.observations),
        ("late_repair", late),
        ("reader", remote.json),
        ("reader_offline", cached.json),
        ("final_storage", cluster.storage()?),
    ]);
    Ok((results, failed))
}
