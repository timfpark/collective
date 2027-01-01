//! Exact, sparse reads, not simulations of a fully replicated archive. Address
//! a public leaf by ordinal; generate only the distinct leaves actually read.

use std::sync::Arc;

use collective_host::{CachePolicy, DagNode, GetObjectRequest, HostPeerHandler};
use collective_object::{EncodedObject, WriteEncryption};
use collective_runtime::{DeterministicRng, InstantNs};
use collective_sim::{HostConfig, HostId, OperationWireTelemetry, SimConfig, Simulator, TraceMode};
use collective_storage::pin_record_bytes;
use sha2::{Digest, Sha256};

use crate::dag_workload::{encode_fixture_node, generate_dag_leaf_payload};
use crate::read_sim::{self, Links};
use crate::runner::seed_store_objects;
use crate::scorecard::NANOS_PER_SEC;
use crate::stage2::verified_durable_object;

use super::{Error, Json, MAX_STEPS, object};

pub(in crate::hosting) const BUDGET: u64 = 8 << 20;

pub(in crate::hosting) struct Sample {
    pub row: Json,
    pub schedule_sha256: String,
    pub source: OperationWireTelemetry,
    pub readers: OperationWireTelemetry,
    pub requests: u64,
    pub verified: u64,
    pub stored: u64,
}

/// HE-11 reuses the four-position archive trial, including both edge
/// positions. Never round a decimal collection up to a fictitious last leaf.
pub(in crate::hosting) fn sample_archive(
    logical_bytes: u64,
    leaf_bytes: u64,
    source: HostConfig,
    reader: HostConfig,
    seed: u64,
) -> Result<Sample, Error> {
    if !(1..=1 << 20).contains(&leaf_bytes)
        || logical_bytes > 1_000_000_000_000
        || !logical_bytes.is_multiple_of(leaf_bytes)
        || logical_bytes / leaf_bytes < 4
    {
        return Err("invalid personal web archive bounds".into());
    }
    Reads {
        leaves: logical_bytes / leaf_bytes,
        leaf_bytes,
        ..ARCHIVE
    }
    .measure(source, reader, seed)
}

#[derive(Clone, Copy)]
pub(super) struct Reads {
    leaves: u64,
    leaf_bytes: u64,
    peers: u64,
    hours: u64,
    waves: u64,
    width: u64,
}

const ARCHIVE: Reads = Reads {
    leaves: 1 << 20,
    leaf_bytes: 1 << 20,
    peers: 2,
    hours: 1,
    waves: 4,
    width: 1,
};

pub(super) const CASES: [(&str, Reads); 3] = [
    ("tib_reads", ARCHIVE),
    (
        "population_reads",
        Reads {
            leaves: 1,
            leaf_bytes: 64 << 10,
            peers: 10_000,
            hours: 1,
            waves: 1111,
            width: 9,
        },
    ),
    (
        "quarter_reads",
        Reads {
            leaves: 1,
            leaf_bytes: 64 << 10,
            peers: 2,
            hours: 90 * 24,
            waves: 90 * 24,
            width: 1,
        },
    ),
];

impl Reads {
    pub(super) fn recipe(self) -> Json {
        object([
            ("logical_bytes", Json::uint(self.leaves * self.leaf_bytes)),
            ("leaves", Json::uint(self.leaves)),
            ("leaf_bytes", Json::uint(self.leaf_bytes)),
            ("peers_including_source", Json::uint(self.peers)),
            ("hours", Json::uint(self.hours)),
            ("evenly_spaced_waves", Json::uint(self.waves)),
            ("reads_per_wave", Json::uint(self.width)),
            ("source_budget_bytes", Json::uint(BUDGET)),
        ])
    }

    fn leaf(self, index: u64) -> Result<EncodedObject, Error> {
        if index >= self.leaves || self.leaf_bytes > 1 << 20 {
            return Err("out-of-range scale leaf".into());
        }
        let bytes = generate_dag_leaf_payload(index.try_into()?, 0, self.leaf_bytes.try_into()?);
        Ok(encode_fixture_node(
            &DagNode::leaf(bytes),
            WriteEncryption::None,
        )?)
    }

    pub(super) fn run(self, links: &Links, profile: &str, seed: u64) -> Result<Json, Error> {
        let (_, source_config) = links.broadband(profile, BUDGET)?;
        let (_, reader_config) = links.broadband(profile, 0)?;
        Ok(self.measure(source_config, reader_config, seed)?.row)
    }

    fn measure(
        self,
        source_config: HostConfig,
        reader_config: HostConfig,
        seed: u64,
    ) -> Result<Sample, Error> {
        let mut sim = Simulator::new(
            SimConfig::new(seed)
                .without_wall_clock_epoch()
                .with_trace_mode(TraceMode::FingerprintOnly)
                .with_max_steps(MAX_STEPS),
        );
        let mut random = sim.scenario_rng().derive_chacha("he10-archive-v1");
        let indexes = if self.leaves == 1 {
            vec![0]
        } else {
            let half = self.leaves / 2;
            vec![
                0,
                random.gen_range_u64(1, half),
                random.gen_range_u64(half, self.leaves - 1),
                self.leaves - 1,
            ]
        };
        let source = sim.add_host_with_id(HostId::new(0), source_config)?;
        if !source.register_handler(Arc::new(HostPeerHandler::new(source.store().clone()))) {
            return Err("cannot serve scale sample".into());
        }
        for id in 1..self.peers {
            sim.add_host_with_id(HostId::new(id), reader_config.clone())?;
        }

        let mut leaves = Vec::new();
        let mut stored = 0;
        let mut schedule = Sha256::new();
        for &index in &indexes {
            let leaf = self.leaf(index)?;
            let cid = leaf.cid().clone();
            let raw = Arc::<[u8]>::from(leaf.raw_bytes());
            stored += raw.len() as u64 + pin_record_bytes(&cid);
            let store = source.store().clone();
            let item = (cid.clone(), raw.clone());
            let pin = cid.clone();
            sim.block_on(async move { seed_store_objects(&store, &[item], &[pin]).await })??;
            schedule.update(index.to_le_bytes());
            schedule.update(cid.digest());
            leaves.push((cid, raw));
        }

        let end = self.hours * 3600 * NANOS_PER_SEC;
        let mut expected_wire = 0;
        let mut verified = 0;
        let mut busy_ns = 0;
        for wave in 0..self.waves {
            let at = (u128::from(end) * u128::from(wave) / u128::from(self.waves)) as u64;
            sim.run_until(InstantNs::from_nanos(at))?;
            let (cid, raw) = &leaves[wave as usize % leaves.len()];
            let request = GetObjectRequest::new(cid.clone()).encode();
            let mut replies = Vec::new();
            for offset in 0..self.width {
                let id = 1 + (wave * self.width + offset) % (self.peers - 1);
                schedule.update(at.to_le_bytes());
                schedule.update(id.to_le_bytes());
                schedule.update(cid.digest());
                let ctx = sim.host_context(HostId::new(id))?;
                let reader = read_sim::host(&ctx, 0, CachePolicy::Disabled)?;
                let peer = source.peer_id().clone();
                let cid = cid.clone();
                replies.push(
                    ctx.spawn(async move { reader.peer_client().get_object(&peer, &cid).await })?,
                );
            }
            let expected = raw.clone();
            let count = sim.block_on(async move {
                let mut count = 0;
                for reply in replies {
                    let bytes = reply.await??;
                    if bytes.as_ref() != expected.as_ref() {
                        return Err("scale read returned different bytes".into());
                    }
                    count += 1;
                }
                Ok::<u64, Error>(count)
            })??;
            expected_wire += count * (request.len() + raw.len()) as u64;
            verified += count;
            busy_ns += sim.now().as_nanos() - at;
        }
        sim.run_until(InstantNs::from_nanos(end))?;
        let usage = source.store().usage_snapshot();
        let pins = source.store().durable_pinned_cids();
        if stored > BUDGET
            || usage.durable_bytes() != stored
            || usage.live_bytes() != stored
            || leaves.iter().any(|(cid, raw)| {
                !pins.contains(cid)
                    || verified_durable_object(source.store(), cid).as_ref() != Some(raw)
            })
        {
            return Err("scale source storage or pin mismatch".into());
        }

        let mut requests = 0;
        let mut tx = 0;
        let mut rx = 0;
        let mut wait_ns = 0;
        for id in 0..self.peers {
            let ctx = sim.host_context(HostId::new(id))?;
            let traffic = ctx.transport().telemetry();
            let usage = ctx.store().usage_snapshot();
            let expected = if id == 0 {
                0
            } else {
                verified / (self.peers - 1)
            };
            if traffic.requests_sent != expected
                || traffic.requests_sent != traffic.requests_succeeded
                || traffic.requests_failed != 0
                || (id != 0 && (usage.live_bytes() != 0 || usage.durable_bytes() != 0))
            {
                return Err(format!("unexpected scale traffic or storage on slot {id}").into());
            }
            tx += traffic.tx_bytes;
            rx += traffic.rx_bytes;
            requests += traffic.requests_sent;
            wait_ns += traffic.uplink_queue_wait_ns;
        }
        if requests != verified
            || verified != self.waves * self.width
            || tx != expected_wire
            || rx != expected_wire
            || source.transport().telemetry().requests_received != requests
        {
            return Err("scale requests or exact interface charges do not reconcile".into());
        }
        let schedule_sha256 = format!("{:x}", schedule.finalize());
        let row = object([
            ("mode", Json::string("exact_sampled_leaf_reads")),
            ("schedule_sha256", Json::string(&schedule_sha256)),
            (
                "trace_sha256",
                Json::string(sim.trace_fingerprint().to_hex()),
            ),
            ("steps", Json::uint(sim.total_steps())),
            ("elapsed_ns", Json::uint(sim.now().as_nanos())),
            (
                "sampled_leaf_ordinals",
                Json::Array(indexes.into_iter().map(Json::uint).collect()),
            ),
            ("sample_storage_bytes", Json::uint(stored)),
            ("verified_requests", Json::uint(verified)),
            (
                "verified_payload_bytes",
                Json::uint(verified * self.leaf_bytes),
            ),
            ("tx_bytes", Json::uint(tx)),
            ("rx_bytes", Json::uint(rx)),
            ("sum_wave_duration_ns", Json::uint(busy_ns)),
            ("uplink_queue_wait_ns", Json::uint128(wait_ns)),
            ("whole_graph_projection", Json::Null),
        ]);
        let source = source.transport().telemetry();
        Ok(Sample {
            row,
            schedule_sha256,
            source: OperationWireTelemetry {
                tx_bytes: source.tx_bytes,
                rx_bytes: source.rx_bytes,
            },
            readers: OperationWireTelemetry {
                tx_bytes: tx - source.tx_bytes,
                rx_bytes: rx - source.rx_bytes,
            },
            requests,
            verified,
            stored,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::hosting::scale::{field, number};

    #[test]
    fn sparse_sample_reaches_last_leaf_without_permitting_a_read_past_the_end() -> Result<(), Error>
    {
        let reads = Reads {
            leaf_bytes: 1024,
            ..ARCHIVE
        };
        assert!(reads.leaf(reads.leaves).is_err());
        assert!(reads.leaf(u64::MAX).is_err());
        let links = Links::from_dir(Path::new("../../scenarios/profiles"))?;
        let direct = reads.run(&links, "direct", 1000)?;
        let tor = reads.run(&links, "tor", 1000)?;
        assert_eq!(
            field(&direct, "schedule_sha256")?,
            field(&tor, "schedule_sha256")?
        );
        assert_ne!(
            field(&direct, "trace_sha256")?,
            field(&tor, "trace_sha256")?
        );
        let ordinals = field(&direct, "sampled_leaf_ordinals")?.as_array().unwrap();
        assert_eq!(ordinals.len(), 4);
        assert_eq!(ordinals.last(), Some(&Json::uint(reads.leaves - 1)));
        assert_eq!(number(&direct, "verified_payload_bytes")?, 4096);
        assert!(field(&direct, "whole_graph_projection")?.is_null());
        Ok(())
    }
}
