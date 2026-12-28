---
title: Deterministic simulated network
description: How real host code runs on a simulated clock and network so thousands of hosts share one process and repeat identically from a seed.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - simulation
  - determinism
  - networking
  - testing
estimated_reading_time: 15
subsystems:
  - Storage
  - Networking
  - Simulation
---

## Decision summary

Run real Collective host code unchanged on an owned, single-threaded
**deterministic simulator** (a harness where one integer seed repeats every
event, delivery, and failure in the exact same order) built from a small custom
Rust `Future` executor and a **discrete-event queue** (a priority queue that
jumps virtual time directly to the next scheduled event).

Keep host code blind to whether it is simulated or standalone. Every host
receives five runtime-neutral capabilities from outside:

1. **Clock and timers** (monotonic time, sleeps, and timeouts).
2. **Seeded randomness** (pinned, portable ChaCha20 sub-streams in simulation;
   operating-system entropy on real hosts).
3. **Task spawning and bounded concurrency** (per-host task groups,
   cancellation, bounded channels/semaphores, and deterministic `select`).
4. **Peer network transport** (logical peer addressing, request-response calls,
   chunked byte streams, and transport-neutral errors).
5. **Local storage** (immutable object storage and mutable local state with an
   explicit `flush` barrier separating volatile memory from durable storage).

Replace the network at a **layered hybrid seam** aligned with
[ADR 0006](./0006-transport-independent-service-interfaces.md)
(transport-independent service interfaces): the large-scale simulator
implements the peer transport contract (`PeerTransport` / `PeerHandler`)
directly while passing **real wire-encoded bytes** (including unverified raw
object bytes) so hosts run real hash checks, decoding, and corrupt-byte
rejection without running an HTTP stack per host. Direct HTTP and HTTP-over-Tor
share one HTTP/1.1 client and server framing layer over generic async byte
streams underneath, verified continuously via in-memory duplex-stream framing
tests and multi-process parity runs.

**Scope and exceptions.** This governs every core host crate that executes
inside simulated hosts (storage, networking, discovery, placement, replication,
and host-side versioning or filesystem logic) and Collective's permanent
simulator. Real binaries bridge these five boundaries onto a production async
runtime (such as Tokio), disks, and real HTTP or Tor transports at the process
edge. Real-machine benchmarks remain mandatory for CPU cost, disk I/O cost,
live Tor dynamics, and calibration.

Status: Accepted; amended 2026-12-22 by
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md)

## Why Collective simulates first

Collective aims to let small community hosts preserve a 50 TB
[library collection](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline)
across hundreds or thousands of ordinary machines with slow home uploads,
sleeping laptops, Tor circuits,
temporary outages, permanent departures, and dishonest peers. Testing those
conditions only on real machines is too slow to iterate on, too expensive to
scale to thousands of hosts, and too noisy to debug when a rare ordering bug
causes data loss.

[ADR 0004](./0004-implementation-language-and-stored-formats.md) chose Rust so
idiomatic async host code can run on a single-threaded deterministic executor
without garbage collection, keeping core crates free of wall clocks, OS
randomness, real network I/O, and non-deterministic iteration. This record
defines the host-to-environment boundary, the network seam, the deterministic
executor, and the real-world models that make simulated scores predictive.

Four properties are non-negotiable:

1. **Real host code.** Simulated hosts run the same storage, verification,
   retry, discovery, and replication code as standalone binaries.
2. **Exact seed repeatability.** One seed repeats every event identically
   across runs and platforms, including same-nanosecond ties.
3. **High scale and speed.** Thousands of hosts share one process and simulate
   days of activity in minutes.
4. **Measured fidelity with explicit limits.** Parameters come from real
   measurements and are calibrated against real machines.

## The host-to-environment boundary

Core host code interacts with the outside world only through five injected,
runtime-neutral capabilities. Local storage stays separate from remote peer
calls so local-first reads
([ADR 0001](./0001-decentralized-local-first-storage.md)) never pass through a
fake network layer.

| Capability | Host-facing contract | Deterministic simulator | Real host |
| --- | --- | --- | --- |
| Clock & timers | Monotonic `now`, `sleep`, `sleep_until`, `timeout`; optional injected display wall time | Discrete-event queue; jumps directly to next event | OS monotonic clock and runtime timers |
| Seeded randomness | Protocol pseudorandom stream + `CryptoRng`-compatible stream | Pinned portable ChaCha20 derived from `(seed, host_id, tag)` | OS entropy (`OsRng`) or OS-seeded generator |
| Tasks & concurrency | Per-host `spawn`, cancellation tokens, bounded channels/semaphores, deterministic `select` | Single-threaded executor with per-host task groups and FIFO waiters | Thin Tokio adapter with structured cancellation |
| Peer network | Outbound request-response and chunked byte streams to logical peers; inbound handler | Discrete-event network (reachability, Tor circuits, bandwidth, faults, adversaries) | Shared HTTP/1.1 framing over TCP or Tor ([ADR 0006](./0006-transport-independent-service-interfaces.md)) |
| Local storage | Immutable raw-byte object store (with capacity budget) and mutable state with `flush` | In-memory durable (flushed) vs. volatile (unflushed) state per host | Local filesystem object store and durable local DB |

### Boundary rules

- **Clock and timers.** Core logic uses injected monotonic time for timeouts,
  backoff, lease expiry, and metrics; ambient clocks (`Instant::now`,
  `SystemTime::now`) are forbidden. Human-facing timestamps read an explicitly
  injected wall clock rooted at a fixed scenario epoch in simulation.
- **Seeded randomness.** A **pseudorandom number generator (PRNG)** produces a
  repeatable stream from a seed. Simulated hosts derive isolated sub-streams
  from `(master_seed, host_id, subsystem_tag)` using pinned ChaCha20 rather
  than a version-dependent default such as `rand::rngs::StdRng`. Cryptographic
  entropy consumers (scenario identities, nonces, ephemeral keys) take an
  injected `CryptoRng`-compatible stream so even freshly generated keys repeat
  from one seed, while an extra draw in one host or in the scenario driver does
  not scramble unrelated hosts.
- **Task spawning, cancellation, and backpressure.** Every task spawns into its
  host's task group. Stopping, crashing, or removing a host drops its task
  group synchronously, cancelling all pending futures and clearing timers and
  waiters immediately so no ghost wakeup leaks. **Backpressure** (slowing
  producers when consumers fall behind) uses bounded channels and semaphores
  with strict first-in, first-out (FIFO) waiter queues; cancelling or timing
  out a request releases its permit and cancels queued network delivery
  immediately. Multi-future waits must use ordered (biased) `select` or
  explicitly seeded-PRNG selection, never ambient-randomized `tokio::select!`.
- **Peer network.** Core logic uses logical peer identifiers (`PeerId`) and
  opaque endpoint descriptors — never IP addresses, ports, URLs, or `.onion`
  strings — and registers one inbound handler (`PeerHandler`) with whichever
  transport(s) accept connections.
- **Local storage and crash consistency.** Separating verified immutable
  objects from mutable local records enforces capacity limits
  ([ADR 0001](./0001-decentralized-local-first-storage.md)) and models crashes
  without disk I/O. A **graceful restart** stops tasks and calls `flush`; an
  **abrupt crash** drops the task group and discards volatile memory and
  unflushed writes, recovering strictly from the last flushed state.

### Keeping host code blind and testing parity

Three structural rules stop host code from detecting simulation:

1. **One-way dependencies.** The simulator crate depends on host crates; host
   crates never depend on the simulator, not even via an optional feature.
2. **No mode flags.** Environment traits expose no `is_simulated()` query, and
   core logic may not branch on `#[cfg(test)]` or `#[cfg(feature = "sim")]`.
3. **Same-scenario parity harness.** A shared harness runs the same small
   multi-branch scenario (publish, fetch, reject corrupt bytes, disconnect,
   restart) both inside the in-memory simulator and across standalone host
   processes using the Tokio adapter, on-disk storage, and real loopback HTTP
   (plus periodic two-node checks over real Tor once available). It asserts
   identical verified editions and **content identifiers (CIDs)**
   ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)), matching
   error categories, matching convergence, and wire bytes within expected
   framing overhead.

## Where the simulator replaces the network

This seam is jointly owned with
[ADR 0006](./0006-transport-independent-service-interfaces.md). We compared
three placements:

| Seam option | Runs in primary simulator | Strengths | Weaknesses |
| --- | --- | --- | --- |
| **Pure typed-RPC seam** (in-memory Rust structs per call) | Host logic only | Simplest code; fastest per call | Bypasses wire codecs, exact byte sizes, corrupt-byte checks, bulk streams, and connection lifecycles |
| **Byte-stream seam under full HTTP/1.1** (Hyper/Axum over virtual streams) | Host logic + full HTTP/1.1 client/server on every message | Exercises HTTP headers, parsing, and stream backpressure every run | Heavy per-host CPU/memory cost at thousands of hosts; drags Tokio/Hyper into core sim; `http::HeaderMap` and crate internals threaten seed determinism |
| **Layered hybrid seam (chosen)** | Host logic + canonical wire codecs + raw object bytes + chunked streams; HTTP tested via duplex streams and real processes | Strict seed determinism; thousands of hosts in tens of MiB RAM; real byte sizes, corrupt-byte rejection, and shard streaming; runtime-neutral core | HTTP/1.1 framing sits outside the large-scale simulator and requires dedicated duplex-stream and multi-process parity suites |

```text
+-------------------------------------------------------------------+
| Core host code (runtime-neutral, zero Tokio/HTTP/Tor crates)      |
|  - Storage traversal, CID hash checks, retries, discovery, repair |
+--------------------------+----------------------------------------+
                           | LocalStore (direct, no network)
                           v
               [ In-memory / Disk storage ]

+--------------------------+----------------------------------------+
| Peer transport seam (defined in ADR 0006)                         |
|  - Request-response + chunked/streaming byte transfers            |
|  - Real wire-encoded payloads & raw unverified object bytes       |
|  - Logical PeerId addressing + unified TransportError categories  |
+-------------+------------------------------------+----------------+
              |                                    |
              v                                    v
+-----------------------------+     +-------------------------------+
| Deterministic simulator     |     | Real transports (production)  |
|  - Discrete-event network   |     |  - Shared HTTP/1.1 client &   |
|  - Links, circuits, queues  |     |    server framing over generic|
|  - Faults, churn, attackers |     |    streams (TCP or Tor/Arti)  |
+-----------------------------+     +---------------+---------------+
                                                    |
                                                    v
                                    [ Duplex-stream framing tests & ]
                                    [ standalone process parity     ]
```

**Why real wire-encoded bytes cross the seam.** Under
[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
[ADR 0003](./0003-storage-objects-and-application-entities.md), and
[ADR 0004](./0004-implementation-language-and-stored-formats.md), hosts always
hash raw received bytes before trusting an object and reject malformed wire
frames safely. Crossing the seam with real wire-encoded envelopes and raw
object bytes runs real verification and decoding on every simulated transfer,
charges exact wire lengths to bandwidth queues, lets hostile peers inject
single-bit flips or truncated streams, and supports streaming shard transfers
without locking into one-object-per-request round trips.

**Why HTTP/1.1 sits below the seam — and how it stays tested.** Running
`hyper`/`axum`/`reqwest` across 2,000 simulated hosts adds large allocation
overhead, pulls Tokio into the simulator, and exposes determinism to
third-party internals (such as randomized hashing in `http::HeaderMap`).
Instead, real HTTP and HTTP-over-Tor share one HTTP/1.1 client and server
framing layer over generic async byte streams (dialing and serving TCP sockets
and streams from Arti — Collective's embedded Tor library from
[ADR 0004](./0004-implementation-language-and-stored-formats.md) — identically).
A conformance suite runs the real HTTP client and server over **in-memory
duplex streams** (paired memory buffers emulating a bidirectional byte stream
without OS sockets) to test status-to-error mapping, streaming backpressure,
mid-stream resets, cancellation, and malformed HTTP deterministically, backed
by the multi-process parity harness.

### Alignment with ADR 0006

This record and [ADR 0006](./0006-transport-independent-service-interfaces.md)
agree on five contract invariants at the host-network boundary:

1. Local storage (`LocalStore`) and local control stay separate from peer
   transport traits (`PeerTransport` / `PeerHandler`), with no no-op local
   network services.
2. `PeerTransport` supports both bounded request-response calls and pull-based
   chunked byte streams with explicit byte caps, timeouts, backpressure, and
   cancellation.
3. Real wire-encoded payloads and unverified raw object bytes cross the seam so
   CID verification and wire decoding run identically across all transports.
4. Peer addressing uses logical `PeerId` handles and opaque endpoint
   descriptors supporting public, **network address translation
   (NAT)**-restricted (outbound-only), Tor-enabled, and dual-transport hosts
   without raw IPs, ports, URLs, or `.onion` strings in core logic.
5. Failure semantics stay uniform across layers: `LocalStore` reports
   `UnavailableLocally` (preserving
   [ADR 0001](./0001-decentralized-local-first-storage.md)); simulated, direct
   HTTP, and HTTP-over-Tor transports preserve the same seven `TransportError`
   categories (`NotFound`, `Unreachable`, `TimedOut`, `Cancelled`,
   `Overloaded`, `Rejected`, and `MalformedResponse`); and core verification
   detects `IntegrityMismatch` identically above every transport.

## Deterministic execution: build vs. adopt

| Criterion | Custom single-threaded executor (chosen) | `turmoil` (`tokio-rs/turmoil`) | `madsim` | `tokio` paused time (`start_paused` + `rng_seed`) | Real-time local HTTP harness |
| --- | --- | --- | --- | --- | --- |
| Seed repeatability (incl. ties) | Strict `(sim_time_ns, seq)` order + optional seeded chaos tie-breaker; pinned ChaCha20 | Per-host paused Tokio runtime stepped in ticks; `HashMap` and `select!` unguarded | Strong single-runtime determinism via forked runtime | Relies on `tokio_unstable` `rng_seed`; timer-wheel ties not guaranteed across versions | Not seed-repeatable; OS thread/socket timing varies |
| Scale (thousands of hosts, days in minutes) | Event-driven clock jumps directly to next event; ADR 0004 prototype ran 2,000 hosts in ~19 ms / ~10 MiB | One Tokio `current_thread` runtime + `LocalSet` per host on fixed ticks; built for tens of hosts | Single runtime scales better, but socket simulation adds overhead | Memory scales well, but must build all network and host isolation from scratch | Tens of hosts max; wall-clock time cannot compress days |
| Runtime neutrality (ADR 0004) | Preserved; zero Tokio in core host crates | Violated; couples hosts to Tokio and `tokio::net` APIs | Violated; requires Tokio everywhere + Cargo aliasing to `madsim-tokio` | Violated; couples hosts directly to Tokio | Couples tests to Tokio and HTTP servers |
| Crash, sleep, and P2P modeling | Native per-host task groups, durable/volatile storage, NAT, Tor circuits, bandwidth queues, observers | Good TCP/filesystem hardship; lacks NAT, Tor circuit, and directional bandwidth models | Socket-level; custom NAT, Tor circuits, and bandwidth queues still needed | No built-in host isolation or network model; tasks easily leak on stop | Real sockets; hard to model bandwidth, NAT, Tor, or large churn |
| Maintenance cost | Owns small executor + bounded primitives (~hundreds of lines) + thin Tokio adapter | Third-party maintained; tied to Tokio | Must track `madsim-tokio` fork across Rust/Tokio upgrades | Minimal runtime code, still owns entire network sim | Useful only as a small parity harness |

### Why a small custom executor wins

- **Preserves ADR 0004's runtime-neutral boundary.** `turmoil`, `madsim`, and
  `tokio` paused time all force Tokio into core host crates.
- **Small surface area.** A single-threaded simulation executor needs no thread
  pool, OS I/O reactor, or work-stealing scheduler; as validated in
  [ADR 0004's prototype](./0004-implementation-language-and-stored-formats.md#throwaway-simulation-experiment),
  the `Future` executor and discrete-event queue fit in a few hundred lines of
  auditable Rust.
- **Exact total ordering and chaos mode.** Every timer, chunk delivery,
  handshake, or lifecycle trigger carries `(virtual_time_ns, sequence_number)`.
  Same-nanosecond ties execute strictly in creation order by default, with an
  optional seeded **chaos tie-breaking mode** that permutes same-instant ready
  events reproducibly from the seed to surface race conditions.
- **Instant idle jumps.** Skipping empty virtual hours directly to the next
  event lets days of simulated library activity finish in minutes.

### Enforcing determinism mechanically

1. **Compile-time lints and dependency checks.** Workspace Clippy
   (`disallowed-types`, `disallowed-methods`) bans
   `std::collections::{HashMap, HashSet}`, `std::time::{Instant, SystemTime}`,
   `std::thread::spawn`, `rand::thread_rng`, `rand::random`, and `tokio::*` in
   core host crates. Core code uses `BTreeMap`/`BTreeSet` (or an explicitly
   seeded hasher never iterated observably) and never orders by pointer
   address.
2. **Integer event math.** Timestamps use integer nanoseconds (`u64`/`u128`),
   bandwidth queues use integer byte/nanosecond math, and sampled delays
   quantize immediately to integer microseconds or nanoseconds so cross-CPU
   floating-point differences cannot reorder events.
3. **CI trace fingerprinting.** Simulations hash their ordered
   `(sim_time_ns, host_id, event_kind, detail)` log. CI runs reference
   scenarios in separate processes under the same seed and asserts bit-identical
   hashes (plus a `seed + 1` run verifying sensitivity).

## Modeling real-world conditions, adversaries, and calibration

### Network profiles, NAT, and Tor-like circuits

- **Asymmetric access links with queueing.** Each host gets separate uplink and
  downlink bitrates, base **round-trip time (RTT)**, jitter distribution, and
  loss rate. Transfers traverse per-host directional queues charged by exact
  wire bytes, so a home branch with 100 Mbps down / 15 Mbps up saturates
  realistically under concurrent fetches. Profiles cover home broadband,
  institutional fiber, mobile/cellular (higher jitter and intermittent drops),
  and Tor.
- **NAT and asymmetric reachability.** Many hosts sit behind NAT routers that
  permit outbound connections while blocking unsolicited inbound direct
  connections. Hosts declare one of three modes: *public direct* (outbound and
  inbound), *NAT-restricted* (outbound-only; inbound direct dials fail with
  `Unreachable`), or *Tor-enabled* (accepts inbound connections via simulated
  onion services even behind NAT).
- **Tor-like circuits (not flat delay).** The simulator models three behaviors
  that alter protocol choices: (1) an initial 6-hop rendezvous/circuit-setup
  delay (hundreds of milliseconds to seconds) amortized by **circuit reuse**
  until idle expiry or rotation; (2) higher per-round-trip latency and lower
  per-circuit throughput, exposing the cost of chatty one-object-per-request
  fetches versus chunked shard transfers; and (3) inbound reachability across
  NAT.
- **Partitions and grey failures.** Scenarios install and heal symmetric or
  one-way partitions to model regional outages and asymmetric routing faults.

### Availability, demand, and adversaries

- **Lifecycle events:** *laptop sleep* (freezes tasks and drops reachability
  while keeping memory and storage across wake), *graceful restart* (flushes
  durable state before rejoining), *abrupt crash* (drops tasks and unflushed
  state, recovering from flushed storage only), and *permanent departure*
  (deletes the host and its storage forever).
- **Capacity and demand:** mixes many small branches with a few large
  institutional hosts, skewed title popularity, sudden **flash crowds**
  (concurrent demand spikes saturating popular uplinks), and steady page
  corrections.
- **Adversarial peers and observers:** hostile actors plug into the same peer
  transport seam as honest hosts — *droppers* and *tarpits* (trickling bytes to
  pin concurrency slots until timeout), *flooders* (bursts of malformed or
  oversized frames testing backpressure and limits), *dishonest (Byzantine)
  peers* (returning corrupt bytes, malformed frames, or false shard claims),
  *Sybil clusters* (one attacker running many fake identities), and *passive
  observers* (a configurable share of hosts, e.g. 10%, logging all seen
  requests, peer identities, timing, and circuits for privacy scoring).

### Grounding, calibration, and limits of simulated time

- **Documented parameters and calibration.** Default link, Tor, NAT, and churn
  profiles live in versioned config files citing measured sources (published
  broadband/Tor datasets plus Collective's controlled two-node direct and Tor
  benchmarks). Once real disk, HTTP, and Tor transports exist, run shared
  calibration scenarios on real machines and adjust simulator profiles wherever
  predicted latency, throughput, or error rates diverge materially.
- **What simulated time does not capture.** Virtual time advances only for
  modeled delays, bandwidth queues, and timers — never for:
  1. **CPU cost** (hashing, encryption, compression, decoding, scheduling);
  2. **Disk I/O cost** (SSD/HDD seek latency, `fsync` stalls, page cache);
  3. **OS and live-network dynamics** (real TCP congestion control, NAT
     firewall timeouts, allocator pressure, Arti bootstrap, live Tor relay
     congestion); or
  4. **Human usability** and **formal cryptographic proofs** (observer scores
     measure empirical leakage against modeled attackers, not formal proofs).

  Measure CPU and disk costs separately via real-machine benchmarks and
  profiling.

## Walkthrough: a simulated multi-branch library scenario

Under `seed = 42`, four participants exercise the
[town history collection](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions)
(`R1 -> [B1, A]`, `B1 -> [P1 ("1890"), Q]`):

- **Oak Branch** (publisher, public home broadband: 100 Mbps down / 15 Mbps up,
  20 ms RTT) starts with `R1`, `B1`, `P1`, and `Q`.
- **Cedar Branch** (helper, public fiber + Tor-enabled: 1 Gbps direct, 10 ms
  RTT) donates spare space for a shard.
- **Pine Branch** (reader behind NAT, outbound-only on direct links, using a
  Tor-like circuit profile: 400 ms setup, 250 ms RTT, 2 MB/s cap) starts with
  only trusted citation `R1`.
- **Hostile Peer `M`** (Tor-enabled adversary) advertises `B1` and `P1`,
  intending to return tampered bytes for `P1`.

1. **`t = 0 s` — Oak publishes; Cedar copies a shard.** Oak's real host code
   writes `P1`, `Q`, `B1`, and `R1` to `LocalStore`, calls `flush`, and
   announces availability via `PeerTransport`. The simulator paces Oak's bytes
   through its 15 Mbps uplink queue. Cedar's real host code fetches `R1`,
   follows the visible link to `B1`, `P1`, and `Q` while stopping at `A`
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)), hashes
   every raw object against its CID, and flushes its shard.
2. **`t = 120 s` — Oak crashes abruptly; restarts at `t = 180 s`.** The
   simulator cancels Oak's task group and drops volatile memory while retaining
   flushed storage, then restarts Oak on that durable store so Oak's real
   recovery code resumes serving.
3. **`t = 600 s` — Oak leaves permanently.** The simulator deletes Oak and its
   storage forever; any subsequent dial to Oak returns `Unreachable`.
4. **`t = 700 s` — Pine reads page 7 (`P1`) behind NAT over Tor.** Pine checks
   `LocalStore` first (`UnavailableLocally` per
   [ADR 0001](./0001-decentralized-local-first-storage.md)). Because Pine is
   NAT-restricted, inbound direct dials to Pine fail as `Unreachable`; Pine
   opens outbound Tor circuits instead:
   - Pine fetches `R1` and `B1` from Cedar. The simulator charges 400 ms once
     for 6-hop circuit setup, then reuses that circuit for `B1` (250 ms RTT
     plus wire serialization time). Pine verifies both raw blobs and finds page
     7 at `P1`.
   - Pine requests `P1` from hostile peer `M`, which returns tampered bytes
     changing `"1890"` to `"1899"`. Because real raw bytes cross the seam,
     Pine's unchanged verification code catches the CID mismatch
     (`IntegrityMismatch`), discards the bytes, penalizes `M`, and retries
     against Cedar.
   - Cedar serves genuine raw bytes for `P1` over Pine's open Tor circuit. Pine
     verifies the hash, confirms zero links, stores `P1`, and returns `"1890"`
     even though Oak is permanently gone.

| Dimension | What happens in this scenario |
| --- | --- |
| **Runs unchanged as real host code** | Local-first lookup, publishing, shard traversal (`R1 -> B1 -> P1, Q` stopping at `A`), raw-byte CID verification, tampered-byte rejection and retry, bounded concurrency, crash recovery from flushed state |
| **Controlled by the simulator** | Virtual clock (`t = 0 s` past `t = 700 s`), event ordering, per-host ChaCha20 streams, Oak's uplink queue, Oak's crash/restart/departure, Pine's NAT block and Tor circuit setup/reuse, `M`'s tampered response, observer logs |
| **Guaranteed by `seed = 42`** | Identical virtual nanosecond timestamps, tie-break order, peer/retry sequence, rejection of `M` and fallback to Cedar, and bit-identical event trace hashes across runs and platforms |
| **Requires real-machine measurement** | CPU cost of hashing/decoding `R1`, `B1`, `P1`; real disk `fsync` latency; Arti bootstrap and live Tor relay congestion; real HTTP/1.1 framing and TCP overhead (checked via duplex and process parity suites) |

## Costs, compatibility, and when to revisit

**Costs we accept:**

- Owning and testing a small single-threaded `Future` executor, timer queue,
  per-host task groups, bounded channels/semaphores, and deterministic `select`,
  plus a thin Tokio adapter for standalone binaries.
- Keeping both the in-memory duplex-stream HTTP conformance suite and the
  multi-process parity harness green because HTTP/1.1 framing sits below the
  primary simulator seam.
- Enforcing determinism hygiene in core crates via Clippy lints and CI
  duplicate-seed trace checks.
- Periodically recalibrating network, Tor, and churn profiles against real
  machines.

**Compatibility impact.** Stored editions depend only on published byte specs
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), so changing
or replacing the simulator never invalidates stored data. Changing the PRNG,
tie-breaking rules, or timing math *does* change what an old seed replays;
record the simulator version alongside baseline scores and cut a new baseline
when timing models change.

**Revisit this decision if:**

- Owning the custom executor, deterministic concurrency primitives, or Tokio
  adapter persistently slows core host development;
- Real-world HTTP framing, socket backpressure, or stream shutdown bugs
  repeatedly slip past duplex-stream and multi-process parity suites,
  justifying moving the primary simulator seam down to simulated byte streams;
  or
- A mature, runtime-neutral Rust deterministic simulation crate emerges that
  scales to thousands of hosts with portable cross-platform seed repeatability
  without forcing Tokio into core crates.

Scorecard metric definitions, targets, and floors, workspace crate layout, node
identity and authentication formats, concrete wire encodings and shard-transfer
protocols, and discovery, routing, replication, and abuse-defense algorithms
are separate decisions.
