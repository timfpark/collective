---
title: Transport-independent service interfaces
description: How core host code talks to local storage and remote peers across simulated networks, direct HTTP, and Tor without coupling to any transport.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - networking
  - transport
  - service-interfaces
  - tor
  - simulation
estimated_reading_time: 14
subsystems:
  - Storage
  - Networking
  - Simulation
---

## Decision summary

Separate **local host contracts** from **remote peer networking**, and isolate
every transport behind a narrow, runtime-neutral **layered hybrid seam** shared
with [ADR 0005](./0005-deterministic-simulated-network.md):

1. **Separate local storage and control from peer contracts.** Core host code
   reads and writes local immutable objects and mutable local state through
   `LocalStore` (with an explicit `flush` durability barrier) and exposes local
   administration only through local control APIs — never through peer-facing
   network interfaces. No transport implements no-op local network services.
2. **Swap transports at one narrow peer seam (`PeerTransport` /
   `PeerHandler`).** Core host crates own typed peer protocol facades, canonical
   wire codecs, and cryptographic **content identifier (CID)** verification
   ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md)). Below those
   facades sits a runtime-neutral `PeerTransport` outbound contract (and
   matching `PeerHandler` inbound contract) supporting two primitives:
   **bounded request-response** exchanges and **chunked, pull-based,
   backpressured, cancellable byte streams** for batched and resumable bulk
   transfers. Real wire-encoded payloads and raw unverified object bytes cross
   this seam in both simulation and production.
3. **Share one HTTP/1.1 client and server framing layer across direct TCP and
   Tor, while isolating Tor in its own crate.** Production transports run one
   shared HTTP/1.1 framing engine over generic async byte streams on both the
   server (`serve_connection`) and client (via an injected stream dialer with
   bounded per-peer connection pooling). Direct TCP and Tor each supply only a
   stream dialer and connection acceptor. **Arti** (the Tor Project's pure-Rust
   Tor library, per
   [ADR 0004](./0004-implementation-language-and-stored-formats.md)), onion
   service lifecycles, and `.onion` address handling stay isolated in a
   separate optional Tor crate.
4. **Keep addressing transport-neutral and errors uniform.** Core host code
   addresses peers solely by logical `PeerId`, never IP addresses, ports, URLs,
   or `.onion` strings; a process-edge transport router resolves `PeerId` to
   opaque endpoint descriptors and supports public, **network address
   translation (NAT)**-restricted (outbound-only), Tor-enabled, and
   dual-transport hosts. Every transport maps failures into one seven-variant
   `TransportError` taxonomy, distinct from `LocalStoreError::UnavailableLocally`
   and core CID `IntegrityMismatch`.

**Scope and exceptions.** This governs all core host crates, the deterministic
simulator, and first-party production transports (direct HTTP and
HTTP-over-Tor). Core interfaces must remain free of Tokio, Hyper, HTTP, and Tor
types. Production transport crates may depend on Tokio and Hyper internally at
the process edge. Node identity formats, peer authentication and authorization,
discovery and routing protocols, concrete wire encodings, shard-transfer wire
formats, and Cargo workspace crate layout are separate decisions.

Status: Accepted; amended 2026-12-22 by
[ADR 0007](./0007-workspace-layout-and-dependency-rules.md)

## Problem and constraints

A branch library running Collective must perform three different jobs using the
same core host logic:

- **Work locally while offline**
  ([ADR 0001](./0001-decentralized-local-first-storage.md)): read and verify
  retained books from local disk, enforce local storage budgets, stage
  corrections, and report missing books as unavailable locally rather than
  absent from the collection.
- **Fetch and verify bytes over real networks**
  ([ADR 0003](./0003-storage-objects-and-application-entities.md)): retrieve
  missing objects and whole shards from remote peers over direct connections or
  **Tor** (an anonymity network whose **onion services** accept connections at
  `.onion` addresses without revealing a host's IP address or requiring open
  inbound router ports), including when the local branch sits behind NAT and
  cannot accept incoming direct connections.
- **Run unchanged inside the deterministic simulator**
  ([ADR 0005](./0005-deterministic-simulated-network.md)): simulate thousands
  of hosts in one process with exact seed repeatability, real byte sizes, and
  hostile peers returning malformed frames or tampered bytes.

Two lessons from prior prototypes constrain the boundary sharply. First,
sharing one uniform service bundle for both local storage and remote RPCs forces
local no-op implementations for peer-only operations (such as announcements)
and risks exposing privileged local mutations (such as deleting stored objects)
to untrusted network callers. Second, returning untyped errors across
transports prevents retry logic from distinguishing a transient timeout or
overload from a permanent rejection, missing object, or corrupt payload. Under
[ADR 0004](./0004-implementation-language-and-stored-formats.md), core crates
must also stay runtime-neutral and never pull heavy Tor dependencies (Arti and
its directory cache) into core builds or simulations.

## Where the transport seam sits

Coordinated with [ADR 0005](./0005-deterministic-simulated-network.md), we
evaluated three placements for the boundary between host code and transports:

| Seam option | What each transport implements | Strengths | Weaknesses |
| --- | --- | --- | --- |
| **Pure typed-RPC traits** (e.g., six domain service traits implemented by local, sim, HTTP, and Tor) | Every RPC method per domain across every transport and wrapper | Familiar method-per-call ergonomics; zero HTTP in simulator | Simulator bypasses wire codecs, exact byte counts, and raw-byte verification; every new RPC multiplies boilerplate across transports and middleware; invites local/remote conflation |
| **Raw byte-stream seam under full HTTP/1.1** (Hyper client/server over virtual streams in sim) | Virtual bidirectional streams; HTTP runs inside every simulated host | Exercises HTTP parsing and stream backpressure in every simulated run | Heavy CPU and RAM cost across thousands of hosts; drags Tokio/Hyper into core sim; third-party HTTP internals (such as randomized header maps) threaten seed repeatability |
| **Layered hybrid seam (chosen)** | Narrow `PeerTransport` / `PeerHandler` carrying wire-encoded payloads, raw object bytes, and chunked streams; shared HTTP/1.1 over generic async streams for real networks | Strict seed determinism and high scale; simulator runs real wire codecs, raw-byte CID hashing, byte budgets, and streaming; one narrow trait for all transports and wrappers; zero Tokio/Tor in core | HTTP/1.1 framing sits outside the large-scale simulator and requires dedicated in-memory duplex-stream conformance tests and multi-process parity runs |

```text
+----------------------------------------------------------------------+
| Core host logic (runtime-neutral; zero Tokio, HTTP, or Tor crates)   |
|  - Reader, publisher, shard traversal, CID checks, discovery, repair |
+--------------------------+---------------------------+---------------+
                           |                           |
                           v                           v
     +-------------------------------+   +-------------------------------+
     | Local host contracts          |   | Core peer protocol facades    |
     |  - LocalStore (object store + |   |  - Typed clients & inbound    |
     |    mutable state + flush)     |   |    dispatcher                 |
     |  - Local control / admin API  |   |  - Canonical wire codecs      |
     +---------------+---------------+   |  - Mandatory CID verification |
                     |                   +---------------+---------------+
                     v                                   |
          [ Memory (sim) / Disk ]                        | PeerTransport /
                                                         | PeerHandler seam
                                                         v
+----------------------------------------------------------------------+
| Peer transport seam (swapped between simulator and production)       |
|  - request(...) & open_stream(...) to logical PeerId                 |
|  - Real wire-encoded bytes & raw unverified object bytes             |
|  - Explicit timeouts, byte caps, backpressure, cancellation          |
|  - Composable wrappers (metrics, retries, limits, fault, recording)  |
+-------------------+-----------------------------------+--------------+
                    |                                   |
                    v                                   v
+-------------------------------+     +--------------------------------+
| Deterministic simulator       |     | Shared HTTP/1.1 framing crate  |
|  - Discrete-event links       |     |  - One client + one server     |
|  - NAT, Tor circuits, queues  |     |    (serve_connection) engine   |
|  - Exact byte accounting      |     |  - Pooled keep-alive streams   |
|  - Faults, churn, attackers   |     |  - Status <-> TransportError   |
+-------------------------------+     +------+----------------+--------+
                                             |                |
                     StreamDialer / listener (AsyncRead + AsyncWrite)
                                             |                |
                                  +----------+----+     +-----+------------+
                                  | Direct TCP    |     | Tor (Arti) crate |
                                  |  - TCP dial & |     |  - Arti client & |
                                  |    accept     |     |    onion service |
                                  |  - TLS (later)|     |  - .onion dialer |
                                  +---------------+     +------------------+
                                             |
                                  +----------+----+
                                  | Duplex stream |
                                  | (conformance  |
                                  |  tests only)  |
                                  +---------------+
```

**Why this split pays off.** Core crates own all protocol meaning: typed peer
clients, inbound routing to host logic, wire encoding/decoding, and raw-byte
CID verification. Every transport below `PeerTransport` only moves bounded byte
requests, bounded byte responses, and backpressured byte-chunk streams between
logical peers. Adding a new peer RPC updates core codecs and operation tags
once rather than forcing new methods across the simulator, direct HTTP, Tor,
and every middleware decorator.

## Local contracts vs. peer transport contracts

Collective replaces a single uniform local-and-remote service bundle with three
distinct boundaries:

| Boundary | Callers | Operations | Trust & failure model |
| --- | --- | --- | --- |
| **`LocalStore`** | Core host logic | Immutable object read/check/put/delete (with capacity budget) and mutable local state with `flush` | Trusted local boundary; returns `LocalStoreError` (`UnavailableLocally`, `CapacityExceeded`, `CorruptLocalData`, `Io`); never crosses a network |
| **Local control API** | CLI, mounted filesystem, local admin | Open/read editions, stage offline edits, configure storage budgets and placements, inspect status, shut down | Privileged local caller; checks `LocalStore` first (offline-capable per ADR 0001) and invokes peers only when needed |
| **`PeerTransport` / `PeerHandler`** | Core peer facades (outbound) and remote peers (inbound) | Bounded `request` and chunked `open_stream` over explicitly exposed peer operations | Untrusted peer boundary; remote callers never mutate or delete local storage directly; returns `TransportError`; core verifies every raw object byte against its CID |

### Supporting single lookups and bulk streaming

Locking the peer contract into one-object-per-request RPCs penalizes
high-latency links — especially Tor, where every extra round trip adds hundreds
of milliseconds. `PeerTransport` therefore provides two runtime-neutral
primitives:

1. **Bounded request-response (`request`).** Takes `(peer, op, payload, opts)`
   and returns `Result<Bytes, TransportError>`. Used for single-object lookups,
   provider queries, announcements, and small control messages. For object
   fetches, the response body is the **raw unverified object bytes** directly
   (no extra outer serialization wrapping large opaque blobs). `CallOptions`
   always declares:
   - `timeout` (enforced via ADR 0005's injected monotonic clock),
   - `max_response_bytes` (hard cap enforced incrementally while reading,
     blocking memory exhaustion before full buffering),
   - `idempotent` (whether the operation is safe to repeat on transient
     failure), and
   - cancellation (via future drop and ADR 0005's host cancellation token).
2. **Chunked byte streams (`open_stream`).** Takes
   `(peer, op, request_payload, stream_opts)` and returns
   `Result<BoxChunkStream, TransportError>`, a pull-based async stream yielding
   `Result<Bytes, TransportError>` chunks. Used for batched object fetches and
   future whole-shard transfers.
   - **Resumability without protocol lock-in:** `request_payload` carries
     protocol parameters such as a shard identifier and an optional resume
     cursor or already-held filter, so interrupted transfers resume without
     re-fetching verified objects. Exact shard-transfer framing is deferred to
     its own ADR; the transport simply delivers ordered, length-bounded chunks.
   - **Pull-based backpressure:** **backpressure** (slowing a sender when a
     receiver cannot verify or store data as fast as it arrives) happens
     naturally because the receiver pulls the next chunk only after hashing and
     storing the previous one. That pause propagates directly into simulator
     bandwidth queues or TCP/Tor flow control.
   - **Tarpit defense and cancellation:** `StreamOptions` bounds both initial
     open latency (`open_timeout`) and per-chunk stall time
     (`idle_chunk_timeout`), plus `max_chunk_bytes` and an optional
     `max_total_bytes`. Dropping the stream on a CID mismatch, timeout, or host
     shutdown cancels the transfer immediately and releases concurrency permits
     on both sides.
   - **Incremental verification:** core code hashes each object inside a bulk
     stream as it arrives. If a hostile peer tampers with object 500 of a
     10,000-object shard, the host drops the stream immediately, keeps the 499
     verified objects in `LocalStore`, penalizes the peer, and resumes the
     remainder from another peer.
   - **Direction and extensibility:** peer replication is pull-first so
     receivers control storage budgets and verification pace. If large
     outbound-only uploads from NAT-restricted hosts later demand client-to-peer
     streaming, the same pull-based `BoxChunkStream` abstraction can be supplied
     as a request stream without changing core host boundaries.

On the inbound side, host code implements one runtime-neutral `PeerHandler`
trait (`handle_request` and `handle_stream`) receiving a transport-neutral
`PeerContext` (caller handle/identity once authenticated, never a raw IP), the
`OperationId`, and bounded request bytes. A host running both direct TCP and
Tor registers the **same** `PeerHandler` instance with both listeners.

## Reusing HTTP/1.1 framing while isolating Tor

For production networks, we compared three wire-framing strategies below
`PeerTransport`:

| Wire option | Direct + Tor reuse | Strengths | Weaknesses |
| --- | --- | --- | --- |
| **Shared HTTP/1.1 over generic async streams (chosen)** | Full reuse on **both** client and server over TCP, TLS, Arti `DataStream`, and in-memory duplex streams | Mature framing, chunked streaming with backpressure, keep-alive connection reuse (amortizing Tor circuit setup), clear status codes, easy debugging, zero Tor coupling in shared crate | One active request or stream per HTTP/1.1 connection (mitigated by bounded per-peer pooling); ~100–200 bytes header overhead per request |
| **Custom binary framing + stream multiplexer** (e.g., length-prefixed frames over Yamux) | Full reuse over TCP and Tor streams | Smallest header overhead; native stream multiplexing over one Tor circuit | Must design, specify, audit, and fuzz custom framing, flow control, half-close, and version negotiation from scratch; poorer diagnostics and third-party tooling |
| **QUIC** (e.g., `quinn` or Iroh) | **Cannot run over Tor** (Tor carries TCP-like streams, not UDP datagrams) | Built-in TLS 1.3, 0-RTT/1-RTT setup, native multiplexed streams, UDP NAT hole-punching | Forces maintaining two separate production wire protocols (QUIC for direct, HTTP or custom TCP for Tor), doubling framing, error-mapping, and audit surface |

### Sharing both client and server HTTP/1.1 machinery

Both sides of the HTTP/1.1 framing crate operate strictly over generic async
byte streams (`AsyncRead + AsyncWrite`), keeping direct TCP and Tor
byte-for-byte identical at the HTTP layer:

- **Shared server (`serve_connection`).** Accepts any async byte stream, mounts
  one router translating HTTP routes into `PeerHandler` calls, enforces
  transport-edge DoS guards (maximum concurrent connections, header and body
  size limits, idle timeouts, graceful shutdown), streams chunked responses
  with backpressure, and maps `PeerHandler` errors to HTTP status codes.
- **Shared client (`HttpPeerTransport<D>`).** Parameterized by a tiny
  `StreamDialer` trait that opens an async byte stream to a transport endpoint.
  One HTTP/1.1 client engine handles request encoding, chunked response
  streaming, `max_response_bytes` enforcement, idle-chunk timeouts, bounded
  per-peer keep-alive connection pooling (critical for reusing expensive 6-hop
  Tor circuits), and HTTP-status-to-`TransportError` translation. Unlike designs
  that pair `reqwest` for direct HTTP with a separate hand-rolled Hyper client
  for Tor, direct TCP and Tor share **all** client framing and error-mapping
  code.
- **Future transport evolution.** Because HTTP/1.1 lives strictly below
  `PeerTransport`, Collective can later add HTTP/2 multiplexing over single Tor
  circuits, TLS for direct WAN links (paired with node identity/auth ADRs;
  plain TCP remains for loopback parity tests), or an optional QUIC transport
  for direct NAT traversal without modifying core host code.

### Isolating Tor dependencies and lifecycles

Per [ADR 0004](./0004-implementation-language-and-stored-formats.md), Tor
functionality lives in a **separate optional crate** that depends on the shared
HTTP framing crate — never the reverse, and never behind a feature flag inside
core crates:

- **Zero Tor in core, simulator, or direct-only builds.** Core crates, the
  deterministic simulator, and direct-HTTP builds compile with zero Arti,
  SQLite, or Tor transitive dependencies.
- **Self-contained Tor concerns.** Only the Tor crate handles `TorClient`
  bootstrapping, hardened local state/cache directories (`0700`), v3 onion
  service creation and key persistence, `.onion` address normalization, Arti
  circuit pooling in its `StreamDialer`, and the rendezvous-to-`DataStream`
  accept loop forwarding each accepted stream to `serve_connection`.
- **In-memory duplex-stream conformance.** Because both `serve_connection` and
  `HttpPeerTransport` run over generic async streams, a deterministic
  conformance test suite exercises the entire shared HTTP client and server
  stack over **in-memory duplex streams** (paired memory buffers emulating a
  bidirectional socket without OS networking), verifying status mapping, byte
  caps, chunked backpressure, mid-stream drops, and cancellation on every CI
  run alongside [ADR 0005](./0005-deterministic-simulated-network.md)'s
  multi-process parity harness.

## Addressing, reachability, and error semantics

### Logical addressing, NAT, and multi-transport routing

Core host logic never sees IP addresses, ports, URLs, or `.onion` hostnames:

- **Logical `PeerId`.** Every outbound `PeerTransport` call targets a logical
  `PeerId` (exact cryptographic format deferred to the node identity ADR).
- **Opaque endpoint descriptors.** Discovery and configuration may carry
  transport-tagged opaque endpoint descriptors (`(TransportKind, bytes)`), but
  core host logic never parses, validates syntax for, or branches on transport
  addresses.
- **Process-edge `TransportRouter`.** At host startup, a composite
  `TransportRouter` (itself implementing `PeerTransport`) resolves each
  `PeerId` against known endpoint descriptors and dispatches to the registered
  outbound backend (simulator, direct TCP, or Tor) according to host policy. A
  branch configured for **Tor-only privacy mode** simply does not register a
  direct TCP dialer, making accidental clearnet leaks structurally impossible.
- **Reachability modes and NAT.** Hosts operate in one of three modes aligned
  with [ADR 0005](./0005-deterministic-simulated-network.md):
  - *Public direct:* dials outbound and runs a direct listener.
  - *NAT-restricted (outbound-only):* runs no inbound listener and advertises no
    inbound direct endpoint; it can initiate outbound requests and streams to
    any reachable peer (both reading missing objects and offering newly staged
    edits from [ADR 0001](./0001-decentralized-local-first-storage.md) to
    willing peers over outbound calls), while unsolicited inbound direct dials
    to it fail as `Unreachable`.
  - *Tor-enabled (standalone or dual-transport):* hosts an Arti onion service
    accepting inbound connections even behind NAT, and optionally binds a
    direct listener to the same `PeerHandler`.

  Core host code queries only a coarse, transport-neutral capability (whether
  this host accepts inbound connections and any opaque local descriptors to
  advertise), never transport-specific details.

### Unified error model across local, transport, and verification layers

Every layer preserves distinct, actionable failure categories so callers honor
[ADR 0001](./0001-decentralized-local-first-storage.md) and apply consistent
retry and peer-scoring rules across all transports:

1. **Local storage errors (`LocalStoreError`):**
   - `UnavailableLocally`: object is not stored on this host. Signals "not held
     here", never "missing from the collection" (ADR 0001).
   - `CapacityExceeded`: storing the object would breach the host's configured
     storage limit (ADR 0001).
   - `CorruptLocalData`: local bytes failed an integrity check or local state
     is damaged.
   - `Io`: underlying filesystem or local database error.
2. **Peer transport errors (`TransportError` — identical across simulator,
   direct HTTP, and HTTP-over-Tor):**

   | Variant | Meaning | Retry same peer? | Typical HTTP / Tor / Simulator mapping |
   | --- | --- | --- | --- |
   | `NotFound` | Peer validly reports it does not hold the requested object or resource (still not proof it is missing from the collection) | No (try another peer) | HTTP `404`; simulator handler returns `NotFound` |
   | `Unreachable` | Could not establish a path, or an active connection/circuit collapsed mid-transfer before completion (refused, NAT-blocked inbound dial, partition, onion unreachable, TCP reset, Tor circuit drop, host gone) | Only after backoff, or switch/resume from another peer (do not penalize as malicious) | TCP connect error/reset, Arti circuit drop or descriptor error; simulator NAT/partition/departure/mid-stream drop |
   | `TimedOut` | Dial, request, or stream idle-chunk deadline expired (including slow tarpits) | Yes, bounded with backoff or switch peer | Injected deadline expired; HTTP `408`/`504`; simulator virtual timer expired |
   | `Cancelled` | Caller cancelled the operation or local host task group shut down | No | Future dropped or cancellation token triggered; simulator task group cancelled |
   | `Overloaded` | Peer or local transport refused work due to rate limits, concurrency caps, or backpressure | Yes, with backoff | HTTP `429`/`503`; local semaphore cap; simulator queue/cap saturated |
   | `Rejected` | Peer refused the request as invalid, unauthorized, unsupported, or oversized | No | HTTP `400`/`401`/`403`/`405`/`413`/`415`; simulator handler rejects request |
   | `MalformedResponse` | Peer violated framing or wire rules on an open connection: invalid HTTP syntax, unexpected `5xx`, `Content-Length` mismatch, response or chunk exceeding caller byte caps, clean EOF before protocol end-of-stream, or undecodable wire envelope | No (penalize and switch peer) | HTTP `500`/`502`, invalid HTTP syntax, body over `max_response_bytes`, premature clean EOF, bad wire frame; simulator injected fault |

   Even when every reachable peer responds with `NotFound`, `Unreachable`, or
   `TimedOut`, host code reports that the object is unavailable locally and
   could not be retrieved from reachable peers — never claiming it is missing
   from the collection ([ADR 0001](./0001-decentralized-local-first-storage.md)).
   Distinguishing mid-stream connection collapse (`Unreachable`) from
   protocol-violating responses (`MalformedResponse`) ensures honest peers on
   flaky mobile links or rotating Tor circuits trigger clean failover and resume
   rather than Byzantine penalties.

3. **Core verification error (`IntegrityMismatch` — above `PeerTransport`):**
   - Occurs when `PeerTransport` returns `Ok(raw_bytes)` with valid wire
     framing, but core host code hashes `raw_bytes` and gets a CID different
     from the requested one
     ([ADR 0002](./0002-immutable-content-addressed-merkle-dags.md),
     [ADR 0003](./0003-storage-objects-and-application-entities.md)).
   - Handled identically across every transport: discard the bytes without
     writing to `LocalStore`, penalize the peer, and try another peer.

## Runtime neutrality and wrapper composability

### Keeping core interfaces runtime-neutral

Core contract traits (`LocalStore`, `PeerTransport`, `PeerHandler`, and
`BoxChunkStream`) depend only on Rust standard-library `Future`/`Pin`/`Poll`,
reference-counted immutable byte buffers (zero runtime dependency, avoiding
copies of large objects across verification and storage), and the runtime-neutral
`Clock`, `Rng`, bounded concurrency, and cancellation abstractions defined in
[ADR 0005](./0005-deterministic-simulated-network.md). They expose no Tokio,
Hyper, Reqwest, or Arti types.

Traits at the host boundary use object-safe `Send` boxed futures so one trait
definition works unchanged on both the multi-threaded Tokio production runtime
and the single-threaded deterministic simulator without `#[cfg]` branching or
deep generic type chains. Hot inner loops (hashing, link parsing, wire codecs)
stay concrete and non-boxed.

### Composing cross-cutting middleware

Because `PeerTransport` has just two methods carrying `OperationId` and explicit
`CallOptions`, cross-cutting behaviors compose as thin, runtime-neutral
decorators implementing `PeerTransport` (or `PeerHandler` on the inbound side):

- **Metrics and telemetry:** measures latency via injected `Clock`, wire byte
  totals, and `TransportError` counts per peer and operation — feeding
  simulator scorecards and production observability through one decorator.
- **Retries and circuit breaking:** repeats **only** operations marked
  `idempotent` on retryable errors (`TimedOut`, `Overloaded`, and bounded
  `Unreachable`), using injected `Clock` and seeded `Rng` for jittered backoff
  so retries stay deterministic in simulation. Never retries `NotFound`,
  `Rejected`, `Cancelled`, or `MalformedResponse`.
- **Rate limiting and concurrency caps:** wraps outbound `PeerTransport` or
  inbound `PeerHandler` with ADR 0005's bounded FIFO semaphores, returning
  `Overloaded` immediately under saturation.
- **Fault injection and recording/replay:** wraps any transport to inject
  deterministic faults or record `(PeerId, OperationId, request_bytes, outcome)`
  traces for parity verification and regression tests.
- **Where caching belongs:** object caching does **not** sit blindly inside
  `PeerTransport` below CID verification (caching unverified remote bytes risks
  serving tampered data). Verified immutable objects live in `LocalStore`,
  optionally fronted by a verified hot-object cache and **request coalescing
  (singleflight)** (combining duplicate concurrent fetches for the same CID
  into one outbound call) above verification.

## Walkthrough: fetching page 7 (`P1`) across three transports

Suppose **Pine Branch** wants page 7 of the
[town history](./0002-immutable-content-addressed-merkle-dags.md#one-correction-two-editions)
(`R1 -> [B1, A]`, `B1 -> [P1 ("1890"), Q]`). Pine already verified and stored
`R1` and `B1`, so it knows page 7's exact CID is `P1`. Pine has four candidate
peers in its routing table: **Oak Branch** (gone or NAT-blocked), **Maple
Branch** (stalling), **Hostile Peer `M`** (returning tampered or truncated
bytes), and **Cedar Branch** (honest, holding `P1`).

1. **Local-first check (`LocalStoreError::UnavailableLocally`).** Pine's reader
   calls `LocalStore::get_object(P1)` and receives `UnavailableLocally`. If
   Pine is offline (or configured with no peers), it stops here and reports
   page 7 as unavailable locally — never claiming `P1` is missing from the
   collection ([ADR 0001](./0001-decentralized-local-first-storage.md)). No
   transport is touched.
2. **Oak is unreachable (`TransportError::Unreachable`).** Online, Pine's core
   object client invokes `PeerTransport::request(Oak, GetObject, P1, opts)`
   with `idempotent = true`, a timeout, and `max_response_bytes`.
   - *Simulated:* Oak is marked departed (or NAT-blocked); discrete-event
     network returns `Unreachable`.
   - *Direct HTTP:* TCP `StreamDialer` gets connection refused / unreachable
     and returns `Unreachable`.
   - *HTTP-over-Tor:* Arti `StreamDialer` fails to fetch Oak's onion descriptor
     or build a circuit and returns `Unreachable`.
   - *Host code (identical):* records Oak as unreachable and moves to Maple.
3. **Maple times out (`TransportError::TimedOut`).** Pine requests `P1` from
   Maple.
   - *Simulated:* Maple stalls past `opts.timeout`; virtual timer fires
     `TimedOut` and cancels the in-flight delivery immediately.
   - *Direct HTTP:* HTTP client timer fires `TimedOut` and drops the TCP
     request/connection.
   - *HTTP-over-Tor:* the same HTTP client timer fires `TimedOut` and drops the
     Arti `DataStream`.
   - *Host code (identical):* frees its concurrency slot and moves to `M`.
4. **Hostile Peer `M` returns corrupt bytes (`IntegrityMismatch` or
   `MalformedResponse`).** Pine requests `P1` from `M`:
   - *Tampered bytes with valid framing:* `M` returns `"1899"` instead of
     `"1890"`. All three transports deliver `Ok(raw_bytes)` (HTTP `200 OK` over
     TCP or Tor; raw payload in simulator). Pine's unchanged core code computes
     `hash(raw_bytes) != P1` (`IntegrityMismatch`), discards the bytes without
     writing to `LocalStore`, penalizes `M`, and moves to Cedar.
   - *Oversized or malformed response:* If `M` instead sends malformed framing,
     closes cleanly before a complete frame, or exceeds `max_response_bytes`,
     all three transports abort early with `TransportError::MalformedResponse`,
     and Pine discards, penalizes `M`, and moves to Cedar. (By contrast, if an
     honest peer's TCP connection or Tor circuit drops mid-transfer, the
     transport returns `Unreachable`, allowing clean failover or resume without
     branding that peer malicious.)
5. **Cedar serves genuine `P1` (`Ok(raw_bytes)`).** Pine requests `P1` from
   Cedar:
   - *Simulated:* discrete-event network paces Cedar's raw `P1` bytes through
     Cedar's uplink and Pine's downlink/Tor-circuit model and returns
     `Ok(raw_bytes)`.
   - *Direct HTTP:* `HttpPeerTransport` reuses a pooled TCP connection (or
     dials one), sends the HTTP/1.1 request, receives `200 OK`, enforces
     `max_response_bytes`, and returns `Ok(raw_bytes)`.
   - *HTTP-over-Tor:* the exact same `HttpPeerTransport` asks Arti's
     `StreamDialer` for a connection to Cedar's `.onion` endpoint (reusing a
     pooled keep-alive stream on an open 6-hop circuit when available), runs the
     exact same HTTP/1.1 framing, receives `200 OK`, and returns
     `Ok(raw_bytes)`.
   - *Host code (identical):* recomputes the hash of `raw_bytes`, confirms it
     equals `P1`, confirms zero child links
     ([ADR 0003](./0003-storage-objects-and-application-entities.md)), stores
     verified `P1` in `LocalStore` (within Pine's capacity budget), and returns
     `"1890"` to the reader.

Fetching a whole shard follows the same split through `open_stream`: host code
sends a shard request with an optional resume cursor, verifies each streamed
object incrementally against its CID, and resumes from Cedar if `M` stalls,
disconnects, or injects a bad object midway.

| Aspect | Identical in core host code | Varies by transport (Simulated vs. Direct HTTP vs. HTTP-over-Tor) |
| --- | --- | --- |
| **Local lookup & budget** | `LocalStore` lookup (`UnavailableLocally`), capacity check, and `flush` | In-memory durable/volatile store in simulator vs. local filesystem/DB on real hosts |
| **Addressing & policy** | Calls target logical `PeerId` only; never parses IPs, URLs, or `.onion` strings | Simulator host slot & NAT/Tor mode vs. TCP endpoint via `TransportRouter` vs. `.onion` endpoint via Arti `StreamDialer` |
| **Wire framing & delivery** | Canonical wire encoding, `CallOptions` caps/timeouts, `OperationId`, pull-based stream consumption | Discrete-event link/queue/circuit delivery vs. HTTP/1.1 over TCP sockets vs. the same HTTP/1.1 engine over Arti `DataStream`s |
| **Failure handling** | Same reaction to `Unreachable`, `TimedOut`, `MalformedResponse`, and `IntegrityMismatch` | Source of the failure (virtual timers/NAT/faults vs. TCP/HTTP status vs. Arti circuits/onion descriptors + HTTP status) |
| **Verification** | Mandatory raw-byte CID hashing and link checks before trusting or storing any object | None — runs byte-for-byte identically across all three transports |

## Costs, compatibility, and when to revisit

**Costs we accept:**

- Maintaining two peer communication primitives (`request` and `open_stream`)
  plus core typed protocol facades and a `TransportRouter`, rather than calling
  an HTTP client directly from host code.
- Keeping an in-memory duplex-stream HTTP conformance suite and multi-process
  parity harness green so HTTP/1.1 client/server behavior stays verified even
  though HTTP framing sits below the large-scale simulator seam
  ([ADR 0005](./0005-deterministic-simulated-network.md)).
- Accepting HTTP/1.1's one-active-operation-per-connection limit initially
  (mitigated by bounded per-peer keep-alive pooling) and modest per-request
  HTTP header overhead.
- Boxed-future dynamic dispatch at the `PeerTransport` and `PeerHandler`
  boundary (negligible per network round trip, while keeping inner storage and
  hashing loops concrete).

**Compatibility impact.** Stored immutable editions depend only on published
byte specifications
([ADR 0004](./0004-implementation-language-and-stored-formats.md)), never on
service traits or transport framing. Swapping HTTP/1.1 for HTTP/2, adding QUIC
for direct connections, or refactoring `PeerTransport` never invalidates stored
books or citations. Any change to peer HTTP routes or wire envelopes only
affects live peer interoperability and should remain versioned (for example,
under a `/v1/` prefix).

**Revisit this decision if:**

- HTTP/1.1 connection-per-stream contention over Tor measurably hurts bulk
  shard transfer or latency in real two-node benchmarks, justifying upgrading
  the shared framing crate to HTTP/2 or a multiplexed stream layer below
  `PeerTransport`;
- Direct-connection NAT traversal becomes a top requirement that Tor alone
  cannot satisfy cheaply, justifying adding a QUIC transport backend behind
  `PeerTransport` alongside HTTP/TCP and Tor; or
- The narrow `PeerTransport` seam proves too coarse for middleware or protocol
  evolution, forcing excessive ad-hoc metadata onto `CallOptions` or
  `OperationId`.
