---
title: Implementation language and language-independent stored formats
description: Why Collective uses Rust for hosts and tools, and how stored formats stay independent of it.
author: Collective contributors
ms.date: 2026-12-22
ms.topic: reference
keywords:
  - adr
  - language
  - rust
  - formats
  - simulation
estimated_reading_time: 13
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Networking
  - Simulation
---

## Decision summary

Write Collective's first-party hosts, core libraries, simulator, and
command-line tools in **Rust**. Keep core host and storage logic free of
wall-clock time, operating-system randomness, real network I/O, and
non-deterministic iteration (such as Rust's default `HashMap`), so the same
host code runs under a single-threaded **deterministic simulator** (a harness
where one seed repeats every event in the exact same order) and on real
networks.

Keep stored formats independent of Rust. Published, byte-level format
specifications and **test vectors** (example inputs paired with exact
expected bytes and content identifiers) are the sole source of truth for
everything stored in an immutable edition — never Rust type definitions or a
serialization library's defaults. Do not use a format for data people expect
to keep until its specification and test vectors are published, tested
against valid and malformed inputs, and verified by an independent
implementation in another language.

**Scope and exceptions.** This applies to Collective's own hosts, libraries,
simulator, and tools, and to every stored format inside immutable editions.
Small platform bridges may use native languages where an operating system
requires them (for example, Swift for macOS filesystem integration), and
repository checks may use shell scripts. Working drafts and local host
records outside editions do not require cross-language wire specifications.
Independent implementations in other languages are welcome and must need
only the published specifications.

Exact encodings, codecs, workspace layout, async runtime selection, and
simulator design are separate decisions. This choice depends on two rules
those decisions must preserve: core host code accepts injected clocks,
randomness, and networking behind a runtime-neutral async or state-machine
boundary, and heavy transport crates (such as Tor and filesystem drivers)
stay isolated from core crates to keep builds fast.

Status: Accepted

## Two choices with different lifetimes

Collective's first milestone is a small simulated network: a few hosts run in
memory, one publishes a collection, and another reads a page. Workspace
layout, service interfaces, and the simulator all depend on the language, so
choosing it unblocks that work.

The two halves of this decision last for different lengths of time. Code can
be rewritten without breaking stored data, whereas a
[citation to page 7](./0002-immutable-content-addressed-merkle-dags.md#verifying-just-the-cited-page)
must still verify years later — including from a reader written in another
language using only the published specification. Separating how Collective's
code is written from how stored bytes are defined lets us pick the strongest
host language today without locking archives into it.

## Comparing candidate languages

We compared **Rust**, **Go**, and **C++** alongside **Zig** and managed
runtimes (**TypeScript/Node.js**, **Java/Kotlin**, **C#/.NET**) against
[Collective's goals](../../README.md#our-goals).

| Criterion | Rust | Go | C++ | Other candidates |
| --- | --- | --- | --- | --- |
| Repeatable simulation | Idiomatic `Future`s run on a custom single-threaded executor; no GC; `BTreeMap` in stdlib. Must ban default `HashMap`. | Built-in scheduler, randomized `select`, and randomized `map` require abandoning goroutines or using a hypervisor. | Proven via custom actors/coroutines and ordered `std::map`, but C++20 coroutines lack a standard executor ecosystem. | Zig fits explicit state machines well (no GC, explicit allocators); JS/TS has one event loop; JVM/.NET add heavier overhead. |
| Untrusted input | Compile-time memory and data-race safety in safe code; still needs allocation bounds, checked math, and `unsafe` audits. | Memory-safe via bounds checks and GC; data races caught only dynamically (`-race`); cgo reintroduces C risk. | Memory-unsafe by default; relies on discipline, sanitizers, and fuzzing for peer-facing parsers. | Zig checks bounds/null in safe modes but not use-after-free or races; managed runtimes are memory-safe (JVM/.NET allow races). |
| Ordinary machines & ecosystem | Small static binaries, low idle memory; official pure-Rust Tor (**Arti**), `fuser`, OS FFI, audited crypto crates. | Static binaries, modest GC baseline; best stdlib crypto (`crypto/*`); Linux `go-fuse`, but Tor and cross-OS mounts pull in C/cgo. | Small binaries, direct `libfuse`/WinFsp/C crypto; Tor needs external C `tor` daemon; brittle cross-platform builds. | Zig lacks mature audited Tor/FUSE/crypto libraries; managed runtimes carry runtime/bundle and memory overhead plus native bridges. |
| Contributors & tooling | Steeper learning curve and slower builds; strongest compile-time checks for humans and coding agents; team knows Rust. | Fastest builds and easiest onboarding; uniform tools, but weaker type system defers more bugs to runtime tests. | Steep safety learning curve, slow builds, and undefined behavior hinder safe changes by humans and agents. | Zig is pre-1.0 with shifting APIs; TS/Java/C# have large pools but weak fit for low-memory native daemons and mounts. |

### Repeatable simulation

Real host code must run on a simulated clock, network, and randomness so
that any simulated failure repeats identically from its seed.

Rust separates async syntax (`async`/`await` and `Future`) from execution.
A compiled `Future` is a small state machine polled by whatever executor
drives it, so idiomatic async host code runs unchanged on a real network
runtime and on a single-threaded deterministic executor. With no garbage
collector (GC) and no per-task OS stack, thousands of hosts fit in one
process in tens of megabytes. Rust's default `HashMap` and `HashSet`
randomize hash seeds (`RandomState`) per instance and break repeatability if
iterated; core crates must use `BTreeMap`/`BTreeSet` (in the standard
library) or a seeded hasher, enforced via Clippy's `disallowed-types` lint.

Go bakes scheduling into the runtime. Even under `GOMAXPROCS=1`, Go
randomizes `map` iteration, randomizes `select` across ready channels, and
exposes no seedable scheduler. `testing/synctest` (standard since Go 1.25)
provides a fake clock that advances when all goroutines in a test bubble are
durably blocked, removing wall-clock flakiness, but it does not make
same-instant timer wakeups or `select` choices repeat from a seed.
Seed-repeatable simulation in Go therefore forces host code either to
abandon goroutines, channels, and `select` for an explicit single-threaded
state machine — splitting host code from idiomatic Go libraries — or to run
inside a heavy external deterministic hypervisor.

C++ has strong deterministic simulation precedent (such as FoundationDB's
actor model), zero GC, and an ordered `std::map`. However, standard C++20
coroutines ship without a standard executor or task library, leaving
lifecycle safety across suspension points and runtime plumbing to the
project.

### Throwaway simulation experiment

We tested the two leading memory-safe native candidates directly with a
throwaway experiment in **Rust** (`rustc 1.97.1`, `std` only) and **Go**
(`go 1.25.14`, `std` only, `GOMAXPROCS=1`). The throwaway code was discarded
and not merged.

**Method.** Eight in-memory hosts sit on a fixed peer graph (3–4 neighbors
each). `host-0` publishes a four-object book edition (`R1 -> [B1]`,
`B1 -> [P1, Q]`) at `t = 0 ms`. Hosts gossip announcements, fetch missing
objects, follow links to children, and retry every `50 ms` on timeout. A
seeded simulated network drops 15% of packets and quantizes latency to
5–25 ms so multiple deliveries land on the same simulated millisecond. Each
run hashes its ordered `(sim_time_ms, host, event, detail)` log with 64-bit
FNV-1a across 20 runs of seed `42` (plus seed `43` to confirm sensitivity),
followed by a 2,000-host single-process convergence run.

| Variant | Runs (seed 42) | Distinct hashes | Converged | 2,000-host single-process run |
| --- | --- | --- | --- | --- |
| Rust: `async fn` + `std` executor + `HashMap` | 20 (separate processes) | 20 / 20 | 20 / 20 | — |
| Rust: `async fn` + `std` executor + `BTreeMap` | 20 (separate processes) | 1 / 20 (`328` events, `550 ms` sim) | 20 / 20 | `2000/2000` in ~19 ms wall, ~10 MiB peak RSS (macOS arm64) |
| Go: goroutines + `select` + `testing/synctest` + `map` | 20 | 20 / 20 | 20 / 20 | — |
| Go: goroutines + `select` + `testing/synctest` + sorted slices | 20 | 20 / 20 | 20 / 20 | ~142–361 ms wall, ~40 MiB RSS (Linux arm64); one seed-42 run converged at `2480 ms`, another stalled at `1999/2000` |
| Go: explicit state machine + sorted slices (no goroutines) | 100 (5 processes × 20) | 1 / 100 (`338` events, `535 ms` sim) | 100 / 100 | `2000/2000` in ~95–102 ms wall, ~41 MiB peak RSS (Linux arm64) |

**Results.** First, both languages break repeatability when iterating default
hash maps: under a ~150-line Rust `Future` executor, `HashMap` yielded 20
distinct traces for seed `42`, whereas `BTreeMap` produced 20 identical
traces across 20 separate processes (and a distinct `330`-event trace for
seed `43`) without changing the idiomatic `async`/`await` host code. Second,
removing map iteration in Go was not enough for goroutines: even with
`GOMAXPROCS=1`, sorted slices, and `testing/synctest`, two consecutive
seed-42 runs matched through event 16 and diverged at `t = 40 ms`, when two
deliveries arrived at the same virtual millisecond (`host-3` and `host-4`)
and Go's runtime woke them in opposite orders. In the 2,000-host run, that
same scheduling variance caused an irreproducible stall (`1999/2000`) under
seed `42`. Go repeated identically (`1/100` across separate processes) only
after rewriting hosts as synchronous state machines with no goroutines,
channels, or `select`.

### Untrusted input

Hosts parse envelopes, links, and messages from untrusted peers, and readers
parse untrusted compressed or encrypted payloads.

- **Rust** prevents buffer overflows, use-after-free, uninitialized reads,
  and data races at compile time in safe code. Parsers must still guard
  against release-mode integer wrap, panics, CPU/memory exhaustion from
  hostile length prefixes (enforcing strict size and depth budgets), logic
  bugs, and any `unsafe` operating-system FFI.
- **Go** prevents memory corruption via bounds checks and GC, putting it far
  ahead of C++. Unlike Rust, Go permits data races across goroutines
  (detected only dynamically via `-race`) and leaves nil dereferences,
  allocation bounds, and cgo wrappers to testing and discipline.
- **C++** provides no default memory or race safety; a single parser flaw in
  a peer-facing daemon becomes a remote memory-corruption vulnerability.

### Running on ordinary machines

A small branch library running a host on modest Linux, macOS, or Windows
hardware needs single-binary installation, low memory use, and reliable
support for Tor, mounted filesystems, and cryptography.

- **Binaries and memory.** Rust, Go, and C++ all ship self-contained native
  binaries for Linux, macOS, and Windows (x86_64 and ARM64) with no external
  runtime. Rust and C++ avoid GC overhead; Go's baseline (~10–40 MiB) is
  modest for one host and heavier per host in large simulations. Managed
  runtimes require installing a VM or shipping bulky bundles with higher
  idle memory.
- **Tor.** Rust has **Arti**, the Tor Project's official pure-Rust Tor
  implementation, supporting embeddable clients and v3 onion services inside
  one memory-safe binary. Arti is younger than the legacy C `tor` daemon and
  adds build time and dependencies (including bundled SQLite for its
  directory cache), but avoids supervising a separate C process. Go's mature
  Tor tooling (`bine`) wraps or embeds the C `tor` binary via subprocess or
  cgo, while pure-Go Tor libraries are community projects rather than
  official Tor Project implementations.
- **Mounted filesystems.** Cross-platform mounting is hard in every language
  because operating systems diverge: Linux uses kernel **FUSE** (Filesystem
  in Userspace), macOS is moving from third-party macFUSE to Apple's
  **FSKit** (requiring a small Swift app extension), and Windows uses
  **WinFsp** or **Projected File System (ProjFS)**. Rust offers pure-Rust
  Linux FUSE (`fuser`), Windows bindings for WinFsp/ProjFS, and zero-cost
  FFI to small platform shims. Go's `hanwen/go-fuse` is battle-tested in
  pure Go on Linux, while cross-platform Go mounts (`cgofuse`) introduce cgo
  or C shims that blunt Go's cross-compilation advantage.
- **Cryptography.** Go's standard library (`crypto/*`) is a real strength:
  cohesive, vetted, and maintained by one team. Rust's crypto ecosystem
  (RustCrypto, `ring`/`aws-lc-rs`, `rustls`, `blake3`) is fast and widely
  audited, though split across crates that Collective must select and pin
  deliberately.

### Contributors and coding agents

Go has the fastest compiles and gentlest onboarding. Rust carries a steeper
learning curve and slower build times, especially once networking and Tor
dependencies enter the graph. Two factors outweigh that tax for Collective:

1. **Existing team experience.** The current development team already has
   production experience in Rust, eliminating the initial ramp-up cost for
   core contributors.
2. **Compile-time guardrails for humans and coding agents.** Exhaustive
   `Result`/`Option` and `match` checks, ownership across async boundaries,
   `Send`/`Sync` race prevention, and Clippy rules banning `HashMap` or
   ambient clocks in core crates catch defects before tests even run —
   especially valuable when coding agents generate or refactor code.

## Why Rust won, costs accepted, and when to revisit

Rust is the only candidate that combines repeatable simulation of idiomatic
async host code, compile-time memory and data-race safety on untrusted peer
bytes, low-memory static binaries with official embeddable Tor (Arti) and
clean OS FFI, and strong compiler guardrails for a team that already knows
it.

**Costs we accept:**

- Slower compile times than Go, mitigated by keeping core format, storage,
  and protocol crates lean and separate from heavy transport crates.
- Higher onboarding friction for external contributors new to Rust.
- Curating and auditing third-party cryptography crates instead of relying
  on a single standard-library suite.
- Ongoing lint-enforced determinism hygiene in core crates and small
  platform-native shims where an OS requires them (such as macOS FSKit).

**What would justify revisiting.** Because stored formats do not depend on
Rust, hosts or tools can be rewritten without invalidating stored editions.
Revisit this choice if:

- Rust's async/lifetime complexity or build times persistently slow core
  work even after isolating heavy transports;
- a required platform integration — notably Arti for onion services or
  cross-platform mounted filesystems — proves materially worse in Rust than
  in Go or another candidate; or
- contributor onboarding in Rust becomes a primary bottleneck to maintaining
  Collective.

## Keeping stored formats independent of the language

[ADR 0002](./0002-immutable-content-addressed-merkle-dags.md) identifies
every object by a hash of its stored bytes, and
[ADR 0003](./0003-storage-objects-and-application-entities.md) separates
visible links from an opaque payload carrying a versioned entity. If stored
bytes are defined implicitly by how a Rust struct happens to serialize, an
independent reader cannot compute the same identifiers, and a routine
refactor or library upgrade can silently break existing editions.

### What every format specification and its test vectors must include

Every stored format used in an edition — object envelope, link list,
identifier encoding, and each versioned entity schema — must publish a
self-contained specification defining:

1. **Exact wire layout and types.** Every field's byte encoding (integer
   width and endianness, explicit wire keys or field positions, byte strings
   versus UTF-8 text, length prefixes, framing) — never language types like
   `usize` or "a serialized enum".
2. **Canonical encoding rules.** One valid byte sequence per logical value
   so independent writers compute identical identifiers and preserve
   deduplication: definite lengths only, shortest integers, fixed field or
   key order, sorted duplicate-free links
   ([ADR 0003](./0003-storage-objects-and-application-entities.md)), and no
   absent-versus-null ambiguity. Where a stage may vary per write (such as
   compression level or randomized encryption), state clearly which bytes
   are canonical and which are writer-chosen.
3. **Hash boundaries and identifier encoding.** The exact byte span hashed,
   the hash algorithm, binary and text identifier encodings, and the rule
   that hosts and readers always hash the **raw received bytes** rather than
   re-serializing decoded data.
4. **Versioning and unknown inputs.** How format and schema versions are
   tagged, immutability of published versions, and exact behavior on unknown
   fields, entity versions, or link formats (preserving
   [ADR 0003](./0003-storage-objects-and-application-entities.md)'s rule
   that unreadable links are never treated as empty).
5. **Validation invariants and resource bounds.** Required checks (valid
   UTF-8, sorted unique links, no duplicate keys, no trailing bytes) and
   maximum sizes, link counts, and nesting depths against untrusted input.

Alongside each specification, commit language-neutral **test vectors** (raw
binary fixtures plus structured hex and logical field descriptions):

- **Valid vectors:** minimal objects (a leaf page with zero links),
  representative multi-object editions (`R1`, book `B1` linking to `P1` and
  `Q`, leaf pages), boundary values (zero, max integers, multi-byte UTF-8),
  and fixed-key/fixed-nonce vectors for compressed or encrypted stages. Each
  gives logical input, exact expected bytes, exact expected identifier, and
  expected decoded links and payload fields.
- **Malformed vectors:** negative cases every conforming decoder must reject
  rather than silently repair or accept — truncated bytes, trailing bytes,
  non-canonical encodings (overlong integers, unsorted keys, forbidden
  indefinite lengths), structural errors (unsorted or duplicate links,
  duplicate keys, invalid UTF-8, wrong wire types), identifier mismatches
  (wrong hash or single flipped bit), hostile bounds (declared length past
  EOF or over spec maximums, excessive nesting), and unsupported link
  formats versus unsupported entity schema versions.

### Stopping library defaults and refactors from changing stored bytes

Deriving serialization directly from domain structs makes stored bytes
fragile: renaming a Rust field alters a wire key, reordering fields alters
positional encodings, upgrading a serialization crate can shift default
integer or byte-array encodings, and re-serializing an object to check its
hash couples verification to the current encoder. Collective prevents silent
drift with four rules:

1. **Separate wire encoding from domain types.** Encode and decode through
   an explicit wire layer with fixed, spec-defined keys, tags, and layouts
   independent of Rust field names, enum names, or struct order.
2. **Pin canonical options explicitly.** Specify byte-string encoding,
   definite lengths, key order, and optional-field representation in code
   rather than inheriting serialization library defaults.
3. **Verify hashes over raw received bytes.** Hash the exact byte slice
   received before decoding, and retain or forward those exact bytes.
4. **Lock exact bytes in CI.** Run encode, decode, round-trip-to-exact-bytes,
   and reject-malformed tests against committed vectors on every change so
   any single-byte drift fails immediately.

### When a specification is ready for durable data

Early milestones and in-memory simulations may use **draft formats** that
change freely, provided they are marked unstable and never promised for
long-term retention. Before a format stores data people expect to keep and
cite years later, it must pass five gates:

1. A published, self-contained specification that makes no reference to Rust
   source code or crate internals.
2. Committed valid, boundary, and malformed test vectors with exact bytes
   and identifiers.
3. Passing conformance tests in Collective's Rust implementation.
4. **Second-implementation verification:** an independent decoder and
   verifier written in a second language (such as Python or Go) from the
   specification alone — importing no Collective code — passes every valid
   and malformed vector, proving no hidden rule lives only in Rust.
5. **Version freeze:** once released for durable data, that version's byte
   layout never changes; incompatible changes introduce a new version.

## Checking an independent reader

Suppose years later another group writes a reader for the
[library collection](./0001-decentralized-local-first-storage.md#when-a-branch-goes-offline)
in Python or Go using only the published specifications and test vectors.

1. **Check the test vectors first.** The group runs its decoder and
   identifier function against the repository's committed fixtures. For
   every valid vector, hashing the raw bytes must yield the exact expected
   identifier, parsing links must yield the exact sorted list, and decoding
   the payload must yield the exact logical fields. Every malformed vector —
   truncated data, trailing garbage, unsorted links, non-canonical integers,
   tampered bytes, oversized lengths — must be rejected.
2. **Verify and read page 7 offline from citation `R1`.** Using only `R1`
   and objects retrieved from surviving branches:
   - Hash `R1`'s raw bytes per the spec and verify they match `R1`. Parse
     visible links (`B1`, `A`), decode (and decrypt, if needed) the
     collection payload, confirm required links match, and find `B1`.
   - Hash `B1`'s raw bytes to verify `B1`, parse links (`P1`, `Q`), decode
     the book payload, verify the links match, and locate page 7 at `P1`.
   - Hash `P1`'s raw bytes to verify `P1`, confirm it has no links, and read
     page 7 ("1890").
3. **Check writing (optional).** If the second implementation also writes a
   corrected page `P2` ("1891") and book `B2` linking to `P2` and `Q`, it
   first verifies its encoder matches the valid vectors byte for byte. Under
   the same canonical rules, both Collective's Rust software and the
   independent tool compute identical bytes and identifiers, keeping
   deduplication and verification intact without sharing any code.
