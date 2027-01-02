# Iroh: Direct Peer-to-Peer Connections by Public Key

- **Source URL:** [https://github.com/n0-computer/iroh][iroh-repo]
  (README from `main`)
- **HN discussion:** [HN item 44379173][hn-thread] ([summary][discussion])
- **Article date:** Living repository README (copyright 2025)
- **HN discussion date:** June 25, 2025
- **Author / Organization:** n0, Inc. ([iroh.computer][iroh-home])
- **Status note:** The archived `main` README reflects post-June-2025 naming
  updates (`EndpointId` and the `noq` QUIC implementation), whereas the June
  2025 [HN discussion][discussion] refers to `NodeId` and n0's fork of `quinn`.

## Overview

Iroh is a Rust networking library from n0, Inc. designed around a single
abstraction: dialing any peer directly by its public key without manual IP,
port, or NAT management. Framed under the tagline *"less net work for
networks,"* Iroh treats reliable peer-to-peer connection establishment as a
focused reusable building block rather than a monolithic platform.

Instead of requiring applications to assemble discovery, NAT traversal,
encryption, and stream multiplexing themselves, Iroh exposes an async
`Endpoint` that automatically attempts direct UDP hole-punching and falls back
to public or self-hosted relay servers whenever restrictive firewalls block
direct paths. Higher-level data-plane protocols — such as content-addressed
blob transfer, pub/sub gossip, or key-value documents — compose cleanly on top
of Iroh connections via QUIC Application-Layer Protocol Negotiation (ALPN).

## Technical architecture and key claims

- **Public-key dialing (`EndpointId`):** Applications address remote peers by
  public key rather than network location. Iroh resolves current addresses
  through pluggable discovery services — including its own DNS/Pkarr lookup
  server (`iroh-dns-server`, deployed at `dns.iroh.link`), local mDNS, or the
  BitTorrent Mainline DHT — and maintains the fastest reachable path as
  endpoints move across networks.
- **QUIC transport via `noq`:** All peer connections run over QUIC (using n0's
  `noq` library), providing authenticated end-to-end encryption, concurrent
  prioritized bidirectional streams without head-of-line blocking, and an
  unreliable datagram transport out of the box.
- **Hole-punching with seamless relay fallback:** Iroh starts connectivity
  reliably and attempts NAT hole-punching to upgrade to direct peer-to-peer
  paths. When hole-punching fails, encrypted traffic flows through an open
  ecosystem of public relays (running the open-source `iroh-relay` crate, which
  users can also self-host). Continuous latency and throughput telemetry is
  published at [perf.iroh.computer][iroh-perf].
- **ALPN-based protocol composition:** Accepting endpoints register one or more
  `ProtocolHandler` implementations on a `Router`, keyed by QUIC ALPN byte
  strings (for example `b"iroh-example/echo/0"`). A minimal echo client and
  server require only tens of lines of async Rust.
- **Modular workspace and companion protocols:** The core workspace separates
  `iroh` (hole-punching and relay communication), `iroh-relay` (relay client
  and server), `iroh-base` (shared types such as `EndpointId` and `RelayUrl`),
  and `iroh-dns-server`. Separate companion crates build directly on top:
  - [`iroh-blobs`][iroh-blobs]: BLAKE3 content-addressed blob transfer scaling
    from kilobytes to terabytes.
  - [`iroh-gossip`][iroh-gossip]: lightweight publish-subscribe overlay
    targeted at phone-class resource budgets.
  - [`iroh-docs`][iroh-docs]: eventually consistent key-value store referencing
    `iroh-blobs` data.
- **Licensing and cross-language access:** Dual-licensed under MIT and
  Apache-2.0, with non-Rust language bindings developed in [`iroh-ffi`][iroh-ffi].

## Scope, limitations, and stated trade-offs

- **Deliberately coupled to QUIC and a single cryptographic suite:** Iroh
  prioritizes simplicity and reliability over protocol-agnostic configurability.
  It is tightly bound to QUIC (not swappable for arbitrary transports) and
  opinionated about Ed25519 keys and BLAKE3 hashes in its ecosystem rather than
  supporting arbitrary multihash or key-type combinations.
- **Requires `std` (no `no_std` support):** Because QUIC implementations in
  Rust currently depend on `std`, Iroh cannot target bare-metal embedded
  environments such as `no_std` Embassy microcontrollers (the smallest target
  cited by maintainers in the [HN thread][discussion] is ESP32).
- **Relays trade "pure P2P" for real-world reachability:** Relying on public or
  self-hosted relay servers makes connections far more dependable behind
  symmetric NATs and strict firewalls, at the cost of operating or trusting
  relay infrastructure for availability and connection-metadata visibility
  (payloads remain end-to-end encrypted).
- **Rust-first ergonomics:** While `iroh-ffi` exists, idiomatic first-class
  support is centered on Rust; other languages depend on FFI wrappers that lag
  the native crate.

## Relevance to Collective

- **Candidate future direct-mode transport behind a narrow seam:** Collective
  decouples host logic from networking via `PeerTransport` and currently
  standardizes HTTP/1.1 over direct TCP and isolated Tor ([ADR 0006][adr-6],
  [ADR 0012][adr-12]). Iroh's public-key dialing, QUIC stream multiplexing, and
  relay-assisted NAT traversal represent a strong blueprint — or potential
  plug-in adapter — for future direct-mode connectivity behind residential NAT
  and CGNAT without compromising Collective's transport-independent core.
- **Privacy posture contrast (relays vs Tor):** Iroh's relays hide payload
  plaintext but observe peer IP addresses and connection timing, and its
  direct hole-punching intentionally exposes peer IPs to each other. Collective
  must preserve isolated bridged Tor as a separate privacy posture so private
  or censored users never leak IPs via opportunistic hole-punching
  ([ADR 0012][adr-12]).
- **Opinionated cryptography vs self-describing durability:** Iroh pins Ed25519
  and BLAKE3 for lean engineering, whereas Collective commits to
  self-describing CIDs with explicit hash tags and composable payload codec
  headers ([ADR 0009][adr-9]) so archived datasets remain verifiable and
  decodable offline even as cryptographic primitives evolve over decades
  ([ADR 0004][adr-4]).
- **Disciplined scoping and continuous benchmarking:** Iroh's focus on a small,
  well-factored workspace of single-purpose crates and continuous performance
  measurement ([perf.iroh.computer][iroh-perf]) resonates directly with
  Collective's crate-dependency rules ([ADR 0007][adr-7]) and scorecard-driven
  evaluation discipline ([ADR 0008][adr-8]).

[iroh-repo]: https://github.com/n0-computer/iroh
[iroh-home]: https://iroh.computer
[iroh-perf]: https://perf.iroh.computer
[iroh-blobs]: https://github.com/n0-computer/iroh-blobs
[iroh-gossip]: https://github.com/n0-computer/iroh-gossip
[iroh-docs]: https://github.com/n0-computer/iroh-docs
[iroh-ffi]: https://github.com/n0-computer/iroh-ffi
[hn-thread]: https://news.ycombinator.com/item?id=44379173
[discussion]: ./discussion.md
[adr-4]: ../../adrs/0004-implementation-language-and-stored-formats.md
[adr-6]: ../../adrs/0006-transport-independent-service-interfaces.md
[adr-7]: ../../adrs/0007-workspace-layout-and-dependency-rules.md
[adr-8]: ../../adrs/0008-scorecard-for-evaluating-changes.md
[adr-9]: ../../adrs/0009-self-describing-cids-and-composable-codecs.md
[adr-12]: ../../adrs/0012-threat-model-and-privacy-goals.md
