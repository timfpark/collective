---
title: Architecture Decision Records
description: Index of architectural decisions
author: Tim Park
ms.date: 2026-12-27
ms.topic: reference
keywords:
  - adr
  - architecture
estimated_reading_time: 2
---

## Purpose

Architecture decision records capture consequential technical choices, the
alternatives weighed against them, and the trade-offs accepted. An ADR explains
why the application is built the way it is, so a later reader can tell a
deliberate decision from an accident.

Decisions that have not been made yet carry a story in the Github Backlog
alongside the delivery work they unblock.

Every subsystem shares this log and its numbering, including decisions that
affect only one subsystem. ADR and backlog numbers are independent. Each record
starts with a concise and highly readable `Decision summary` so contributors
and coding agents can read the active decisions without paging through
rejected options, and lists the subsystems it governs in its `subsystems`
frontmatter repeated in the `Subsystems` column below.

When a new ADR amends one or more earlier ADRs, record the amendment
bidirectionally: list `amends [ADR NNNN](./NNNN-slug.md)` on the new ADR's
`Status` line and add `amended YYYY-MM-DD by [ADR NNNN](./NNNN-slug.md)` to
each amended ADR's `Status` line.

## Records

| ADR                                                                   | Title                                                           | Subsystems                                              | Summary                                                                                                                                                                                    | Status   |
|-----------------------------------------------------------------------|-----------------------------------------------------------------|---------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------|
| [0001](./0001-decentralized-local-first-storage.md)                   | Decentralized, local-first storage                              | Storage, Filesystem, Versioning, Networking             | Participants set storage limits and choose what to keep. They read and verify retained data and stage edits offline. Fetching or confirming other copies requires peers.                   | Accepted |
| [0002](./0002-immutable-content-addressed-merkle-dags.md)             | Immutable, content-addressed Merkle DAGs                        | Storage, Filesystem, Versioning, Networking             | A root CID identifies an immutable edition. Readers verify one page along its path from the root. Edits write a new root and reuse unchanged objects.                                      | Accepted |
| [0003](./0003-storage-objects-and-application-entities.md)            | Storage objects and application entities                        | Storage, Filesystem, Versioning, Networking             | Each object lists the children it needs beside an opaque payload. Hosts follow links to keep a dataset or shard they cannot read. Only readers can detect a wrong list.                    | Accepted |
| [0004](./0004-implementation-language-and-stored-formats.md)          | Implementation language and language-independent stored formats | Storage, Filesystem, Versioning, Networking, Simulation | Collective's hosts and tools use Rust for repeatable async simulation, memory safety, and native binaries. Published byte specs and test vectors define stored formats.                    | Accepted |
| [0005](./0005-deterministic-simulated-network.md)                     | Deterministic simulated network                                 | Storage, Networking, Simulation                         | Real host code runs on a single-threaded executor with injected clock, randomness, tasks, storage, and wire-encoded transport so one seed repeats thousands of hosts.                      | Accepted |
| [0006](./0006-transport-independent-service-interfaces.md)            | Transport-independent service interfaces                        | Storage, Networking, Simulation                         | Local storage stays separate from a narrow runtime-neutral peer transport seam carrying wire bytes and chunked streams; direct TCP and isolated Tor share HTTP/1.1.                        | Accepted |
| [0007](./0007-workspace-layout-and-dependency-rules.md)               | Workspace layout and dependency rules                           | Storage, Filesystem, Versioning, Networking, Simulation | Single-responsibility crates use four kinds (`kit`, `contract`, `implementation`, `binary`) plus runtime tiers enforced by `no_std`, Clippy, and `cargo metadata`.                         | Accepted |
| [0008](./0008-scorecard-for-evaluating-changes.md)                    | Scorecard for evaluating network and storage changes            | Storage, Filesystem, Versioning, Networking, Simulation | Eight separate user-visible dimensions with floors, targets, paired seeds, direct/Tor runs, holdouts, and real-machine checks govern protocol and storage changes.                         | Accepted |
| [0009](./0009-self-describing-cids-and-composable-codecs.md)          | Self-describing content identifiers and composable codecs       | Storage, Filesystem, Versioning, Networking             | CIDs identify raw bytes and hash algorithms; readers decode namespaced entities, and durable readers reject draft IDs despite the preview exception (amended by 0016, 0019).               | Accepted |
| [0010](./0010-read-access-control-key-distribution-and-revocation.md) | Read access control, key distribution, and revocation           | Storage, Filesystem, Versioning, Networking             | Entities carry tagged `ObjectRef` capabilities inside opaque payloads while anonymous access envelopes wrap roots for offline reads, delegation, and forward revocation.                   | Accepted |
| [0011](./0011-user-walkthrough-and-day-1-day-2-workflows.md)          | User walkthrough and Day-1 / Day-2 workflows                    | Storage, Filesystem, Versioning, Networking             | One binary supports shareable artifacts, an optional foreground host, explicit consent, working folders and Stage 4 manifests (amended by 0012, 0013, 0019, 0023).                         | Accepted |
| [0012](./0012-threat-model-and-privacy-goals.md)                      | Threat model and privacy goals                                  | Storage, Filesystem, Versioning, Networking, Simulation | Separate public and private pools, use bridged Tor and limit abuse locally. Require encryption and blinding for every durable account store (amends 0011; amended by 0026).                | Accepted |
| [0013](./0013-commit-history-edition-chaining-and-mutable-heads.md)   | Commit history, edition chaining, and mutable collection heads  | Storage, Filesystem, Versioning, Networking             | Immutable commits link only data roots and keep parents in payloads. Signed heads advance living collections with rollback protection (amends 0011; amended by 0016).                      | Accepted |
| [0014](./0014-shards-as-unit-of-replication.md)                       | Shards as the unit of replication over generic Merkle DAGs      | Storage, Versioning, Networking, Simulation             | Shards commit bare-CID object inventories in canonical paged Merkle manifests with link-verified graph boundaries, staying reusable across edits and redundancy-agnostic.                  | Accepted |
| [0015](./0015-shard-partitioning-and-edition-indexes.md)              | Shard partitioning, locality, and edition indexes               | Storage, Versioning, Networking, Simulation             | Use single-root 32 KiB subtree cuts, separate shared branches, and a flat entry directory in experiments. Missed edit and repair deadlines rule out default activation.                    | Accepted |
| [0016](./0016-application-entity-schemas.md)                          | Namespaced entity types, versions, and reader compatibility     | Filesystem, Versioning                                  | Applications choose types without a registry. Readers match the namespace UUID, local type name and version, keep old decoders and check child links (amends 0009, 0013).                  | Accepted |
| [0017](./0017-shard-redundancy-placement-and-repair.md)               | Shard redundancy, placement, repair, and Reed-Solomon coding    | Storage, Versioning, Networking, Simulation             | Keep full copies across independent hosts. Check possession with live bytes and distinguish sleep from departure. Coded fragments missed copy targets and remain experimental.             | Accepted |
| [0018](./0018-read-only-filesystem.md)                                | Read-only filesystem entities and path resolution               | Filesystem, Versioning                                  | Readers resolve names from one immutable directory, list entries without opening children and verify only the objects needed for a file or byte range.                                     | Accepted |
| [0019](./0019-cli-sessions-and-hosting-consent.md)                    | CLI sessions and explicit hosting consent                       | Storage, Filesystem, Networking                         | Run standalone or attach to an explicit foreground `collective host`. Reading never implies serving. Draft preview: public, in memory and loopback only (amends 0011, 0009).               | Accepted |
| [0020](./0020-joining-bootstrap-and-network-membership.md)            | Joining, bootstrap and network membership                       | Networking, Simulation                                  | Start with independent contacts, then ask for a few more within the same pool. Private pools require an invitation, not a read key. Joining never implies serving.                         | Accepted |
| [0021](./0021-scoped-peer-identities.md)                              | Scoped peer identities and authenticated endpoint changes       | Networking, Simulation                                  | Recognize servers by key within one pool. Signed updates change where to dial, not whom to trust. Verify each connection and keep readers and publishers separate from servers.            | Accepted |
| [0022](./0022-peer-session-authentication.md)                         | Peer session authentication and per-operation authorization     | Networking                                              | Verify the server and any named caller on the same connection. Recheck membership, consent and access to the requested data for each call or stream, even on a reused connection.          | Accepted |
| [0023](./0023-working-folders-and-local-editions.md)                  | Working folders and local editions                              | CLI, Filesystem, Versioning, Storage                    | Review and save a whole folder offline. Read earlier versions without replacing current work. Sharing needs separate consent and a versioned link (amends 0011; amended by 0027).          | Accepted |
| [0024](./0024-engineering-health.md)                                  | Engineering health: developer feedback and test effectiveness   | Tooling, CI, Docs                                       | Time existing checks. Measure clean builds, warm edits and coverage outside review. Confirm slowdowns on comparable runs. Collective owns the policy; Fabrica is optional.                 | Accepted |
| [0025](./0025-local-storage-and-crash-consistency.md)                 | Local storage, crash consistency and the engine test            | Storage, Versioning                                     | Acknowledge a local save only when the protected edition, pins and history can recover together. Compare three embedded stores on real disks before choosing one.                          | Accepted |
| [0026](./0026-local-store-protection.md)                              | Local store protection and host-local keys                      | Storage, CLI                                            | Encrypt every durable account store and hide lookup names. Use a host-local key. If it is unavailable, stop and offer recovery rather than replacing it (amends 0012).                     | Accepted |
| [0027](./0027-durable-public-object-profile.md)                       | Durable public objects and citation compatibility               | Storage, Versioning, Spec, Docs                         | Use SHA-256 and one encoding for public editions. Freeze only independently verified bytes. Keep old readers and rebuild from original files, never preview caches (amends 0023).          | Accepted |
