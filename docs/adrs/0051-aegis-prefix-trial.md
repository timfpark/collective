---
title: Hashing the object prefix for one AEGIS-256 trial
description: What two independent readers must check before we repeat the private save experiment.
author: Collective contributors
ms.date: 2027-01-01
ms.topic: reference
keywords:
  - adr
  - content encryption
  - key commitment
  - interoperability
estimated_reading_time: 3
subsystems:
  - Storage
  - Simulation
  - Spec
  - Docs
---

## Decision summary

Status: Proposed; amends
[ADR 0009](./0009-self-describing-cids-and-composable-codecs.md);
amends [ADR 0040](./0040-provisional-algorithm-selection.md)

**Test AEGIS-256 with a 32-byte tag and SHA-256 of the exact object
prefix as its only associated data.** Replace Orion CTX only in the
next disposable, synthetic private save experiment. Keep adaptive
Brotli for eligible content and Hybrid Public Key Encryption (HPKE)
with ML-KEM-768 for key delivery. Keep the direct-prefix rule for
every other encrypted profile.

**Scope.** The [positive screen (#691)](../../crates/collective-sim-cli/docs/external/content-encryption-experiment.md#implementation-screen)
is not approval. Human review and merge of this proposal would authorize
**only** [the native interoperability checks (#722)](https://github.com/timfpark/collective/issues/722).
No identifiers, format changes, real data, durable writes, protected
trials or deployment. Public v1 remains the only durable profile.
The preview and scorecard stay unchanged.

## Why change the experiment?

Maya can recover the key to Sam's file, but can she open it without
Sam's software? The [earlier checks](../../crates/collective-sim-cli/docs/external/dpc-implementation-path.md)
found no maintained second-language reader for Orion's exact CTX
bytes. Ordinary XChaCha20-Poly1305 cannot read them. Keep that veto.

The visible prefix is **associated data**: the reader authenticates it
but anyone can see it. The earlier AEGIS-256 trial passed it directly
to the cipher. The writer chooses the links. We need **key commitment**:
even a dishonest writer must not be able to give two readers different
keys that open the same ciphertext. The assumption for fixed associated
data alone does not settle this question.
[RFC 10032 section 9.1.2](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.1.2)
describes the hash option for writer-controlled data. It lets both
readers use existing libraries without changing how they receive keys
or inventing a tag. Hashing adds work but no stored bytes. The longer
nonce costs eight bytes per object over CTX. Neither earlier trial
measured this combination.

## Which bytes must match?

Use a distinct trial identity, never an alias for the old `aegis_256`
or `orion_ctx` experiment. With a 32-byte object key:

```text
prefix          = envelope_version || link_count || sorted links || payload_codec
associated data = SHA-256(prefix)
payload_bytes   = nonce[32] || ciphertext || tag[32]
```

Each side independently hashes the original contiguous bytes through
all four codec bytes, including the encoded count and every distinct
child identifier in canonical order. Pass the 32 raw digest bytes to
authenticated encryption and decryption. Never reserialize, store a
digest field, substitute the whole-object hash or try another binding.

Bound the raw object and verify its content identifier (CID) over **all**
received bytes before parsing. Hosts stop at the visible envelope and
never get keys. Readers check the canonical prefix, trial identity and
keyed reference, then authenticate before decompressing or decoding.
Check required children against the links. On failure return no file
bytes and never retry another mode or plaintext.

## One default, not one writer

One collection default selects how to write **new private objects**.
It does not select an author or change how to read an existing object.
Two authorized writers can edit offline without a shared writer secret
or nonce counter. Each independently draws a fresh random key and nonce
for every new or changed object, including undo. Never reuse a nonce
with the same key, as [RFC 10032 section 9.1.1](https://www.rfc-editor.org/rfc/rfc10032.html#section-9.1.1)
requires. Reuse unchanged objects and their keys only within the
[authorized scope](./0010-read-access-control-key-distribution-and-revocation.md).
Reproducible test randomness is for disposable fixtures only.

## What evidence is still required?

1. Require matching Rust and C results in both directions on native
   Linux and macOS with the [screened releases](../../crates/collective-sim-cli/docs/external/dpc-implementation-path.md#draft-aegis-256-path).
   Stop for human review on missing evidence, a mismatch or a veto.
2. Only then [repeat DPC-3b and DPC-5 (#723)](https://github.com/timfpark/collective/issues/723)
   with that exact profile, including hashing. Keep the controls and
   limits. Replay the paired Full suite separately on direct and
   simulated Tor. Measure each configuration in its own process on
   both platforms, with a 768 MiB peak memory limit including I/O.
3. Require [independent human review and protected confirmation (#638)](https://github.com/timfpark/collective/issues/638)
   on the frozen build. Neither this merge nor matching bytes establish
   security. All [ADR 0040 gates](./0040-provisional-algorithm-selection.md#what-would-allow-qualification-to-start)
   stand. Only a positive, human-approved [decision (#639)](https://github.com/timfpark/collective/issues/639)
   can start qualification. Before any freeze require published byte
   specifications, independent implementations agreeing on valid,
   boundary and rejection vectors, and
   [human review of the final bytes (#546)](https://github.com/timfpark/collective/issues/546).
   Never promote draft identifiers.
