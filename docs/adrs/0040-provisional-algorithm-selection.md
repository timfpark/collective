---
title: Provisional algorithm selection, pending qualification
description: Why we will evaluate adaptive Brotli, CTX and HPKE with ML-KEM-768 together before committing to a permanent way to save and share files.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - compression
  - content encryption
  - recipient access
  - offline recovery
estimated_reading_time: 9
subsystems:
  - Storage
  - Filesystem
  - Versioning
  - Spec
  - Scorecard
  - Docs
---

## Decision summary

Status: Accepted; amends
[ADR 0036](./0036-private-saves-and-adaptive-compression.md);
amended 2027-01-01 by [ADR 0051](./0051-aegis-prefix-trial.md) (proposed)

**Prioritize one tested combination for further engineering.** In the
next private save trial, use **adaptive Brotli** to compress eligible content
when it saves space, **XChaCha20-Poly1305-BLAKE2b-256 CTX** to encrypt
each object, and **Hybrid Public Key Encryption (HPKE) with ML-KEM-768**
to deliver keys to authorized readers. This provisional selection tells
us what to test next, not what to write to users' archives.

**No-go for durable adoption.** The combined trial exceeded its memory
limit and lacks both confirmation on unseen inputs and independent
security review. Keep uncompressed plaintext public v1 as the only
durable profile (a combination of formats readers must support).
It cannot substitute for private saves and adaptive compression in the
first general-purpose release.

Require human approval of this decision and its evidence. Closing
[#545 (DPC-6)](https://github.com/timfpark/collective/issues/545) does
not unblock qualification or delivery. Only a positive, human-approved
follow-up ADR based on new evidence can start qualification.

**Scope.** This records the result of
[#544](https://github.com/timfpark/collective/issues/544) against
[#540](https://github.com/timfpark/collective/issues/540). It assigns
no identifiers, freezes no bytes, changes no scorecard controls and
authorizes no implementation, deployment or change to the preview.

*The [implementation check](../../crates/collective-sim-cli/docs/external/dpc-implementation-path.md#why-veto-ctx)
vetoed Orion CTX. ADR 0051 proposes testing AEGIS-256 with a hashed
object prefix in its place. Require native interoperability before
repeating the combined trial. The original measurements and all four
qualification gates below stand.*

## What can a reader rely on?

Maya keeps Sam's blog. Years later Sam is offline and the software
writes new files differently. Maya must still be able to verify each
retained object against its original content identifier (CID) and open
the page without contacting a service. We can retire a writer but must
maintain its decoder, including the original limits and error rules.

| Edition | Approved for durable use today |
| --- | --- |
| Plaintext public | Only [public object v1](../../spec/formats/public-object-v1.md) and [public history v1](../../spec/formats/public-history-v1.md): SHA-256, v1 envelope and codec, canonical namespaced serialization, compression `none`, encryption `none`, public references without keys, no recipient envelope. No compressed alternative. |
| Capability-encrypted public | **None.** The trial did not test an openly distributed bundle. Private grants cannot qualify this path. |
| Private | **None**, even with compression off or a single reader. No content cipher and recipient combination qualifies. Refuse the operation rather than write plaintext or use classical-only delivery. |

Public v1 remains the baseline for separately authorized public work,
not approval of a filesystem layout, saving command or public projection.
The [disposable preview](./0019-cli-sessions-and-hosting-consent.md)
stays public, in memory and on same-machine loopback.

## Which alternatives reached the combined trial?

The linked trials give reproduction commands, inputs, implementation
versions and measurement limits. These are synthetic experiments, not
supported libraries for durable writes.

- **Lossless compression** ([#542](https://github.com/timfpark/collective/issues/542),
  [DPC-2](../../crates/collective-sim-cli/docs/external/compression-experiment.md)).
  Against `none`, LZ4 (`lz4_flex` 1.0.1, independent block) used little
  processor time. Brotli (9.1.6, quality 4, window bits 20) sent fewer
  bytes. On the cold journal read they sent 406,293 and 216,390 bytes
  respectively. Zstandard (`ruzstd` 0.9.1 Fastest) also saved space but
  fell between them at 299,261 bytes and took more processor time to
  decode than either. DPC-5 therefore compared LZ4 and Brotli with `none`.
- **Content encryption** ([#543](https://github.com/timfpark/collective/issues/543),
  [#604](https://github.com/timfpark/collective/issues/604),
  [DPC-3 and 3b](../../crates/collective-sim-cli/docs/external/content-encryption-experiment.md)).
  Require key commitment: one ciphertext cannot open under two keys.
  Bare AES-256-GCM and ChaCha20-Poly1305 do not provide it. AEGIS-256
  used less processor time than CTX but lacks the same commitment
  guarantee when the writer controls the authenticated link list.
  It added 1,587 bytes over three retained
  editions versus 1,467 for Orion 0.18.2's XChaCha20-Poly1305-BLAKE2b-256
  CTX. Only CTX went forward, **for measurement**. Its implementation
  is experimental and unaudited. The [other implementations](../../crates/collective-sim-cli/docs/external/content-encryption-experiment.md#implementation-screen)
  lacked reviewed, maintained support for this interface or required
  different framing. Do not assemble a new cipher.
- **Recipient wrapping** ([#541](https://github.com/timfpark/collective/issues/541),
  [DPC-4](../../crates/collective-sim-cli/docs/external/recipient-experiment.md)).
  A slot encrypts a target CID and key for one reader. DPC-4 used
  Hybrid Public Key Encryption (`hpke` 0.15.3, single-shot Base mode,
  HKDF-SHA256, ChaCha20-Poly1305) with either ML-KEM-768 or X-Wing
  (ML-KEM-768 plus X25519). A 4 MiB trial envelope fit at most 3,569
  or 3,474 slots respectively. At 1,000 readers the envelopes cost
  1,175,114 and 1,207,114 bytes respectively. Scanning all slots and
  opening the edition took 11.814 and 59.812 ms at the 95th percentile
  (p95) on the build host. Adding one reader still replaced the entire
  envelope. Neither implementation has the required independent review
  or evidence of recipient anonymity across changes. No subgroup scheme
  was tested. DPC-5 measured both alternatives.

## What did a complete save and read cost?

Use the [DPC-5 Full and hardware results](../../crates/collective-sim-cli/docs/external/dpc-experiment.md#full-and-build-host-evidence-for-dpc-6)
and [reproduction procedure](../../crates/collective-sim-cli/docs/external/dpc-experiment.md#reproduce-the-comparison).
The release run at `8a370b0fa5e725aa11b19cb505623b85631301ab` used
`dpc-trial`. SHA-256 prefixes identify the executable (`367b47b51695`),
Full manifest (`145310e35f88`) and local report (`697ccee7adc7`).
Match the plan, inputs and archive fingerprints, not local timings.

Each of `none`, LZ4 and Brotli ran in plaintext and with CTX plus each
wrapping scheme for 1, 5 and 1,000 initial readers. All 21 combinations
replayed identically on 20 paired seeds (`10000..=10019`) **separately**
on direct and simulated Tor: 840 results. Direct is a cost control,
not a private route. The flat layout used 4 KiB inline files and 1 MiB
parts. Cases with 257 names or parts were unsupported, not successes.

The trial compared each writer to `none` **under the same protection**.
Blog history and mixed files each had to save at least 5% at the median
on both retained bytes and bytes sent for cold reads, with an improving
paired 95% interval excluding zero and two-sided Wilcoxon `p < 0.05`.
The two networks gave the same byte reductions. Seeds varied network
timing, not folder contents.

| Workload | Observations and consequence |
| --- | --- |
| Blog history | Both compressors cleared both margins through five readers. Brotli saved 92.28% retained / 79.03% sent for plaintext, 75.85% / 46.62% with one ML-KEM reader and 50.42% / 21.09% with five. At 1,000 readers slots dominated: only 0.60% / 0.15% with ML-KEM and 0.58% / 0.15% with X-Wing. Neither beat `none` by enough. |
| Mixed folder | Both cleared both margins even with 1,000 X-Wing readers: LZ4 saved 22.00% / 18.62%, Brotli 23.86% / 20.19%. Across all checkpoints together only Brotli through five readers cleared both margins. |
| Small files, dense media and seeks | Skip the short index and dense media. No dense savings or expansion. Compression cannot fix the layout: in DPC-2 a 64 KiB video seek across a boundary still decoded 32 times the requested bytes. |
| One-byte correction and undo | With Brotli and five ML-KEM readers the correction changed six objects (7,052 bytes), reusing one. Undo added 7,047 bytes versus zero for public. Fresh encryption costs space even when the files match an earlier save. |
| Cold journal and repair | With five ML-KEM readers, Brotli cut virtual p95 to the first verified MiB from 653 to 139 ms direct and 1,648 to 1,134 ms on simulated Tor. Repair took 28.33 and 67.59 seconds respectively. Private opens needed six requests versus five public. |

The five-reader ML-KEM/Brotli run added 103,980 graph bytes, 104,259
envelope bytes and 210 pin bytes over public, plus 8,736 separate key
bytes. Each run counted two unavailable cold opens, a corrupt reply
and two retries. No scope violation, extra request or p95 regression
beyond 5% plus 1 ms occurred against the matching control. Three verified,
flushed copies met the import, edit and repair deadlines (600, 120 and
165 virtual seconds). After loss and restore all 115 supported requests
reopened offline. Retained repeats sent no bytes.

**The run exceeded the memory limit.** On an Apple M5 Max, 128 GiB,
macOS 26.7.4 arm64, APFS and Rust 1.100.0, all 1,803 leaf encode/decode
pairs and 72 grant cases met their time budgets. For five ML-KEM readers,
Brotli reduced median journal open CPU time from 11.012 to 2.640 ms,
but median temporary archive write time rose from 5.314 to 111.027 ms.
This was not an account-store benchmark. Peak resident memory reached
**958,529,536 bytes (914.125 MiB) against 768 MiB**. The first excess
appeared during temporary I/O. The peak includes earlier work and cannot
be attributed to one codec. `resource_gate_passed = false`.

## Why prioritize this combination?

- **Adaptive Brotli** was the only compressor to meet both savings
  targets across all checkpoints combined through five readers. Its
  slower archive writes and the small savings on a blog with 1,000
  readers are reasons to keep comparing it with LZ4 and no compression.
- **CTX** was the only candidate in the combined trial that met the
  key commitment requirement even when the writer chose the links.
  This favors the scheme for review, not the unaudited implementation
  for production.
- **HPKE with ML-KEM-768** keeps post-quantum protection with smaller
  envelopes and faster opens than X-Wing in the 1,000-reader trial.
  It forgoes X-Wing's additional classical protection. Keep X-Wing as
  the hybrid alternative for comparison. Neither has demonstrated that
  the complete envelope hides who can read it.

Reconsider these choices if the combination fails the checks below.
Even a compressed plaintext default would commit us to reproducing
exact encoder output across upgrades without a passing resource run or
protected confirmation. Choosing the fastest components separately
would not even reproduce a tested combination. Waiting costs storage
for public text and delays private saves, but avoids making an
unqualified format a permanent dependency.

## What must any candidate preserve?

These are requirements for reconsideration, **not** new durable rules
for v1 or permission to write experimental objects.

### Separate writer choices from decoding

For v1 keep the 4 MiB raw limit, at most 4,096 links and decoded bytes
bounded by 4,194,304 minus the actual envelope and four codec bytes
(at most 4,194,298). A tighter local memory limit stops the read as a
resource error. It does not make a valid object malformed.

Compress eligible content automatically after serialization and before
encryption. Skip dense inputs. Keep directories, manifests, envelopes
and all key-bearing metadata at `none`. Never compress secrets together
with untrusted input. A codec failure is not a skip.

The trial considered only single-source inline files and data leaves,
one at a time, without external dictionaries. It skipped inputs below
128 bytes, JPEG or FLAC signatures and inputs with at least 220 distinct
values in the middle 1,024-byte sample. It kept compression only for
savings of **at least 64 bytes and 5%** including headers, length, nonce
and tag. These are trial writer choices, not tests a reader reruns.

For a plaintext public policy, fix the choices **and** exact output, not just
a library and level. Across machines, clean import, edits and undo,
identical final paths, kinds, bytes and included metadata must give the
same root and every reachable CID and byte under that layout and policy.
This does not require identical commits or randomized ciphertext.

Follow [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md).
Bound input and verify the exact raw bytes against the CID before parsing.
Hosts follow only sorted, distinct bare links. Readers check each object's
declared stages and reference type, never the current writer default.
For encrypted objects authenticate the envelope, links, codec header
and payload before expanding anything. Require one complete stream,
exact output length, no trailing input, the exact schema and agreement
between required children and visible links.

The trial bounded a compressed leaf to 1,048,601 decoded bytes, a 2 MiB
trial frame and a 1 MiB decoder window. Neither those limits nor the
process memory budget qualify a decoder. Before durable selection bound raw
and decoded bytes, window, working memory, concurrent work, staging,
links, slots and nesting. Check lengths and arithmetic before allocation.
Reject excess, unknown formats or schemas, missing or wrong keys,
keyed plaintext, unkeyed ciphertext and malformed input without partial
output, guessing or downgrade. Distinguish unavailable local bytes
from corruption. Failures after a matching CID are not peer faults.

### Keep access independent of storage

Under [ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md),
encrypt private contents, names and commits. Use fresh random keys for
new and changed objects through the root, including undo. Reuse only
unchanged objects and their keys within the authorized scope. No
content-derived keys. Keep symmetric object keys separate from recipient
keys, [account-store keys](./0026-local-store-protection.md), peer
admission and signing. Hosts get opaque bytes, never read keys.

- **Grant and revoke.** Require reviewed, recipient-anonymous,
  post-quantum-capable wrapping bound to the exact target CID. Start
  from a trusted envelope, not an unauthenticated sender claim.
  Rewrapping need not change the target. Give Maya just the album's
  CID and key. Keys inside encrypted parents let her read down that
  subtree offline, not up to a parent, sibling or history. On revocation omit
  her from future grants and rekey changed paths. Old copies and reused
  objects remain readable with old keys. Withdraw network access separately.
- **Recover offline.** Retain the verified graph, envelope and separately
  protected reader credentials. Restore on a clean device under a new
  account key without Sam, his key service or a network. Verify before
  replacing anything. Missing material stops recovery. Warn before losing
  the last authorized key: ciphertext alone cannot recover the files.
- **Make a public copy.** Rebuild only the explicitly reviewed selection
  from a saved edition. Use [separate public history](./0033-public-releases-and-local-history.md),
  never private ancestry, notes, CIDs or keys. Never relabel ciphertext
  or share a private save directly. For encrypted public access use
  fresh symmetric keys independent of the private edition. Put the root
  CID and key in a separate `*.collective-bundle`, never in a URL,
  command argument or log. Anyone with it can read. Enforce `net=tor`
  and onion-only hints before lookup or dialing, with no direct fallback.
  Neither kind of public disclosure can be recalled.

[ADR 0012](./0012-threat-model-and-privacy-goals.md) allows observers
of protected objects to see links, reuse, exact sizes, codec choices,
slot-count bounds and request timing. Unpadded trial slots reveal their
exact count. Review that exposure explicitly. Veto any extra disclosure
of private names, contents, keys, recipients or pin state. Scanning
every slot and finding no literal identifiers does not prove anonymity.

## What would allow qualification to start?

Require **all** of the following for a new human decision:

1. Isolate the source of peak memory use during temporary I/O rather
   than assuming a particular algorithm caused it. Repeat the integrated
   comparison on a frozen build with real measurements on supported
   devices. Meet the memory cap without
   relaxing limits or dropping workloads. Preserve
   [scorecard floors](./0008-scorecard-for-evaluating-changes.md) and
   [safety vetoes](./0034-qualifying-scorecard-dimensions.md). One lost
   pin, accepted corrupt object, unauthorized read or downgrade blocks.
2. Obtain [protected confirmation](../../crates/collective-sim-cli/docs/external/dpc-experiment.md#independent-confirmation-only).
   None ran. Require byte-identical Full replay and ordinary gates,
   then test the 20 locked Holdout seeds and 20 fresh disjoint unseen
   seeds separately on each network. No tuning on either.
3. Obtain independent human security review of the exact implementations
   and combination, including key handling, private compression, visible
   metadata and recipient anonymity. DPC-5 reports `security_review.status`
   as `missing`, an empty durable shortlist and `recommendation = "blocked"`.
   Neither a published primitive nor negative tests substitute for review.
4. Establish a maintained implementation path on Linux and macOS and in
   a second language. Ordinary XChaCha20-Poly1305 cannot decode CTX.
   Go offers both recipient mechanisms, not a verified Collective
   envelope. Resolve draft differences, including the X-Wing revisions
   cited by the Rust libraries, against exact bytes. Veto incompatible
   decoders or an unsupported long-term dependency.

### Qualification, rollout and retirement

Only after a **positive** follow-up ADR may
[#560](https://github.com/timfpark/collective/issues/560) specify
compression and skips, [#561](https://github.com/timfpark/collective/issues/561)
private objects and keyed references, and
[#562](https://github.com/timfpark/collective/issues/562) recipient
envelopes. Qualify them together in
[#546](https://github.com/timfpark/collective/issues/546) under
[ADR 0004](./0004-implementation-language-and-stored-formats.md) and
[ADR 0027](./0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).
Require language-neutral byte specifications and valid, boundary and
rejection vectors, including one past each limit and malformed objects
with matching CIDs.
Rust and an independent second-language implementation must agree on
bytes, CIDs, results and failures. Require human review of final bytes
before freezing fresh identifiers. Reject draft `0x80..=0xFE` in durable
readers. Never promote drafts, reuse identifiers or import preview data.

Ship readers before writers. Reopen old and mixed citations offline
after upgrade, default changes and rollback. To roll back or retire a
writer, stop new writes and keep a compatible reader, specifications,
vectors and recovery support. Never silently switch protection, remove
a needed decoder or convert on read. Explicit migration writes a new
root with new consent and leaves earlier citations intact.

Delivery remains blocked on qualification:
[#547](https://github.com/timfpark/collective/issues/547) private saves,
[#563](https://github.com/timfpark/collective/issues/563) recovery,
[#564](https://github.com/timfpark/collective/issues/564) public projection,
[#565](https://github.com/timfpark/collective/issues/565) limited grants
and [#566](https://github.com/timfpark/collective/issues/566) encrypted
public bundles. Require all five demonstrations and separate human
[release review (#548)](https://github.com/timfpark/collective/issues/548).
The [prototype](./0032-collective-0-1-acceptance.md) is not a substitute.
