---
title: Private saves and adaptive compression from day one
description: What Sam must be able to save, recover and share before Collective can offer a general-purpose durable release.
author: Collective contributors
ms.date: 2026-12-31
ms.topic: reference
keywords:
  - adr
  - private editions
  - compression
  - read access
  - recovery
estimated_reading_time: 10
subsystems:
  - CLI
  - Storage
  - Filesystem
  - Versioning
  - Spec
  - Docs
---

## Decision summary

**Save privately by default in new collections.** Sam can save his
whole folder offline. Maya can keep an encrypted backup without reading
it. Sam can let her read one album and make just his blog public.
Each choice needs its own permission. Saving grants none of them.

**Compress automatically before encryption, without losing a byte.**
Skip already dense content and metadata carrying keys. Require separately
reviewed post-quantum protection for delivering keys to readers. Offer
two explicit public choices: plaintext anyone can read, or encrypted
files anyone with a public bundle can read.

**Scope.** [#540 (DPC-1)](https://github.com/timfpark/collective/issues/540)
sets requirements for the **first general-purpose durable release**.
The public-only baseline can proceed in parallel but cannot qualify.
This decision requires human approval to merge. It selects no algorithms,
assigns no identifiers, changes no commands, formats or defaults and
authorizes no deployment.

Status: Accepted; amends
[ADR 0010](./0010-read-access-control-key-distribution-and-revocation.md);
amends [ADR 0023](./0023-working-folders-and-local-editions.md);
amends [ADR 0027](./0027-durable-public-object-profile.md);
amended 2026-12-31 by [ADR 0040](./0040-provisional-algorithm-selection.md)

*ADR 0040 prioritizes adaptive Brotli, CTX and HPKE with ML-KEM-768
for further testing, not durable use. DPC-7 qualification requires a
positive human-approved follow-up decision on new evidence. The public
baseline and release requirements stand.*

## One folder, three protections

In the [personal web example](../../README.md#vision), `web/` contains
posts, music and family videos. Sam should not have to predict which
files he might share years later. Encrypt the contents, names, directory
entries and local commits for Sam from the first save. Leave the ordinary
working files alone.

| Protection | What it does | Why the others still matter |
| --- | --- | --- |
| [Account store](./0026-local-store-protection.md) | Encrypt and authenticate local records and hide lookup names, including staging and recovery, even for public data. | A host-local key protects the store, not an object copied to Maya. |
| [Peer session](./0022-peer-session-authentication.md) | Authenticate the intended peer and encrypt the connection. | The connection ends at Maya's computer. |
| End-to-end object protection | Only readers with the right keys can open the saved objects, even offline. | It neither admits a peer nor hides all the information a storage helper sees. |

Keep **one save and read path**. In the public baseline (milestone M1),
[#354](https://github.com/timfpark/collective/issues/354) reviews the
whole folder for `collective commit` and
[#330](https://github.com/timfpark/collective/issues/330) checks that
the reviewed base is still current. For private saves (M2, #547), add
protected objects and recoverable read access to that same
[transaction](./0025-local-storage-and-crash-consistency.md#one-save-one-durable-outcome).
Report success only after flushing the edition, its pin against eviction,
folder state and history to durable storage together. An interruption
leaves the old or complete new save. On uncertainty or a missing key,
stop writes. Never substitute plaintext, a new key or an empty history.

[ADR 0035](./0035-collection-cli.md)
([#508](https://github.com/timfpark/collective/issues/508)) owns command
names and concise transcripts. Ask about intent, not algorithms.
`create` and `commit` make no peer requests, start no listener, publish
nothing and leave any existing share unchanged. Publishing signs a
release but does not serve it or prove delivery. Confirm sharing
separately for an exact scope, audience and foreground owner's lifetime.
Volunteering space requires its own consent and starts at 0 B.
Leaving a reader does not withdraw a share. Withdrawing a share or
stopping the owner cannot erase someone else's copy.

## What may Maya do?

1. **Connect.** Invite Maya into this collection's
   [private peer pool](./0020-joining-bootstrap-and-network-membership.md).
   Network admission is not a read key. Verify both parties' current
   membership and check the operation, resource and live consent on every
   request or stream, even on reused connections. Deny out-of-scope
   requests, including presence checks, before looking up bytes.
2. **Keep a backup.** Maya agrees to a scope and space limit. A content
   identifier (CID) names exact stored bytes. Her host verifies each
   object's raw bytes against its CID before parsing, follows visible
   links containing only bare CIDs and keeps opaque bytes. Never pass
   read keys or application references to host, storage or peer interfaces.
   Count a complete copy only after verification and durable flush of
   everything required. Serving it back needs its own grant.
3. **Read one album.** Sam selects the saved `vacations/coast/` directory.
   Give Maya's reader a **capability** (a CID and its decryption key)
   for that directory, not `web/`. Inside each encrypted parent, a
   keyed reference grants access down to a child, never up to a parent.
   The grant must expose no siblings, local history or publishing rights.
   It works offline with the retained objects; it does not admit a peer.

Deliver private root and album capabilities in **access envelopes**:
encrypted slots bound to the exact target CID that disclose neither
recipient names nor public keys. Replacing the envelope need not change
the target. Require independently reviewed **post-quantum-capable
recipient key distribution**, alone or combined with a classical scheme.
An envelope copied today may be kept until powerful quantum computers
exist. Upgrading later cannot protect those copies. Neither symmetric
file encryption nor a classical-only fallback meets this requirement.

**Forward revocation protects future changes.** Remove Maya from subsequent
envelopes. Use fresh random keys for every new or changed encrypted object,
including the path back to the root. Reuse unchanged encrypted objects
and their keys within the authorized scope. Maya may still read old
copies and unchanged objects she already has keys for. Re-encrypting
those objects costs another copy and cannot recall earlier bytes.
Revoke network admission separately. Warn Sam before removing the last
recovery option: if all authorized keys are lost, no helper can recover
the files from ciphertext alone.

## Making just the blog public

Choose the saved edition, `blog/`, destination and audience explicitly.
Prepare offline, not from the live folder. Show the entire first release,
then every change since the last **signed public release**, including
additions from intervening saves. Review the exact files, names, bytes,
public metadata and encoding. A changed input invalidates consent.
Preparation neither signs nor serves.

Under [ADR 0033](./0033-public-releases-and-local-history.md)
([#510](https://github.com/timfpark/collective/issues/510)), reuse an
already public data root and its exact bytes only for identical approved
scope, layout and encoding. For private input, a changed selection or
different layout or encoding, build a **public projection** (#564):
read with authority and write a new tree from only the approved files.
Review that result. Never strip keys, relabel ciphertext or export a
containing directory. A second tree costs time and space but preserves
the originals and makes the disclosure independently checkable.

For the same final public paths, kinds, bytes and included metadata
under one deterministic plaintext layout and encoding, require the same
root **and every reachable CID and byte** as a clean import of just
those files. This is #330's history-independence test, not an equality
test for commits or randomized ciphertext.

Sign a separate public commit chain. Its only parent is the preceding
public release, if any. Leave the local history and folder tip unchanged.
Use a separately chosen public title, never a local note. Exclude all
private ancestry, private CIDs and keys, local numbering and unselected
data from payloads, links, indexes, proofs, replies and receipts.

Both public choices use the open **Public Commons**, not private
membership. Warn that either disclosure can be copied permanently.

- **Plaintext public.** Anyone holding the bytes, including a host, can
  read them. Use key-free references and links. The single confirmed
  snapshot route ([#361](https://github.com/timfpark/collective/issues/361),
  `serve --edition` or `share --edition`) offers only a public directory
  and its files, not commits. Refuse a private edition even if unlocked.
  Never decrypt or convert it as a side effect of sharing.
- **Capability-encrypted public.** For a private source, encrypt the
  reviewed selection under fresh, independent public-edition keys.
  Distribute its root capability separately in a `*.collective-bundle`.
  **Anyone with the bundle can read**, including a helper who obtains
  it independently. Keeping ciphertext does not supply it. Import by
  file, standard input or a dedicated file descriptor. No raw keys in
  URLs, command arguments, output, logs, discovery, gossip or storage
  and peer interfaces.

Apply [ADR 0012](./0012-threat-model-and-privacy-goals.md) **before
lookup, dialing or reuse**. Enforce the bundle's mandatory `net=tor`
lock, accept only `.onion` peer hints and support optional bridge and
pluggable transport hints for reaching Tor. Reject direct hints or a
missing lock without dialing. Display Tor-only mode. Private pools and
these public bundles have no direct route or fallback, even if Tor fails.
Isolate [identities and endpoints](./0021-scoped-peer-identities.md)
by pool and Tor circuits by collection, destination and time window.
Never search publicly for a private CID. Public holdings can still be
probed by CID.

## When compression helps

Compressing the whole folder might save space but would make one post
depend on the rest of the archive. Always compressing would spend time
and sometimes add bytes to videos. Instead, for **both private and
capability-encrypted public** writes:

1. Serialize each bounded object. Automatically apply lossless compression
   to eligible content only when the complete encoded object saves space
   after framing. Skip dense inputs such as already compressed video.
   Use `compression = none` for key-bearing metadata, including directories
   with child keys. Never compress secrets together with untrusted input:
   the resulting length can reveal information. A failed codec is not
   permission to change the protection or silently skip data.
2. Use key-committing authenticated symmetric encryption: the ciphertext
   must open under only one key and authenticate the visible envelope,
   links and codec header. The header names the actual transformations,
   not the writer's heuristics. Hash the final stored bytes for the CID.
3. On read follow
   [ADR 0009](./0009-self-describing-cids-and-composable-codecs.md).
   After CID and envelope checks, require a supported encoding and exact
   agreement between reference and encryption. Authenticate **before**
   bounded decompression. Decode and compare required children to visible
   links. Reject mismatches, wrong keys, malformed or unsupported inputs
   without yielding file bytes or trying a weaker mode.

### Costs and vetoes

Compare the same files, layouts, edits, recipients, machines and cache
states with compression off under **the same protection**. Report the
additional cost of encryption and recipient slots separately against
the public baseline. Record controls first. Before comparing candidates,
publish minimum useful savings, time and space budgets and finite work
limits per workload and supported device. Missing limits or evidence
cannot pass.

| Exercise | Required result |
| --- | --- |
| Text, small files, dense media and a mixed folder | Reduce total stored and transferred bytes on compressible workloads by the declared margin. No expansion over the uncompressed control for dense files. Count headers, keys, tags, envelopes and retained versions, not just payload ratios. |
| Cold open, range read, one-byte edit and early insertion | Measure time to verified bytes, save time, processor time, requests, objects changed and bytes read, written and sent. Keep 95th-percentile latency and edit costs within budget. No unrelated objects fetched for a range or unchanged sibling trees rewritten for an edit. |
| Maximum and one over each limit | Bound input, decoded output, memory, work, link and slot counts, nesting and peak staging space. Reject excess before over-allocation. No partial success, exceeded storage budget or eviction of pinned data. |
| Damaged data, wrong keys, altered envelopes, keyed references to plaintext and excessive expansion | Zero accepted corruption, unauthorized decryptions or downgrades. Test malformed objects with matching CIDs so the checks after hashing actually run. |
| Observe a blind helper and an outsider | Account for visible links, reuse, exact sizes, compression choices, slot-count bounds and request timing. Reject any additional disclosure of private contents, names, keys, recipients or pin state. Check detection with deliberate synthetic leaks. |

Keep [scorecard floors](./0008-scorecard-for-evaluating-changes.md)
and [evidence rules](./0034-qualifying-scorecard-dimensions.md).
Pair simulated runs by seed, report network profiles separately and
check costs on real machines. A byte saving never offsets a safety
failure, a missed limit or a broken offline read.

## Qualification and migration

A **profile** is a permitted combination of formats. Compare alternatives
before choosing one. These are future checks, not results.

| Stage | Required evidence |
| --- | --- |
| DPC-2 [#542](https://github.com/timfpark/collective/issues/542) | Compare adaptive compression and skips, including deterministic compressed plaintext against uncompressed public v1. |
| DPC-3 [#543](https://github.com/timfpark/collective/issues/543) | Independently compare authenticated symmetric object protection. |
| DPC-4 [#541](https://github.com/timfpark/collective/issues/541) | Independently compare post-quantum and hybrid recipient envelopes, including anonymity and cost as the reader set grows. |
| DPC-5 [#544](https://github.com/timfpark/collective/issues/544) | Combine the three parallel experiments in complete workflows, including both plaintext alternatives. Require independent security review of the combination. |
| DPC-6 [#545](https://github.com/timfpark/collective/issues/545) | Decide profiles by a separate ADR, including whether plaintext projections should default to uncompressed v1 or a new compressed profile after qualification. Stop without a positive decision. |
| DPC-7a [#560](https://github.com/timfpark/collective/issues/560) | Specify compression and skips. For compressed plaintext public trees require history-independent choices and exact output bytes, not library defaults. |
| DPC-7b [#561](https://github.com/timfpark/collective/issues/561) | Specify authenticated private objects and keyed references. |
| DPC-7c [#562](https://github.com/timfpark/collective/issues/562) | Specify recipient envelopes and their limits. |
| DPC-7d [#546](https://github.com/timfpark/collective/issues/546) | Qualify them together. Require published byte specifications, valid, boundary and rejection vectors, Rust and independent second-language agreement and human review of exact final bytes before freeze. |

Only then proceed to delivery. Ship readers before writers under
[ADR 0004](./0004-implementation-language-and-stored-formats.md).
Keep [public object v1](../../spec/formats/public-object-v1.md)
uncompressed and unencrypted forever. Preserve it and
[public history v1](../../spec/formats/public-history-v1.md), including
decoders, vectors and byte-identical citations. A new encoding needs
separate qualification and an explicitly reviewed new tree, never
conversion on read. Making a new private copy cannot retract a public one.

The [preview](./0019-cli-sessions-and-hosting-consent.md) stays disposable,
public, in memory and on explicit same-machine loopback only. Reject
private and Tor-only inputs there before dialing. Never promote drafts,
translate preview links or import the cache. Start from reviewed original
files. No existing link or serving permission gains a wider scope.

## The human release check

**DPC-9 [#548](https://github.com/timfpark/collective/issues/548) is
mandatory.** On the proposed release, have people demonstrate all five
delivery outcomes with synthetic files and record the build, inputs,
expected and observed bytes, traffic, costs, failures and reviewer verdict
without secrets.

| Delivery | What Sam and Maya must demonstrate |
| --- | --- |
| DPC-8a [#547](https://github.com/timfpark/collective/issues/547) | Save and correct the folder privately offline. Restart and verify both editions byte for byte, including compressed text and skipped media. Zero peer requests, listeners or donations from saving or reading. |
| DPC-8b [#563](https://github.com/timfpark/collective/issues/563) | Turn off the original machine. Restore a verified archive offline on a clean device with separately kept recovery material. Recover content access independently of the fresh account-store key. Reopen both editions without the old key service. The archive alone, wrong credentials or an incomplete restore must not unlock or replace anything. |
| DPC-8c [#564](https://github.com/timfpark/collective/issues/564) | Project only the blog. Verify public bytes and ancestry independently. Refuse a direct share of the private save. No private markers or references, even in responses to requests for known CIDs. |
| DPC-8d [#565](https://github.com/timfpark/collective/issues/565) | Maya verifies the backup but cannot read any file. After a grant, only the album opens offline. Sam revokes the grant and edits the album. Even with all new ciphertext and her old keys Maya cannot read the edit. Sam still can. |
| DPC-8e [#566](https://github.com/timfpark/collective/issues/566) | A fresh reader can open the encrypted public selection with the bundle, not with stored bytes alone. Verify Tor-only operation, including refusal on failure, zero direct dials and no key leaks. |

Require the M1 through M7 prototype evidence from
[ADR 0032](./0032-collective-0-1-acceptance.md)
([#553](https://github.com/timfpark/collective/issues/553)), including
following updates and reopening old citations after an upgrade. The
controlled M5 public handoff is necessary, not release authorization.
Require separate approvals for live trials and human sign-off on
security, recovery, interoperability and transport evidence. A benchmark
or a public-only save cannot pass this gate. Missing evidence blocks
release.
