# Public collection v1

**Frozen durable format.** Sam can release
two versions of his blog from four private saves. A reader who knows the
collection identifier can check the public changes without learning about
the other saves. A citation to the first directory still names exactly
the first files.

This profile implements the record rules of [ADR 0013](../../docs/adrs/0013-commit-history-edition-chaining-and-mutable-heads.md),
[ADR 0033](../../docs/adrs/0033-public-releases-and-local-history.md) and
[ADR 0037](../../docs/adrs/0037-fixed-and-following-readers.md). It defines
no directory layout, link URI, peer exchange, storage transaction or
permission to serve. A signature proves authority over a record, not
delivery, availability, review by a human or authorship of the files.
Human review of the [exact examples](../vectors/public-collection-v1/README.md)
and [qualification evidence](../README.md#check-public-collection-v1)
is the [freeze gate](../../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).

## Compatibility and selection

Select the durable profile **before** reading input. Never
sniff a version, try another decoder on failure or upgrade bytes on read.

| Input | This profile | Other readers |
| --- | --- | --- |
| [Public object v1](./public-object-v1.md) | Frozen framing, SHA-256 and verification order, unchanged | A blind host can relay the exact object without interpreting its policy |
| [Public history v1](./public-history-v1.md) | Frozen `Commit` target and optional `HistoryIndex` | Old directory and commit citations still work; neither selects a collection |
| Public policy, identifier, endorsement or head | Only the [v1 assignments](#durable-assignments) | Not a draft authority record; an unknown policy schema is not a commit |
| Retired candidate | Reject its identifiers and policy schema | No aliases or migration by reinterpretation |
| Simulation or preview, including the old head without a public number | Reject, even for identical content | Separate, disposable drafts only |
| Unrecognized version, algorithm, schema or required proof | Stop at the gap; preserve prior evidence | No fallback, default key, unsigned mode or inferred ancestry |

## Durable assignments

Each assignment is one octet, valid only in the named registry. The
[binding table](../vectors/public-collection-v1/bindings.json) mirrors
these values. It is not input from a peer.

| Registry | Symbol | Byte |
| --- | --- | --- |
| Collection ID version | `COLLECTION` | `0x21` |
| Detached record kind | `ENDORSEMENT` | `0x22` |
| Detached record kind | `HEAD` | `0x23` |
| Endorsement version | `ENDORSEMENT_V1` | `0x24` |
| Head version | `HEAD_V1` | `0x25` |
| Signature algorithm | `ED25519` | `0x26` |

`POLICY_NS` is the RFC 4122 UUIDv4 `201f811e-3ef0-4b3c-a152-7ac473540c0c`.
Encode the 16 octets `201f811e3ef04b3ca1527ac473540c0c` in network
order, not as text. Only `policy-record` version 1 in this namespace
has the policy layout below. Neither the retired test namespace
`94ccb7da-4816-49e1-b20e-f592f2a69343` nor the draft core namespace
selects this decoder. Reject the retired test octets `e1` through `e6`
as drafts, even in their former slots.

## Common framing

`||` concatenates octets. Hex pairs are single octets. `ASCII(s)` adds
neither a length nor a terminator. All bounds are inclusive. No omitted
flags, padding, extensions, alternate encodings or trailing input.

- `u` is minimal unsigned LEB128, 0 through `2^64 - 1`. Emit the least
  significant seven bits first, bit 7 set except on the final group.
  Use 1 to 10 octets. No final `00` in a multibyte value; a tenth octet
  can only be `01`. `positive` is `u` excluding zero. `be64` is exactly
  eight unsigned octets, most significant first. Never wrap a counter.
- `bytes(x) = u(octet_length(x)) || x`. `optional(x) = 00` for absence,
  `01 || x` for presence. Check integers, bounds and remaining input
  before slicing, iterating or allocating. Truncation, invalid flags,
  overflow and non-minimal integers are `MalformedEncoding`.
- Check registry octets left to right. After the exact allowed symbols,
  `00` and `ff` are `MalformedEncoding` (`00` is allowed for the two
  identity transforms). `80` through `fe` are `DraftNotAllowed`, even
  in embedded identifiers. Other unfamiliar values (`01` through `7f`)
  are `UnsupportedFormat` unless explicitly framed for later use below.
  This rule does not apply to tags, lengths, schema versions or UUIDs.
- Use [public v1](./public-object-v1.md#content-identifier) `cid` framing:
  one octet each for version, hash and digest length, then 1 to 255
  digest octets. `CID`, `SHA256`, `ENVELOPE`, `CODEC` and `NAMESPACED`
  are the five existing `01` assignments. `SHA256` requires `20` for
  length and all 32 digest octets in standard order. `H` is SHA-256
  (FIPS 180-4), applied once to its entire argument. A verifiable `cid`
  here is `CID || SHA256 || 20 || H(raw)`; its text is lowercase hex
  of all 35 octets. A framed unfamiliar CID is not verifiable.
- Stored objects use `ENVELOPE || u(link_count) || cid[link_count] ||
  CODEC || NAMESPACED || 00 || 00 || entity`. Limit each to 4,194,304
  raw octets and 4,096 visible links, strictly increasing by unsigned
  lexicographic order of the full binary CIDs. The entity fits the
  remaining raw space. No compression, encryption or supplied key.
  `public_ref = 00 || cid`; reject `01` as `KeyInPlaintext` immediately,
  other tags as malformed. Mentions and detached records use bare CIDs.

## Identity and policy

The first `PolicyRecord` is the **genesis**. Each policy defines an
**epoch**: who may change the policy (governance), who may sign current
publications (publishers) and the minimum head sequence in that epoch.
Store it as a signature-free public object. Its CID is independent of
which authorized signers endorsed it.

```text
collection_id = COLLECTION || SHA256 || 20
             || H(ASCII("collective-collection-id-v1") || 00 || raw_genesis)
policy_schema = POLICY_NS || bytes(ASCII("policy-record")) || u(1)
entity        = policy_schema || u(policy_seq) || linkage || next_policy_format
             || governance || publishers || positive(min_head_seq)
linkage       = genesis_salt[32] || CID || SHA256         (policy_seq = 0)
              | collection_id || public_ref(previous_policy) (otherwise)
next_policy_format = cid_version || hash_algorithm || envelope_version
                  || payload_codec_version || serialization || schema
schema        = namespace_uuid[16] || bytes(type) || positive(schema_version)
governance    = quorum
publishers    = quorum
quorum        = u(threshold) || u(count) || public_key[count]
```

`CollectionId` text is exactly `col-` followed by lowercase ASCII hex
of the complete binary identifier (74 characters here). No whitespace,
escaping or case folding. For framing, the version replaces the CID
version; use the same digest length rules. It is **not** the genesis
CID. Hash the original object from envelope through final field, never
its CID, decoded fields or endorsements. Use a fresh random 32-octet
salt per new collection. The genesis CID format must match this profile
and the collection hash. Genesis has no predecessor, collection field,
links or endorsement. Each later policy links **only** its immediately
preceding bare policy CID. The predecessor inside the entity is tagged.
No directory, display label, peer, account, local save or head enters
the identity calculation.

Every policy authenticates the format of the **next** policy. The five
identifiers are one octet each. Always parse the entire 24 to 96 octet
pin with the current grammar, even for an unfamiliar future serialization.
Both schemas follow public v1: UUIDv4 in network order, high nibble `4`
at zero-based octet 6, high two bits `10` at octet 8; ASCII type matching
`[a-z][a-z0-9-]{0,63}` in full; positive integer version, not a registry
octet. Accept a syntactically valid unfamiliar non-draft schedule for
the current epoch. Only `CID || SHA256 || ENVELOPE || CODEC || NAMESPACED
|| policy_schema` is supported for activation. Never use the scheduled
hash for the current epoch.

Each quorum has 1 to 64 distinct keys and `1 <= threshold <= count`.
An excessive count is `BoundsExceeded`; a zero count or impossible
threshold is `InvalidThreshold`. Single-author writers use **one of
two** governance keys (daily and offline recovery) and **one of one**
separate publisher key. Readers check general thresholds. Reject reuse
between governance and publishing, including across epochs (`RoleReuse`).
Never use these keys for peer authentication, content access, local
storage or commit authorship. A reader can check the public role lists,
not external key custody.

## Signatures and detached bytes

```text
public_key  = sig_alg || bytes(key_octets)
signature   = bytes(sig_octets)
signatures  = u(count) || (public_key || signature)[count]
magic       = 00 || ASCII("COLCOLL")
authority   = collection_id || u(policy_seq) || policy_cid
endorsement = magic || ENDORSEMENT || ENDORSEMENT_V1 || authority || signatures
head        = magic || HEAD || body || signatures
body        = HEAD_V1 || authority || positive(seq) || positive(publication_number)
           || target_cid || optional(prev_head_hash) || optional(history_index)
           || optional(be64(issued_at)) || optional(be64(valid_until))
```

Each detached record has an externally supplied extent of at most
65,536 octets **including** magic and signatures. Neither is a stored
object. Check that bound first, then magic, expected kind (the other
known kind is `UnexpectedRecordKind`), version and fields in order.
An endorsement requires positive `policy_seq`. The authority names
the policy **being installed** or **authorizing the head**, respectively.
`policy_cid`, `target_cid` and `history_index` are bare binary CIDs.
The last two must use the supported public format. A previous hash
uses the hash identifier and length framing below, not a CID.

Each signature list has 1 to 64 entries (zero is malformed, excess is
`BoundsExceeded`). In **each** key or signature list compare the full
tagged `public_key` encodings, strictly ascending unsigned lexicographic,
shorter first for equal prefixes. Reject repeats and reversals as
`UnsortedOrDuplicateKeys` immediately after the offending supported key,
before reading its signature. Never sort on read or count a signer twice.

The single-octet `sig_alg` tags **only the key**. For `ED25519`, require
exactly 32 key octets and 64 signature octets (`MalformedEncoding` on
any other length). For an unfamiliar non-draft algorithm, frame its key
and, for a signature entry, its signature before reporting
`UnsupportedFormat`. Allow 1 to 4,096 and 1 to 8,192 octets respectively
for that framing; zero is malformed, excess is `BoundsExceeded`. Never
skip such a key, even if enough other signatures verify.

### Exact inputs

```text
governance_input = ASCII("collective.policy.v1") || 00
                || collection_id || be64(policy_seq) || policy_cid
publisher_input  = ASCII("collective.head.v1") || 00 || body
head_hash        = SHA256 || 20
                || H(ASCII("collective-head-hash-v1") || 00 || body)
```

Sign the complete input, not its digest. The endorsement uses `be64`
here, not the wire `u`. Use the **previous** policy's governance quorum
for endorsements, the **current** publisher quorum for heads. The exact
head body starts with its version and ends after the deadline flag or
value. Both the signature and hash cover the public number, collection,
exact public commit and every option. Neither includes magic, kind,
signature count, signatures or external framing. A previous hash is
the same construction over the predecessor body using the active
policy's hash (only SHA-256 here).

Use [RFC 8032 PureEd25519](https://www.rfc-editor.org/rfc/rfc8032#section-5.1)
without context or prehash. Decode `A` from the key, `R || S` from the
signature (32 octets each). Require valid curve points with canonical
compressed Edwards encodings for **both** `A` and `R`: little-endian
`y < 2^255 - 19`, high bit the parity of `x`, zero when `x = 0`.
Reject all eight small-order points (`[8]P` is the identity) for either.
Check every policy key, even if unused. Require little-endian
`0 <= S < L`, `L = 2^252 + 27742317777372353535851937790883648493`.
With `B` the RFC base point and `k` the little-endian integer
`SHA-512(R || A || input)` reduced modulo `L`, require **exactly**
`[S]B = R + [k]A`, not just equality after multiplying by eight.
No alternate encodings, scalar reduction of `S`, context or algorithm
fallback. A bad policy point is `InvalidPublicKey`; an invalid signature
including a bad `R` or `S` is `InvalidSignature`.

## Validation and outcomes

Stop at the first failure. Separate authenticated state from a reader's
selection. Check cryptographic validity without reading a clock. Missing
evidence never means an empty history. Use finite local work and byte
budgets; an interrupted walk is incomplete, not proof of absence.

### Authority first

1. **Genesis.** Limit the policy chain to 1,024 records including
   genesis, even across pages. Check the expected collection identifier,
   raw object bound and domain-separated hash over the received bytes
   (`GenesisBindingMismatch`) **before parsing**. Compute its public
   CID from those bytes. Apply the [public read order](./public-object-v1.md#read-order-and-first-failure):
   CID check, envelope, codec, access, output bound, then entity. Match
   the complete policy schema before fields (`UnsupportedSchema` on an
   unfamiliar triple). Check fields in order, schedule syntax, quorums,
   minimum, exact end, required links and key validity. Require epoch zero.
2. **Successor.** Check support for the predecessor's five scheduled
   identifiers, then its complete schema **before inspecting any next
   record or certificate**, including rivals. An unsupported identifier
   or schema is a policy gap. Require a complete detached endorsement,
   the same collection, exactly `previous.policy_seq + 1` and the pinned
   CID version and hash. Verify the exact raw policy against that CID
   **before parsing**. Apply the same public read order. A violation
   of the supported outer pin is `NonCanonicalFormat`; an unsupported
   serialization is `UnsupportedFormat`. A well-formed different actual
   schema is `NonCanonicalSchema` before fields, even if unknown. Report
   the full unknown triple or both mismatched triples. Check the fields,
   links and keys as at genesis. Require matching epoch, collection and
   previous policy CID, in that order. Verify the previous governance
   quorum.
3. **Anchor.** Retain the verified chain and certificates back to genesis.
   Match the accepted `(policy_seq, policy_cid)`, not just a number. A
   missing step is a gap; a claimed direct step skipping an epoch is
   `PolicySequenceMismatch`. At the first authorized divergence from a
   shared predecessor apply the conflict rules below, never the rival's
   descendants. Merge matching evidence even on an older chain. A shorter
   matching chain cannot advance (`PolicyRollback`); identical is replay.
   Accept a continuous extension unless frozen. Advancing policy immediately
   excludes old epochs from live updates.
4. **Head.** Check the complete detached record, including time consistency.
   Require the collection, active epoch (earlier is `HeadRollback`, later
   is a missing policy), exact canonical policy CID, active hash for a
   previous hash, and `seq >= min_head_seq`. Verify the publisher quorum.
   For either role check **each** signer in wire order for membership
   (`UnauthorizedSigner`) then signature validity. Only then check the
   threshold (`InsufficientQuorum`). Never combine sub-quorum messages
   to manufacture authority. Do not compare unverified candidates.

### Position and conflicts

Compare unsigned `(policy_seq, seq)` lexicographically, never by time,
target, publication number or signature bytes. Require any supplied
minimum position. A **lower** live position is `HeadRollback`. At
**equal** position, an identical body is `Replay`; merge signatures and
retry missing target evidence without counting a new publication. For
**higher**, unless frozen, raise `latest_verified_head` immediately
(`Advance`), **even if** ancestry, freshness or the target later fails.
Never lower this floor. A later epoch can supersede `seq = 2^64 - 1`.
Historical proofs use their own verified epoch on the accepted chain.
Check late evidence too, but never install an old proof as a live head.

Group fully authorized policy candidates by collection, predecessor
and next epoch, and heads by collection, policy CID and position.
Within a group key policies by their exact canonical CID and heads by
their complete body (not just the target). Retain bodies and union
verified signatures by key for each, keeping the lexicographically
least valid signature per key. After **every** union compare every
distinct pair's accumulated signer sets. This includes duplicate
deliveries and late signatures after a conflict. For deterministic
evidence order candidates by binary CID or body, then signers by key.

| Distinct verified candidates | All pairs disjoint | Any overlap |
| --- | --- | --- |
| Policies | `GovernanceForkConflict` | `PolicyEquivocationProof` |
| Heads | `ConcurrentHeadConflict` | `EquivocationProof` |

Disjoint candidates number at most `floor(count / threshold)`. Keep
all of them and allow room for the first overlapping proof even at
that limit. Overlap takes precedence regardless of arrival order.
Preserve both quorums including the common signer and quarantine
overlapping keys. Bound retained evidence and stop rather than discard
unresolved conflicts. Either governance outcome freezes **all** automatic
policy and head changes until trusted out-of-band recovery. Publisher
equivocation freezes automatic advancement in that epoch; recovery needs
a later authorized policy over the last clean head. Replaying earlier
equivocation evidence preserves an already verified later-epoch recovery
built on the last clean head, while any proof depending on a conflicted
head is invalidated. Disjoint publishers
still require a warning and a complete audit of **all** tips and metadata
before selection, even on supersession. This linear profile supplies no
automatic merge or tie-break. Preserve the last readable choice. No
standalone conflict-proof byte format is specified.

### Public continuity and reading

From the last clean verified public predecessor, or the start, verify
every missing signed step and public commit, **not** intervening file
trees. Require the first sequence in an epoch to equal `min_head_seq`
(normally 1); otherwise require exactly the prior sequence plus one.
Require the preceding body hash even across rotation; it is absent
only at the start. Check sequence, previous hash and number, then the
target. A missing intervening step or target is a gap. A supplied but
inconsistent predecessor, number or parent is not a new starting point.

| Step | `publication_number` | Target |
| --- | --- | --- |
| First | 1 | Verified public `Commit` with no parents |
| Refresh of the same commit, including rotation | Unchanged | Identical CID |
| Direct public successor | Prior number plus 1, even across rotation | New public `Commit` with exactly one `Bare(previous_target_cid)` |

Verify the complete target CID before parsing. Require
[public history v1](./public-history-v1.md#commit): only `Public(root)`,
links exactly `[root]`, bare parents, absent time and author, 0 to
4,096 UTF-8 octets of separately approved public title. Check that
the root CID uses the supported public format before comparing parents
(`UnsupportedFormat` at `target`, `PostCid`); do not fetch its bytes
as part of this proof. A title-only
change produces a new commit with the same root. If neither files nor
public metadata changed, do not write a new release. Never sign a
directory, page, envelope, local tip, merge or merely transitive
descendant in place of the approved commit. A writer checks the exact
pending public target and reviewed public tree against this predecessor.
No private notes, paths, CIDs, save numbers, counts or associations.
Neither a signature nor a CID can establish the human's approval by
itself. The number never enters a commit. Blank title means zero bytes,
not an embedded label.

An optional `history_index` mentions a separately approved public
[archive page](./public-history-v1.md#historyindex) for this collection.
Check each page and release independently if opened; only verified public
releases belong there. It is neither authority nor ancestry nor a
required fetch. A parent mention grants no access to its bytes.

Times are UTC seconds since 1970-01-01 00:00:00, ignoring leap seconds.
`issued_at` is advisory. A deadline requires `issued_at` and must not
precede it (`MalformedEncoding`). Compare a supplied unsigned `now`:
no deadline means freshness unknown; `now <= valid_until` is fresh;
later is stale. Show **STALE HEAD WARNING** and keep the prior selection
on stale, without invalidating signatures or citations. Never advance
`active_readable_head` before the complete proof, target and application
directory verify. A gap, failure or unresolved conflict leaves the
prior selection intact. Fixed citations and in-progress reads never move.

### First failure and attribution

Use the following distinctions in addition to the framing and signature
errors above. A missing input does not excuse an earlier failed check.

| Condition | Result |
| --- | --- |
| No verified predecessor policy, required policy bytes or certificate | `MissingPolicy` |
| Wrong collection, policy sequence or predecessor CID | `CollectionIdMismatch`, `PolicySequenceMismatch` or `PrevPolicyCidMismatch` respectively |
| Unsupported genesis CID version | `UnsupportedFormat` |
| Wrong genesis hash, pinned policy CID format or previous hash algorithm | `NonCanonicalFormat` for a well-framed non-draft mismatch |
| Different head policy CID in the correct format | `PolicyCidMismatch` |
| Sequence below the epoch minimum | `HeadSeqBelowPolicyMin` before publisher checks |
| Position below a supplied minimum | `HeadRollback` after publisher checks |
| Automatic advancement blocked by governance, publisher equivocation or unresolved disjoint heads | `GovernanceFrozen`, `EpochFrozen` or `AuditRequired` respectively |
| Nonconsecutive head sequence or predecessor hash present without its proof | `MissingHead` |
| Absent or mismatched hash with a known direct predecessor | `PredecessorMismatch` |
| Wrong first, refresh or successor number, including attempted overflow | `PublicationMismatch` |
| Missing commit, or wrong public parent list after verification | `MissingTarget` or `ParentMismatch` respectively |

An unrecognized schedule does not block heads in the scheduling epoch.
Check a claimed policy CID's format before comparing its digest or
requiring the raw policy. A framing error, reserved octet or draft ID
is not a pin mismatch. On a valid replay retry any missing proof from
the last contiguous public predecessor. Do not compare a replay to
itself as a successor. Across a rotation, a present predecessor hash
that does not match the last proven head is `MissingHead` while an
intervening clean head could still exist, and `PredecessorMismatch` when
the direct predecessor is known (same epoch, `seq = 2^64 - 1`, or a
conflicted next position).

Only oversized raw objects, mismatched CIDs and a mismatched genesis
digest from a peer are `Peer` faults. For collection records, `UnsupportedFormat`,
`UnsupportedSchema`, `DraftNotAllowed` and missing policy steps mean
`PolicyGap`, not corruption or a fork. Malformed policy or detached
records, pin violations, authority failures, rollback and inconsistent
public steps are `Protocol` failures. Never blame a relay for fields
inside CID-verified bytes. Preserve public history `PostCid` failures
when opening the target. Missing head or commit evidence is a `Gap`,
not a bad signature. A tighter local budget gives `ResourceLimit`
(`Local`), never a proof of misbehavior. Staleness and verified
conflicts are outcomes, not decoding failures.
