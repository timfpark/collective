# Format specifications and test vectors

This directory holds language-neutral specifications and fixtures for
Collective's stored formats and the separate peer protocols for retrieving
objects and release evidence. Keeping these artifacts outside `crates/`
keeps stored editions independent of Rust so other implementations can verify
and produce identical bytes
([ADR 0004](../docs/adrs/0004-implementation-language-and-stored-formats.md),
[ADR 0007](../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

## Layout

- [`formats/`](./formats/README.md) — published byte-level specifications and
  canonical identifier registries
  ([ADR 0009](../docs/adrs/0009-self-describing-cids-and-composable-codecs.md)).
- [`vectors/`](./vectors/README.md) — raw binary fixtures and structured hex
  **test vectors** (example inputs paired with exact expected bytes and content
  identifiers).
- [`verifiers/`](./verifiers/) — independent readers and candidate fixture
  checks that run without using Collective's Rust implementation.

## Check the frozen public formats

From the repository root, run both suites against the same committed examples:

```sh
./tools/check-spec-conformance
cargo test --locked -p collective-object --test public_v1
```

The [first command](../tools/check-spec-conformance) needs only Node.js 24.
It checks the frozen mappings, verifies the original bytes before parsing,
reconstructs the objects from their fields and checks history walks and
the first failure of each negative example. No package install, Rust build
or network access is needed. [The full check](../tools/check) runs both suites.

## Check the candidate public filesystem

The [candidate](./formats/candidate-public-filesystem-v1.md) specifies
[ADR 0046](../docs/adrs/0046-adaptive-public-filesystem.md)'s layout on
the frozen object framing. Its [offline examples](./vectors/candidate-public-filesystem-v1/README.md)
use a test namespace only. They do not change the preview or authorize
durable filesystem writes.

Run the independent Node.js 24 [object](./verifiers/filesystem.test.mjs)
and [edition](./verifiers/filesystem-history.test.mjs) tests and the
[test-only Rust candidate](../crates/collective-fs/docs/external/README.md#offline-public-filesystem-candidate)
against the same inputs:

```sh
node --test spec/verifiers/filesystem*.test.mjs
cargo test --locked --offline -p collective-fs --lib candidate
./tools/check-spec-conformance
./tools/check
```

The [reader](./verifiers/filesystem.mjs) pins the test table before
reading the manifest. It uses the [independent public verifier](./verifiers/public.mjs)
for framing and checks all seven schemas, required links and first
failures. The [builder](./verifiers/filesystem-build.mjs) reproduces exact
bytes and the [proof walker](./verifiers/filesystem-walk.mjs) checks only
the requested paths, pages and ranges. A missing page cannot prove absence.

`./tools/check-spec-conformance` runs these tests separately from the
[original fixture checks](./verifiers/candidate-public-filesystem.test.mjs).
The independent tests use neither their helpers nor Rust. `./tools/check`
also runs Rust. Any disagreement disqualifies the candidate. For
[#352](https://github.com/timfpark/collective/issues/352), rebuild from
logical inputs with the proposed bindings, including cuts that depend
on child CIDs, both commits and the mixed tree. Repeat all checks and
reject the stand-ins before [human review of the exact final bytes](../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).

### Candidate filesystem conformance record

For #717 (F5a), Node.js 24.24.0 and Rust 1.100.0 agreed on 43 valid,
60 boundary, 34 contextual and 79 malformed objects, 6 Gear split
cases, 28 builds and 81 proof traces, including failed visits. The base
`8c89ed3e533a08dcba5bd1187a46616d577f24dc` contains both the unchanged
examples (`560caa0faf44e9369c4149edd446a4230788305f`) and the Rust
candidate (`bad276b17da31cafb17fdc26861719d3ab0d709c`).

For #718 (F5b), the base `149ca2321f0e52603a490c5bb449fde8b923db7e`
includes the F5a verifier and the unchanged public object and history
formats from `73b6c1f2c7d6631f761c11e718389529fd29fca6`. The tested
reader/writer revisions, including the tests, are Git trees
`d3a616bae37c9e91020575f2e3de817d948d996a` (Rust candidate) and
`1086ce916e1abb684a75eddae9dd64704aa06cc0` (Node.js verifiers).

| Input | SHA-256 |
| --- | --- |
| Candidate specification | `0d348250d3bc9266079c634c0cd9d8bacf076427716f6d97b5c0bac5695ac815` |
| Test bindings | `95d1ae58e20116df246c2d49a4fadd128308bdd908d4200473bea734c8a5d424` |
| Manifest | `f5c76a8c5d3f936d0e4efacd37a05be3ac139e328c81a807a4ffdb57af3165cd` |
| F5a vector directory (219 tracked files) | `235acc870a5bc35871bc7b71afecfee2257856b2d7c82044cb7c27ead94a056b` |
| F5b [edition inputs](./vectors/candidate-public-filesystem-v1/editions.json) | `79130c3be107c09340a9e48865769e0cc94a2541fa560991da9e7627a450a107` |
| F5b vector directory (220 tracked files) | `a187a3971793e3def75c9e312b802be0c3d3b6a2a3aa703b20124348a7c5f2dc` |

Run from the repository root at F5b. For the earlier directory digest,
run the last command inside the vector directory at the F5a revision.
It hashes the checksum lines in bytewise path order, including the guide.

```sh
git rev-parse HEAD:crates/collective-fs/src/candidate HEAD:spec/verifiers
shasum -a 256 spec/formats/candidate-public-filesystem-v1.md
cd spec/vectors/candidate-public-filesystem-v1
shasum -a 256 bindings.json manifest.json editions.json
git ls-files | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256
```

### Offline edition compatibility matrix

Node.js 26.15.1 and Rust 1.100.0 agreed on every cell below. Each
implementation reproduced the same exact writer bytes and read the
original fixtures offline. The [two reader configurations](./vectors/candidate-public-filesystem-v1/README.md#offline-editions-and-compatibility)
model an upgrade for this first release. There is no released predecessor.
Neither the preview nor the extra test schema is a migration path.

| Writer and input | Candidate reader | Upgraded test reader |
| --- | --- | --- |
| Candidate: `wide` commit | Original 16,384 bytes | Same bytes and citation |
| Candidate: `split` commit without its parent | Original bytes plus `7f` | Same edited bytes and citation |
| Test writer: mixed directory | Opens `previous/archive/clip.bin`; `UnsupportedSchema` at `note` with CID and full triple | Opens both, including `note` (`1891`) |
| Mixed directory with damaged `note` | `CorruptLocalData` | `CorruptLocalData` |

No read changed the retained bytes. The distinct data roots shared
all 13 objects under `archive/album`. Both implementations rejected
tampering and draft identifiers and refused to infer absence from a
missing page.

Both passed the [exact history gate](./vectors/candidate-public-filesystem-v1/README.md#exact-history-gate):
two histories, 21 edits, all 11 checkpoints. After each edit the root
and **every reachable CID and raw byte**, including interior indexes,
matched both a clean import and the committed graph. This comparison
starts at the data root, excluding commits, unreachable objects, other
policies, randomized private ciphertext and external shard coverings.

## Check public object reads

[Public object read v1](./formats/public-object-read-v1.md) selects one
bounded read by bare CID. The peer version is not part of the citation.
`./tools/check-spec-conformance` also checks the [request and reply vectors](./vectors/public-object-read-v1/README.md).
Run `cargo test --locked -p collective-host --test host_orchestration public_object_read`
to exercise them through the host and in-memory transport.

## Check public release reads

[Public collection read v1](./formats/public-collection-read-v1.md)
exchanges only approved policy and signed head evidence. Commits need
separate exact object grants. `./tools/check-spec-conformance` checks
the [same transcripts](./vectors/public-collection-read-v1/README.md)
as the Rust peer tests:

```sh
cargo test --locked -p collective-host --test host_orchestration \
  public_collection_read
```

## Check public collection v1

Run the independent Node.js 24 verifier and the two Rust test targets
offline against the [same synthetic records](./vectors/public-collection-v1/README.md):

```sh
./tools/check-spec-conformance
cargo test --locked --offline -p collective-object -p collective-parity \
  --test public_collection_v1 --test public_v1
```

The [collection format](./formats/public-collection-v1.md) binds a
public number and commit to a collection without changing frozen
citations. The [Node.js reader](./verifiers/collection.mjs) checks the
records, [Ed25519 signatures](./verifiers/ed25519.mjs) and
[update proofs](./verifiers/collection-proof.mjs) without a Rust build
or package install. The [Rust reader](../crates/collective-object/docs/external/history.md#public-collection-v1)
checks the same bytes under `DurableOnly`. `./tools/check` runs both.

The [assignments](./formats/public-collection-v1.md#durable-assignments)
replace no existing format. The retired test bindings are rejection
cases, not an upgrade path. [Human review](../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers)
of the exact bytes and a final collision check are required before
merge. Any changed mapping or byte requires fresh qualification.

### Collection v1 qualification record

For #529, the base `8ee5c9c2827eb56bb49c1d04eaaa095d09dd7c1a`
includes the #528 candidate (`bb9498ad94d2126082d49ef023f6263af1448a89`)
and #617 independent verifier (`3ee4ff97d9ba36dc56a5687bed409127baa07062`).
Both languages passed on the original 184 examples before allocation.
At that revision, run:

```sh
./tools/check-spec-conformance
cargo test --locked --offline -p collective-object -p collective-parity \
  --test candidate_public_collection_v1
```

The base format registries, binding tables and source constants had no
assignments for `0x21` through `0x26`. Other occurrences were data, not
identifiers. The new policy UUIDv4 had no match among tracked files as
raw bytes, compact hex, dashed text or a Rust hexadecimal literal.

Release revision `b6edbdc4409247515862c3b41d05be86df64fe58` contains the
exact specification, mappings, examples and verifiers under review.
The commands above for v1 and `./tools/check` passed locally with
Node.js 26.15.1 and Rust 1.100.0. Rust and Node.js agreed on 38 valid,
9 boundary, 47 contextual and 97 malformed examples, including seven
retired-binding rejections. They checked 197 signatures, 47 traces
and the expanded 1,024-policy chain. The earlier object and history
suites reopened unchanged.

| Vector directory under `spec/vectors/` | Revision | Files | Whole-suite SHA-256 |
| --- | --- | --- | --- |
| `candidate-public-collection-v1` | Base | 187 | `84b92dae6f1e118eb2a56cc339746b6011982230ceac12018de3f8d3a0dde1f6` |
| `public-collection-v1` | Release | 194 | `5b6187ffedf3ce698589a859788c5d9782fa87efab0a18dc0a4bd0eecd83feee` |
| `public-object-v1` | Both | 127 | `1c231fe41d0a96efb81143ccd491327cdbf03698125120a7395e23b512bbf5bc` |
| `public-history-v1` | Both | 83 | `ccdbfe0bb5cad3fb5948cc6c770a46b3bee203924bbd035088e590f46feee981` |

In a clean checkout of the indicated revision, run this inside each
listed directory. Hash every tracked file, including the guide, binding
table, manifest and all binaries. Hash the resulting lines in bytewise
path order (lowercase hex, two spaces, relative path, LF).

```sh
git ls-files | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256
```

The release [specification](./formats/public-collection-v1.md) itself has
SHA-256 `8a2da198caa56137b7054a2e1faf75a1d2c9bb6f28922403893e4fe22f65581a`.

## Status

[Public object v1](./formats/public-object-v1.md) and
[public history v1](./formats/public-history-v1.md) freeze the core of
[ADR 0027](../docs/adrs/0027-durable-public-object-profile.md). Keep the
[object](./vectors/public-object-v1/README.md) and
[history](./vectors/public-history-v1/README.md) examples with their
decoders. The synthetic application chooses no filesystem layout. This
does not enable durable saves, sharing or conversion of preview caches.

Unstable Stage 1–2 simulation draft formats
[`draft-object-v0`](./formats/draft-object-v0.md),
[`draft-entity-v0`](./formats/draft-entity-v0.md),
[`draft-namespaced-library-v0`](./formats/draft-namespaced-library-v0.md),
[`draft-file-v0`](./formats/draft-file-v0.md),
[`draft-file-cutoffs-v0`](./formats/draft-file-cutoffs-v0.md),
[`draft-file-index-v0`](./formats/draft-file-index-v0.md),
[`draft-directory-v0`](./formats/draft-directory-v0.md),
[`draft-ordered-directory-v0`](./formats/draft-ordered-directory-v0.md),
[`draft-prefix-directory-v0`](./formats/draft-prefix-directory-v0.md),
[`draft-namespaced-commit-v0`](./formats/draft-namespaced-commit-v0.md),
[`draft-namespaced-history-index-v0`](./formats/draft-namespaced-history-index-v0.md),
[`draft-namespaced-access-envelope-v0`](./formats/draft-namespaced-access-envelope-v0.md),
[`draft-namespaced-dag-node-v0`](./formats/draft-namespaced-dag-node-v0.md),
[`draft-collection-v0`](./formats/draft-collection-v0.md),
[`draft-namespaced-policy-record-v0`](./formats/draft-namespaced-policy-record-v0.md),
[`draft-collection-conflict-v0`](./formats/draft-collection-conflict-v0.md),
[`draft-shard-v0`](./formats/draft-shard-v0.md),
and [`draft-recovery-v0`](./formats/draft-recovery-v0.md) along with their
language-neutral test vectors
([`vectors/draft-object-v0/`](./vectors/draft-object-v0/README.md),
[`vectors/draft-entity-v0/`](./vectors/draft-entity-v0/README.md),
[`vectors/draft-namespaced-library-v0/`](./vectors/draft-namespaced-library-v0/README.md),
[`vectors/draft-file-v0/`](./vectors/draft-file-v0/README.md),
[`vectors/draft-file-cutoffs-v0/`](./vectors/draft-file-cutoffs-v0/README.md),
[`vectors/draft-file-index-v0/`](./vectors/draft-file-index-v0/README.md),
[`vectors/draft-directory-v0/`](./vectors/draft-directory-v0/README.md),
[`vectors/draft-ordered-directory-v0/`](./vectors/draft-ordered-directory-v0/README.md),
[`vectors/draft-prefix-directory-v0/`](./vectors/draft-prefix-directory-v0/README.md),
[`vectors/draft-namespaced-commit-v0/`](./vectors/draft-namespaced-commit-v0/README.md),
[`vectors/draft-namespaced-history-index-v0/`](./vectors/draft-namespaced-history-index-v0/README.md),
[`vectors/draft-namespaced-access-envelope-v0/`](./vectors/draft-namespaced-access-envelope-v0/README.md),
[`vectors/draft-namespaced-dag-node-v0/`](./vectors/draft-namespaced-dag-node-v0/README.md),
[`vectors/draft-collection-v0/`](./vectors/draft-collection-v0/README.md),
[`vectors/draft-namespaced-policy-record-v0/`](./vectors/draft-namespaced-policy-record-v0/README.md),
[`vectors/draft-collection-conflict-v0/`](./vectors/draft-collection-conflict-v0/README.md),
[`vectors/draft-shard-v0/`](./vectors/draft-shard-v0/README.md),
[`vectors/draft-recovery-v0/`](./vectors/draft-recovery-v0/README.md)) are
published for in-memory simulation and conformance testing. Only the
[disposable preview](../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
may use a subset outside simulation. No draft identifier is durable.

All draft entities use [namespaced serialization `0x82`](./formats/draft-entity-v0.md).
The [retired one-byte assignments](./formats/draft-object-v0.md#2-identifier-namespaces-and-draft-registry)
are not a compatibility mode. Test them only as rejection cases.

## Shard experiment boundary

[Recovery records](./formats/draft-recovery-v0.md) refer to a bare shard
ID. They do not alter descriptors, manifests, edition objects or the
full-copy default. Erasure coding adds redundancy, not confidentiality.
The [host experiment](../crates/collective-host/docs/external/recovery.md)
uses the existing draft record and fragment bytes unchanged. Its read-only
requests carry a draft wire version (`0x81`) and the canonical record CID,
followed only for a fragment by its zero-based one-octet position. The
response is the exact record or symbol, with no outer frame. These calls
and local edition references are not new stored formats. The
[paired runner](../crates/collective-sim-cli/docs/external/recovery-experiments.md)
charges framing and padding without changing edition or shard identity.

[Local partition experiments](../crates/collective-storage/docs/external/README.md#compare-local-partitions)
do not extend [draft-shard-v0](./formats/draft-shard-v0.md). Version `0x81`
still uses balanced splits, 32 entries per leaf, fanout 8 and a direct leaf
through 32 entries. Other layouts are out-of-band simulator inputs. The
implicit control counts two lists (entry roots, then stop boundaries), each
prefixed by its minimal unsigned LEB128 count and containing sorted, distinct
binary CIDs. It has no manifest, record ID or production peer encoding.

[Paired shard trials](../crates/collective-sim-cli/docs/external/shard-experiments.md)
also measure external [directory blocks](../crates/collective-storage/src/shard_index/mod.rs).
These are simulator metadata, **not** stored-format assignments. They never
enter edition objects, descriptors or manifests. For byte accounting:

- A flat block (`0x80`) carries the edition CID and sorted entry rows.
  A row is a bare CID followed by sorted distinct shard IDs. The implicit
  arm uses the same IDs solely as paired labels, not as hashes of the
  implicit lists or claims of manifest-backed retention.
- A paged block (`0x81`) or optional object-prefix hint (`0x82`) carries the
  edition CID and sorted pairs of one prefix byte and a child block CID.
  Each child (`0x83`) carries the prefix and sorted rows. The prefix is the
  high digest nibble (`0..15`); empty buckets are omitted. The hint indexes
  all owned CIDs, not just entries.
- A Bloom hint (`0x84`) carries the edition CID and sorted pairs of shard ID
  and 32 filter bytes. Each of the first three SHA-256 bytes of a member's
  binary CID selects one bit, least-significant bit first within each byte.

Each list starts with its minimal unsigned LEB128 count. CIDs use canonical
binary form. The fixture hashes entire blocks with draft SHA-256 and checks
received bytes before using them. Neither hint determines membership.
