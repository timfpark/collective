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

## Check the loopback binding candidate

**Unqualified, human merge required.** The [v1 proposal](./formats/candidate-loopback-v1.md)
lets an anonymous reader check a server and its current signed contact
before sending an object request. It reserves nothing. It does not change
[public object reads](#check-public-object-reads) or enable a listener.
The [seven review requirements](./vectors/candidate-loopback-v1/README.md#seven-review-requirements)
separate byte checks from the locked-stack work in #745. Only #650 can
record independent security review and human acceptance. #556 remains
blocked. Stop on disagreement or missing support; recheck changed inputs.

From the repository root, run the [independent Node.js reader](./verifiers/loopback.mjs)
and [Rust test target](../crates/collective-parity/tests/candidate_loopback_v1/main.rs)
on the same [synthetic examples](./vectors/candidate-loopback-v1/README.md):

```sh
node --test spec/verifiers/loopback.test.mjs
cargo test --locked --offline -p collective-parity --test candidate_loopback_v1
./tools/check-spec-conformance
./tools/check
```

### Loopback candidate evidence for #744

Base `7d310de9fa710cd9ac44a8bd7e05b23fa10a6cc8` includes the accepted
[ADR 0047](../docs/adrs/0047-loopback-key-separation.md) from #732.
Rust and Cargo 1.100.0 used aws-lc-rs 1.20.0 and curve25519-dalek 5.1.1.
The [Node.js suite](./verifiers/loopback.test.mjs) ran on 26.15.1
(OpenSSL 4.1.1). Its author worked from the specification and examples,
using built-ins and the independent [Ed25519 verifier](./verifiers/ed25519.mjs)
without reading, generating from or invoking Rust.

Both reproduced the exact valid bytes and agreed on all first failures:
52 signed records (11 valid), 18 leaf certificates (9 valid), 37
decisions in 11 histories, five complete exchanges and 109 setup cases
over 52 frame files. Six cases reached the next authorization check,
103 stopped earlier. These are offline results on supplied observations,
not evidence of a TLS handshake, scheduling, HTTP writes or authorization.
The locked versions of rustls (0.23.49) and tokio-rustls (0.26.6)
still need demonstration in #745.

Identify these inputs by SHA-256, not issue status. Both checks pin
the manifest before reading examples; it binds the specification and
every binary. For file sets, hash the checksum lines including paths
and line feeds in the order below.

| Input | SHA-256 |
| --- | --- |
| `candidate-loopback-v1.md` | `a894ef1bb8e9c39bde1896661bfbb2a1d1ccfa7fdbe15c91c90ce09ae64c302e` |
| `manifest.json` | `8b1cec977c09c8a81f5f88d97eb90b477228b99d4e77e11a5ff25637429eb24c` |
| 122 binaries (checksum lines) | `bcc476b67bffc016edcfda7feecdf0d023cd51bba86ade6c6cdacaeaad6b3d16` |
| `Cargo.lock` | `526d1878187aa2c9c0bb551444b7ef135f298e2aa164c4f123ca72020d7c1c1a` |
| Rust test sources | `b588463d1ba0dc6375605c489212dc415ac1a11575ab6b30b2b19b7d7eee0f67` |
| Node.js verifier and test sources | `3a25cf982a2b01379e35566fbabc3fb2803043e5e948b39ed3c316febf027c46` |

```sh
node -p '[process.versions.node, process.versions.openssl]'
rustc --version
cargo --version
export LC_ALL=C
shasum -a 256 crates/collective-parity/tests/candidate_loopback_v1/*.rs \
  crates/collective-parity/tests/support/ed25519.rs | shasum -a 256
shasum -a 256 spec/verifiers/ed25519.mjs spec/verifiers/loopback*.mjs |
  shasum -a 256
shasum -a 256 Cargo.lock spec/formats/candidate-loopback-v1.md
cd spec/vectors/candidate-loopback-v1
shasum -a 256 manifest.json
find records leaves frames -type f -name '*.bin' | sort |
  xargs shasum -a 256 | shasum -a 256
```

## Check public filesystem v1

The [public filesystem](./formats/public-filesystem-v1.md) specifies
[ADR 0046](../docs/adrs/0046-adaptive-public-filesystem.md)'s layout on
the frozen object framing. Its [offline examples](./vectors/public-filesystem-v1/README.md)
use the exact [v1 bindings](./vectors/public-filesystem-v1/bindings.json).
The preview remains on separate draft formats.

Run the independent Node.js 24 [object](./verifiers/filesystem.test.mjs)
and [edition](./verifiers/filesystem-history.test.mjs) tests and the
[Rust implementation](../crates/collective-fs/docs/external/README.md#offline-public-filesystem-v1)
against the same inputs:

```sh
node --test spec/verifiers/filesystem*.test.mjs
cargo test --locked --offline -p collective-fs --lib public_v1
./tools/check-spec-conformance
./tools/check
```

The [reader](./verifiers/filesystem.mjs) pins the table before
reading the manifest. It uses the [independent public verifier](./verifiers/public.mjs)
for framing and checks all seven schemas, required links and first
failures. The [builder](./verifiers/filesystem-build.mjs) reproduces exact
bytes and the [proof walker](./verifiers/filesystem-walk.mjs) checks only
the requested paths, pages and ranges. A missing page cannot prove absence.

`./tools/check-spec-conformance` runs these tests separately from the
[fixture checks](./verifiers/public-filesystem.test.mjs), which also
pin the specification and vector digests. The independent tests use
neither the fixture builders nor Rust. `./tools/check` also runs Rust.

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
| F5b `editions.json` | `79130c3be107c09340a9e48865769e0cc94a2541fa560991da9e7627a450a107` |
| F5b vector directory (220 tracked files) | `a187a3971793e3def75c9e312b802be0c3d3b6a2a3aa703b20124348a7c5f2dc` |

At F5b (`cef18117cc702bfecc8d9670984058b968574d03`), both suites passed
again before the release rebuild, including the original matrix and
all 21 edits at 11 checkpoints. Reproduce at that revision, not with
the release readers. For the earlier directory digest, run the last
command inside the vector directory at the F5a revision.

```sh
./tools/check-spec-conformance
cargo test --locked --offline -p collective-fs --lib candidate
git rev-parse HEAD:crates/collective-fs/src/candidate HEAD:spec/verifiers
shasum -a 256 spec/formats/candidate-public-filesystem-v1.md
cd spec/vectors/candidate-public-filesystem-v1
shasum -a 256 bindings.json manifest.json editions.json
git ls-files | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256
```

### Public filesystem v1 qualification record

**[#352 (F5c)](https://github.com/timfpark/collective/issues/352) requires
[human review](../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers)
of these exact bytes and a final collision check.** Until both pass, the
UUID is unassigned and unreserved. Only the approved merge registers
the [seven v1 triples](./formats/README.md#public-filesystem-v1) and freezes
the specification, mapping and vectors as one change. Do not change a
status field at merge. Stop on any failed gate. A changed byte or
mapping requires fresh qualification, never a partial freeze.

The [replay](./verifiers/rebuild-filesystem.mjs) checks the F5b manifest
digest, then rebuilds from logical contents, names, counts, queries and
[fault recipes](./verifiers/filesystem-negatives.mjs), not candidate
object bytes. It recomputes grouping at each height, link order, roots,
both commits and the mixed tree. It compares every resulting binary and
both JSON files byte for byte without writing. With the new UUID, the
old 8,193-part example fits in four levels instead of requiring five.
A second input still exercises rejection at five.

Node.js 26.15.1 and Rust 1.100.0 agreed on **57 valid, 79 boundary,
35 contextual and 86 malformed objects**, including the seven retired
schemas, 7 Gear cases, 36 builds and 86 proof traces. They compared raw
CIDs, fields, required references, visible links, visits and first
failures. The [matrix and history gate](#offline-edition-compatibility-matrix)
passed on these same fixtures. The object and history specifications
and vectors remain unchanged from #344.

| Review input | Git tree |
| --- | --- |
| `crates/collective-fs/src` (including tests) | `f57f5d5ecf08655f4c2afb8bfa48b4170598318c` |
| `spec/verifiers` | `38899c958a3336e13410ab9d432b0c4f5d7e5bce` |
| `spec/vectors/public-filesystem-v1` | `d34bf4a4f5a711b48ad060d18beae9a44bb695da` |

| Input | SHA-256 |
| --- | --- |
| `public-filesystem-v1.md` | `9326ad536c2dcf73ecec51f67da051234e3620dd95f1e9843f6645d9d17c5ae5` |
| `bindings.json` | `1976c6dd9b9a9ccdd65bdf2630e02ea56831d8c64afd1665fc4bd4f3ac083c07` |
| `manifest.json` | `363f6e2033d425f945245a78b487712437f2a034f8c9c8a24a00f69e1618d7b6` |
| `editions.json` | `3a35359397adb4e11067e9a1fc0869c80d625b466e983fafe862e6606352401e` |
| Vector directory (261 tracked files) | `3c750b3ca6b7fbb01809bfc7ff67e62e65155103415cc8fc47c3f13112763acf` |

Run the [checks above](#check-public-filesystem-v1) and, with the F5b
revision available locally, replay from the repository root. The last
command hashes the checksum lines in bytewise path order, including
the guide (lowercase hex, two spaces, relative path, LF).

```sh
git show cef18117:spec/vectors/candidate-public-filesystem-v1/manifest.json |
  node spec/verifiers/rebuild-filesystem.mjs
git diff --exit-code 73b6c1f2c7d6631f761c11e718389529fd29fca6 HEAD -- \
  spec/formats/public-object-v1.md spec/formats/public-history-v1.md \
  spec/vectors/public-object-v1 spec/vectors/public-history-v1
git rev-parse HEAD:crates/collective-fs/src HEAD:spec/verifiers \
  HEAD:spec/vectors/public-filesystem-v1
shasum -a 256 spec/formats/public-filesystem-v1.md
cd spec/vectors/public-filesystem-v1
shasum -a 256 bindings.json manifest.json editions.json
git ls-files | LC_ALL=C sort | xargs shasum -a 256 | shasum -a 256
```

The F5b base had no match for the proposed UUID as raw octets, compact
or dashed text, a Rust literal or a byte-array prefix. No new registry
octets are needed. Repeat on the current merge target from the repository
root immediately before approval. Expect exit 1 (no match) for each
search. Stop on a collision or a search error.

```sh
LC_ALL=C git grep -ailE \
  -e '7e16ab78[-_]?b862[-_]?400f[-_]?ba51[-_]?0c6fba685005' \
  -e '0x7e, *0x16, *0xab, *0x78' origin/main --
LC_ALL=C git grep -alF "$(
  printf '\176\026\253\170\270\142\100\017\272\121\014\157\272\150\120\005'
)" origin/main --
```

### Offline edition compatibility matrix

Node.js 26.15.1 and Rust 1.100.0 agreed on every cell below. Each
implementation reproduced the same exact writer bytes and read the
original fixtures offline. The [two reader configurations](./vectors/public-filesystem-v1/README.md#offline-editions-and-compatibility)
model an upgrade for this first release. There is no released predecessor.
Neither the preview nor the extra test schema is a migration path.

| Writer and input | V1 reader | Upgraded test reader |
| --- | --- | --- |
| V1: `wide` commit | Original 16,384 bytes | Same bytes and citation |
| V1: `split` commit without its parent | Original bytes plus `7f` | Same edited bytes and citation |
| Test writer: mixed directory | Opens `previous/archive/clip.bin`; `UnsupportedSchema` at `note` with CID and full triple | Opens both, including `note` (`1891`) |
| Mixed directory with damaged `note` | `CorruptLocalData` | `CorruptLocalData` |
| Damaged `note` under its own new CID | `UnsupportedSchema` | `MalformedEncoding` |
| V1 directory with retired inline child | Opens `page`; `UnsupportedSchema` at `note` | Same result |

The [citations](./vectors/public-filesystem-v1/editions.json) identify
these commits and their only visible links:

| Edition | Commit CID | Directory CID |
| --- | --- | --- |
| `wide` | `0101201d663ae77c7caedb4ebabfb3c147bd21506077a8df68525e81bcb44d51c7d802` | `010120e3ccac1f03dae9d09c3a70ae2b8e62b132e00d53c3e9e730655a9891ad4fd9da` |
| `split` | `010120adde7761f8a8cc28dea12537e5e959b91f5e9d20b5661a3b386f2d8fb209499e` | `0101207339f77abbf922ff620c12f824d9eb757398d4841fa1015721e38c229364554c` |

No read changed the retained bytes. The editions shared exactly the
13 objects under `archive/album`. The second opened without the first
commit or its directory root. Both implementations rejected tampering
and draft identifiers and refused to infer absence from a missing page.

Both passed the [exact history gate](./vectors/public-filesystem-v1/README.md#exact-history-gate):
three histories, 32 edits, all 16 checkpoints. After each edit the root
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
