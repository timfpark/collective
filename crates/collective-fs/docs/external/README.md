# Using `collective-fs`

The [application contract](../../src/lib.rs) identifies each entity by
namespace UUID, local type name and version. A child has its own schema.

- Use the [draft reader](../../src/draft.rs) with the expected `ObjectRef`,
  exact stored bytes and the application's built-in decoders. It returns a
  value only after checking its required references against visible links.
  It does not fetch children. `UnsupportedSchema` identifies the object and
  the full unknown schema; it does not mean the bytes were damaged.
- The [draft writer](../../src/draft.rs) derives the links from the same
  references. Only the resulting bare content identifier and stored bytes
  belong at the storage boundary.
- For [files and data](../../src/draft/file.rs), use `File::inline` through
  4,096 bytes. For larger files, encode each `Data` leaf and pass its
  decoded length and reference to `File::from_parts` in file order.
  This single-object writer leaves part boundaries to the caller.
- Read one file object with `File::decode`. Use `inline_bytes`
  if present, including for an empty file. Otherwise walk `parts()` in
  order, **not** the visible links. Supply the raw bytes for each needed
  `part.child.cid()` to `part.decode_data` to verify the child and its
  length. Count every occurrence, even when reusing verified bytes.

## One directory

Build a [directory](../../src/draft/directory.rs) with `Directory::new`
and pass it to `encode_entity`. The writer accepts any enumeration order,
not duplicate or case-colliding names. `Directory::decode` checks the
entire stored directory before `entries` or `lookup` can expose a result.
Neither operation needs the children. Like `FILE_V1` and `DATA_V1`,
`DIRECTORY_V1` exposes the field decoder for experiments that authenticate
their own payloads. It does not replace CID, schema or link verification.

Use `validate_name` for a single component, not a path. `lookup` matches
case exactly. Only `Ok(None)` means the name is absent. A hit gives the
declared kind and child reference, not a guarantee that the child is
available or has that kind.

## Reading a path

Give the [path reader](../../src/draft/reader.rs) a directory `ObjectRef`,
draft permission and an async local-first lookup. The lookup gets a bare
CID and returns exact stored bytes, not a decoded entity. Use `""` for
the root or a relative path such as `town-history/page-07.txt`. To check
a nonempty path before choosing a source, use `draft::path_components`.
It validates the entire path before yielding any names.

- `resolve` verifies the path and final object, not a file's data parts.
- `list` returns a verified `Directory`. Its entries need no child reads.
- `read_file` and `read_range` return bytes in file order. A range needs
  only the data objects it intersects, each verified in full.

Only `ReadError::NameAbsent` proves a miss. `Fetch` preserves the source's
error, including local unavailability or unreachable peers. `Entity` keeps
the failing CID and the original integrity, schema, permission or link error.

For the [compression trial](../../../collective-sim-cli/docs/external/compression-experiment.md),
`File::read_verified_range` shares the same range checks and slicing after
the application verifies the file. Its `DataReader` must verify each whole
leaf before returning `Data`. Only a bare CID goes to the byte source.
This does not register additional codecs with the ordinary reader.

## A public snapshot

Pass relative paths and file bytes to [`build_snapshot`](../../src/draft/snapshot.rs)
with explicit entry and content byte budgets. Parents are inferred. To
include an empty directory, name it explicitly. Empty input builds an
empty root. Budgets count implicit parents and repeated files before
deduplication.

The builder uses plaintext, no compression and fixed 1 MiB parts for
non-inline files (the last part may be shorter). Reordering the inputs
does not change the root or stored bytes. `Snapshot::into_parts` returns
the public root reference and one encoded object per distinct CID, children
first. Publication is up to the caller. An error returns neither part.

The [draft format](../../../../spec/formats/draft-entity-v0.md) requires
explicit draft permission. It is not for durable data or real secrets.

## Offline public filesystem v1

Run `cargo test --locked --offline -p collective-fs --lib public_v1` for the
[public filesystem examples](../../../../spec/vectors/public-filesystem-v1/README.md).
Select [`public_v1`](../../src/public_v1/mod.rs) explicitly for durable
public editions. The [working-folder owner](../../../collective-cli/docs/internal/README.md#saving-and-recovering)
uses these bindings. The preview still uses drafts.
The [offline compatibility matrix](../../../../spec/README.md#offline-edition-compatibility-matrix)
includes a test-only upgrade. Neither reader accepts the retired test namespace.

- [Import](../../src/public_v1/build.rs) accepts relative paths and byte
  buffers. `Batch::objects()` yields each distinct object once, children
  first. An [edit](../../src/public_v1/reader/edit.rs) returns a new
  root and a batch to keep alongside the old objects.
- The [reader](../../src/public_v1/reader.rs) asks for bytes by bare CID.
  `lookup` proves a name or its absence, not the availability of a named
  child. Finish `list` through `Ok(None)` to check the whole directory.
  Discard all windows on error. `read_range` checks only the path, file
  root and intersecting parts. `verify_tree` checks every path without
  assembling files. `read_snapshot` does the same walk and returns all
  names and contents or a path-specific error. Supply `SnapshotLimits`
  as well as traversal budgets. Count every occurrence, including repeats.

## Temporary snapshot membership

Enable `collective-fs`'s **`membership-trial`** feature in a measurement
driver, not the shipped command. [ADR 0045](../../../../docs/adrs/0045-joined-snapshot-membership.md)
keeps the eight-reader preview as the control. Create one in-memory
[`Catalog`](../../src/draft/membership.rs) per owner.

- Parse the entire [public loopback link](../../src/draft/link.rs) at
  both ends. `prepare` checks just the root directory. Check the proposed
  root and alias before `commit`; drop the proposal to cancel. A repeat
  returns the existing name without adopting a different source.
- `select` captures the generation, root, source, policy and relative
  path. Use `run` for an immediate result or `deliver` for a cancellable
  handoff. The [driver](../../src/draft/membership/work.rs) supplies
  the clock and one bounded fetch by bare CID. Neither lookup nor
  verification grants permission to serve.
- `status`, `detail`, `by_root` and `cached` are local observations.
  Pull `aliases` through the `None` end marker. Discard an incomplete
  listing on `Changed`. `leave` drains one join before freeing its name.
  Dropping the owner forgets everything.
- Use `evict` for a cold checkpoint. It removes every claim on a resident
  object, not its joins. It returns `false` on a miss and `Busy` for a
  page in use.

Run `cargo test --locked -p collective-fs --features membership-trial --test membership`.
The [parity check](../../../collective-parity/docs/external/README.md#verified-filesystem-reads)
also exercises the same interface over simulation and loopback HTTP.

## Experimental inline cutoffs

For the [sizing comparison](../../../collective-sim-cli/docs/external/filesystem-sizes.md),
use `FileSchema::Inline1KiB` or `FileSchema::Inline16KiB` to build
and decode [separate file versions](../../../../spec/formats/draft-file-cutoffs-v0.md).
Select that same schema with `Reader::with_file_schema`. The ordinary
`File` constructors, `File::decode`, path reader and snapshot builder
still use v1. They do not try another cutoff when a file fails to decode.

## Experimental file indexes

For simulation only, pass ordered public data references and lengths to
[`FileIndex::build`](../../src/draft/file_index/build.rs). `splice` replaces
whole leaf occurrences without altering the old index. Retain the data
objects as well as `nodes()`. Use `Reader::read_indexed` with the same
[grouping policy](../../../../spec/formats/draft-file-index-v0.md) and a
range or `None` for the whole file. Ordinary reads, snapshots and the
preview still use `file` v1 with its 256-part limit. In the
[combined simulation](../../../collective-sim-cli/docs/external/filesystem-experiment.md#combined-public-tree),
use inline `file` v3 through 16 KiB and an anchored index above it.
After catalog lookup, pass the reference and its verified
`IndexNode::decode_root` result to `Reader::read_indexed_root` to avoid
fetching the root twice. The [manifest comparison](../../../collective-sim-cli/docs/external/filesystem-manifests.md)
also uses flat v3 lists. Pass the file verified by `FileSchema::decode`
to `Reader::read_file_root` for the same single-fetch behavior. Both
methods take `None` for the whole file and fail without a partial result.

## Directory experiments

For the [fixed simulator comparison](../../../collective-sim-cli/docs/external/directory-experiment.md),
choose `Flat`, `Ordered` or `Prefix` explicitly in
[`draft::catalog`](../../src/draft/catalog.rs). `Layout::encode` accepts
one directory's entries and returns the encoded pages, root last. The
public reader takes an immutable root and the same bare-CID fetch
boundary as the path reader above.

The separate [adaptive trial](../../../collective-sim-cli/docs/external/filesystem-catalogs.md)
uses `Layout::Adaptive` for both writing and reading. Each directory
uses flat v1 through 256 names and ordered pages above that, up to
1,048,576 names. Removing name 257 restores the flat form. An invalid
entry or proof is an error, never a reason to try another layout.

- `lookup` verifies a path to a named reference, **not** its target.
  A final-name miss requires a checked proof, never a failed fetch.
- `list` starts a cursor. Consume `next` through `Ok(None)` to verify
  the entire directory. Ordered pages stream in name order. The
  [prefix layout](../../../../spec/formats/draft-prefix-directory-v0.md)
  reads all buckets and sorts by name before the first window. Keep
  the cursor with its original snapshot.
- `edit` stages an insertion, deletion, rename or replacement of an
  existing file reference against that edition.
  Keep the new pages and their referenced children to reopen the new root.
  The prefix writer rejects more than 256 names on one 15-bit route.
  No operation publishes data or reads a file body.

For the [parallel read experiment](../../../collective-sim-cli/docs/external/filesystem-parallel.md),
both readers accept a [`PageSource`](../../src/draft/reader.rs) via
`from_page_source`. It can fetch other required index pages alongside
the requested CID. Use `next_for_full_listing` only for a complete
listing. `next` does not offer pages beyond the current window.
The ordinary `new` constructors still request one object at a time.
