# Working on `collective-fs`

- Keep the [schema identity and reference contract](../../src/lib.rs)
  independent of storage hosts. `Schema` re-exports the
  [shared prefix codec](../../../collective-object/src/entity.rs).
  Keep the [draft](../../src/draft.rs) and offline public v1 field codecs,
  identifiers and decoder selection separate.
- Add field codecs as separate modules. Use the shared object pipeline and
  exact decoder selection. Return any unread bytes for the common end check.
  Enumerate every required `ObjectRef`, including repeats, but not mentions.
  See [ADR 0016](../../../../docs/adrs/0016-application-entity-schemas.md)
  and [ADR 0018](../../../../docs/adrs/0018-read-only-filesystem.md).
- [File and data codecs](../../src/draft/file.rs) share construction checks
  on read and write. Check the declared count before allocating the part
  list. Check each child's actual length only when opening that part.
  Preserve the selected `FileSchema` through encoding. Each experimental
  [cutoff](../../../../spec/vectors/draft-file-cutoffs-v0/README.md) has
  its own decoder. Keep `FILE_V1` and the default path reader pinned to v1.
- The opt-in [index codec](../../src/draft/file_index.rs) checks grouping
  in context. Only the global right edge may end short. The
  [builder](../../src/draft/file_index/build.rs) rescans each level but
  reuses exact groups. The [seek path](../../src/draft/reader/indexed.rs)
  accepts a path or an already verified index root from a catalog.
  Both visit intersecting metadata by height before using the shared data
  reader. Keep the [index vectors](../../tests/draft_file_index_v0_vectors.rs)
  separate from the preview decoders.
- Only offer `PageSource` siblings from verified parents. For a seek,
  stop at the range end. For an ordered lookup, offer only the pending
  proof, never other visible links. Keep `decode_child` and directory
  span checks on **each occurrence**, even when the source staged the
  bytes. The [scheduler](../../../collective-sim-cli/src/filesystem/corpus/reads/pages.rs)
  owns concurrency, not the decoders or the host.
- The [directory codec](../../src/draft/directory.rs) shares name and
  alias checks between construction and decoding. Only the writer sorts.
  Keep entries immutable after validation so a lookup cannot hide a bad
  entry later in the list. `DIRECTORY_V1` shares that same field decoder
  with the simulator's experimental authenticated reader.
- The simulation-only [catalog](../../src/draft/catalog.rs) shares the
  flat entry rules. Keep the [ordered page codec](../../src/draft/catalog/page.rs)
  and its [vectors](../../tests/draft_ordered_directory_v0_vectors.rs)
  aligned with the [byte rules](../../../../spec/formats/draft-ordered-directory-v0.md).
  Verify each child range and repack ordered entries from the left.
  `Adaptive` chooses from the final validated entries of each directory.
  At each new root dispatch on the verified `directory` or `ordered-index`
  schema. Inside an index allow only ordered pages matching their spans.
  Keep the [boundary and rejection tests](../../tests/draft_ordered_directory_v0_vectors.rs)
  independent of the simulation.
  `ReplaceFile` changes only an existing file reference and its ancestor
  pages. It never opens file contents or turns a directory into a file.
  The [prefix codec](../../src/draft/catalog/prefix.rs) checks slots,
  counts and the full hash route before using a bucket. See the
  [routing rules](../../../../spec/formats/draft-prefix-directory-v0.md)
  and [collision and cursor tests](../../tests/draft_prefix_directory_v0_vectors.rs).
  Share cross-leaf alias checks, never sort a malformed leaf and keep
  all catalog experiments out of the preview decoders.
- The [path reader](../../src/draft/reader.rs) validates the entire request
  before fetching. Use the shared `path_components` rules for nonempty
  paths. Check each parent before choosing a child and its declared kind
  against the child's own schema on open. Reuse verified data only within
  one file read. `read_file_root` shares range validation and part reads
  with the ordinary path reader. The catalog caller must already have
  verified the file under its exact schema. Keep `DataReader` on the
  application side: the simulator supplies a separate leaf decoder,
  not a new host fetch method. `FilePart::check_length` guards slicing
  even when the reader uses an experimental encoding. The
  [recording source](../../tests/draft_reader.rs) checks exact requests
  against hand-built objects, independent of the builder.
- The [snapshot builder](../../src/draft/snapshot.rs) indexes borrowed
  paths in a bounded tree before encoding children in name order. Deduplicate
  the output by CID, never the directory entries or ordered file parts.
  The [snapshot tests](../../tests/draft_snapshot.rs) check the complete
  batch, replay, edits and rejected inputs without a host or disk.
- The [link grammar](../../src/draft/link.rs) and its
  [CLI tests](../../../collective-cli/src/link/tests.rs) cover canonical
  loopback hints and local aliases. Parsing establishes no membership.
- Keep [entity tests](../../tests/draft_entity_v0_vectors.rs),
  [file tests](../../tests/draft_file_v0_vectors.rs) and
  [directory tests](../../tests/draft_directory_v0_vectors.rs) in sync with
  their [conformance vectors](../../../../spec/vectors/README.md) using the
  [shared test support](../../tests/support/mod.rs).
  Run `cargo test --locked -p collective-fs`.

## Offline public filesystem v1

Keep [ADR 0046](../../../../docs/adrs/0046-adaptive-public-filesystem.md)'s
[public v1 implementation](../../src/public_v1/mod.rs) on `DurableOnly`.
Keep upgrade fixtures under `cfg(test)`. Share the portable name and
path rules, not draft encodings. The
[codec](../../src/public_v1/wire.rs) checks public v1 framing, the exact
schema, all local fields and visible links before checking the role.

- [Directory proofs](../../src/public_v1/reader/directory.rs) track
  positions across pages. A gap needs both edges. Share declarations and
  budgets across the operation, not across independent reads. Full-tree
  capture charges each path and the entire declared file length before
  following parts. The [writer](../../src/public_v1/build.rs) records
  first-emission order separately from the CID map for staging.
- [Gear and grouping](../../src/public_v1/file.rs) start from final
  contents. [Range traversal](../../src/public_v1/reader/parts.rs) checks
  the right-edge rules on each occurrence, even for a repeated CID.
- [Object and build vectors](../../src/public_v1/tests/mod.rs),
  [read traces](../../src/public_v1/tests/reads.rs) and the
  [history gate](../../src/public_v1/tests/history.rs) pin the
  [v1 table](../../../../spec/vectors/public-filesystem-v1/bindings.json).
  Changed child CIDs move cuts. Compare entire reachable CID-to-byte maps
  after each edit, not inventories, counts or digests.
- [Edition tests](../../src/public_v1/tests/editions.rs) retain each
  public v1 commit by verified links before reading its data root.
  Only `SchemaSet::UpgradeFixture` knows the extra inline version in the
  [compatibility probe](../../../../spec/vectors/public-filesystem-v1/README.md#offline-editions-and-compatibility).
  Never choose decoders from the fixture or rewrite a citation on read.

## Membership trial

Keep [ADR 0045](../../../../docs/adrs/0045-joined-snapshot-membership.md#admission-and-accounting)
separate from the directory layout experiments and the CLI's eight slots.

- [Indexes](../../src/draft/membership/index.rs) sort slot numbers by
  exact spelling, folded spelling and root. Only the first index hides
  closing joins. Never reuse a slot as an identity. Charge spare capacity,
  replacement buffers and the boxed CID before admitting a new generation.
- [Cache](../../src/draft/membership/cache.rs) budgets raw objects and
  bookkeeping separately. Plan all least-recently-used victims before
  eviction. Update both orders of the sparse claims and all overlapping
  byte counts together. A provisional lookup must not change recency.
  Explicit cold checkpoints use the same removal path and respect pins.
- [Work](../../src/draft/membership/work.rs) borrows one verifier or one
  of two read permits. Keep the lock out of waits. Recheck the generation
  after waits, pin objects through the walk, and retain the permit through
  delivery. Only the final guard releases a departing reader's claims.
  See the [pressure and cancellation tests](../../tests/membership.rs).
