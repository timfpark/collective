# Public filesystem v1 examples

**Synthetic inputs, offline only.** Select [bindings.json](./bindings.json)
table version 1 before reading the [manifest](./manifest.json).
`FS_NS` is the 16 octets `7e16ab78b862400fba510c6fba685005` in network
order. Each of the seven types has version 1. Use the unchanged
[public object v1](../../formats/public-object-v1.md) assignments.
`frozen-on-approved-merge` identifies the [review gate](../../formats/public-filesystem-v1.md#profile-selection),
not permission to write editions. There is no status byte in an object.
No account, preview cache, network or real user files participate.

Run from the repository root with Node.js 24 and no package install:

```sh
node --test spec/verifiers/public-filesystem.test.mjs
node --test spec/verifiers/filesystem*.test.mjs
./tools/check-spec-conformance
```

The [fixture tests](../../verifiers/public-filesystem.test.mjs)
use [compact builders](../../verifiers/filesystem-fixtures.mjs) and
[proof checks](../../verifiers/filesystem-proofs.mjs). They check the
examples against the [byte specification](../../formats/public-filesystem-v1.md),
not an independent implementation. Do not import these helpers into a
qualification reader or select a binding table from object bytes.
The [independent object tests](../../verifiers/filesystem.test.mjs)
and [edition tests](../../verifiers/filesystem-history.test.mjs) use
the same examples as [Rust](../../../crates/collective-fs/src/public_v1/tests/mod.rs).
The [qualification record](../../README.md#public-filesystem-v1-qualification-record)
explains how to reproduce the examples from the original logical inputs.

## One object

Each `file` is the entire binary input. `raw_hex` spells those same
octets in lowercase hex. An array means concatenate literal hex and
`count` copies of each `repeat` hex string, in place. Apply the same
rule to `content_hex`. `cid` is both the full binary CID in hex and
its literal text. Check the original bytes, not the manifest fields.

- `valid` and `boundary`: verify the CID, compare the envelope's `links`,
  decode and compare `value`, then encode from the logical fields and
  re-encode the decoded value. Require exact bytes both times. The
  frozen core alone can verify the envelope but does not know `FS_NS`.
- `contextual`: the same checks succeed for one object. Whether it
  meets a parent's claims or is legal as a root, on a particular edge
  or in a complete listing depends on the `reads` operation.
- `malformed`: compare the first `expected_error` including `step`,
  `fault`, `code` and all supplied details. Integers beyond JSON's
  exact range are decimal strings. All but `wrong-cid-before-envelope`
  have matching CIDs. There `computed_cid` is the actual hash with its
  CID header. `matching-cid-bad-envelope` uses the very same damage.
  `keyed` means the caller expects a key. Where the envelope succeeds,
  compare `links` even if the reader subsequently fails.

The seven `retired-` negatives reproduce formerly valid examples from
the test namespace: `empty-file`, `empty-directory`, `leaf-8`, `right`,
`tail`, `last-byte` and `first-split`. Each has a matching CID. Both
readers must reject its exact triple, including when `retired-child`
names the old inline file alongside the readable `page`.

`value.schema` selects the exact triple from the table. List sizes and
string lengths follow from the expanded values. `kind` is `file` or
`directory`. In `entries`, `{numbered: i, count: n, cid: c}` expands
to `n` file entries with CID `c` starting at `i`. A numbered name is
ASCII `n` followed by the index in **seven** zero-padded decimal digits.
In `children`, `width` is `child_width`, `parts` counts data occurrences
and `repeat` (default 1) repeats the whole child record. Expand before
counting. These shorthands are not wire fields.

## Compact inputs

`gear` exercises the splitter alone. Compare the first cut offset
(`0` means no cut before flushing the tail). `057805` after enough
zeros satisfies the 19-bit test; `028828` satisfies only the 17-bit
test. Moving each suffix one byte tests exactly when its mask applies.

For each `builds` row start empty. Compare the named `root` binary,
its CID and `objects` distinct reachable objects, or the first build
failure (`step: build`, `fault: Input`, no root).

- `buffers` is an ordered list of `[id, copies]`. Concatenate that many
  copies of the named row's **content octets**, not its framing. Split
  the resulting stream, not the input buffers. To expand repeats cheaply,
  reuse a whole block only after establishing it starts and ends at a
  Gear reset. Count all occurrences even when reusing its bytes.
- `numbered: n` makes one directory with names 0 through `n-1`, each
  pointing to `empty-file`. Pack and hash from the leaves up. Above
  257 names the recipe supplies all interior bytes instead of thousands
  of separate binaries. The largest input has 32,768
  leaves, then 4,096, 512, 64, 8 and 1 indexes.
- `chain` is one relative path to `empty-file`. Build one single-entry
  directory per component from the last back to the first. Only the
  outer directory and file need separate binaries. Check the empty read
  at the full 64-component, 4,096-octet path.

`parts-257` crosses the occurrence limit below 256 MiB. `byte-spill`
adds one octet to 256 MiB. The minimum-size `anchor` starts with
`0012` and ends in `057805`. It and groups of eight at the next three
heights have first digest octets `ac`, `b4`, `d4`, `5c`.
At 8,192 copies, `last-four` fits exactly 16 root entries,
ignoring anchors. At 8,193, `needs-five` exceeds the height limit even
though `max-parts` fits 16,384 copies of the non-anchoring `minimum`
block within four levels. Both `max-parts` and `max-file` describe
exactly 1 GiB. None requires a GiB allocation.

`former-anchor` keeps the candidate's exact content starting with
`00f1`. Its new digest starts with `5e`, not `8c`. The first two levels
of `former-257` now group by 16, not eight. `former-8193` fits in four
levels. The `former-` builds replay all eight affected file recipes;
`shifted-edges` and `shifted-missing` check the new proof paths.
`maximum` also changed groups: `max-file` now has four children,
each covering 16 groups of 16 parts.

`index-2048` uses four framed unfamiliar hashes to fill exactly 2,048
raw octets. It tests local decoding, not possession of those children.
`index-2049` fails the tighter raw bound before the trailing byte check.

## Proof traces

Run each `reads` row independently with the named objects available
by CID except `omit`. Start at `root`. A supplied `path` starts at a
directory; its absence selects a file root directly for a range test.
`visits` lists **logical verification attempts** in order, including
repeated occurrences and a failing attempt. A literal foreign CID has
no fixture. Unsupported identifiers do not authorize a fetch.

- `lookup` returns the declared kind and CID, or `Absent`. In
  `index-gap`, check the right edge of `left` and the left edge of
  `right`. Even the last missing leaf prevents a conclusion.
- `list` returns the concatenated entries of the rows named by
  `expect.entries`, never their children. `window` requests only the
  first window. `cross-case` hides `N0000250` and `n0000250` inside
  different leaves. A point read elsewhere succeeds; the listing fails.
- `range` returns the exact hex for `[start,end)`. Empty hex is a
  successful empty read, not unavailability. `shared-edge` uses the
  same unanchored node twice. The last occurrence can end without a
  cut; the earlier one cannot.
- Compare failures instead of partial results. Step `0`, fault
  `Request` denotes a query error, not an object failure. `max_objects`
  charges one unit before every visit. Exhaustion stops before another
  visit (`walk`, `Local`). Otherwise use the object steps and faults.

## Exact history gate

Each `checkpoints` row defines a **clean** import. The root contains
`.keep` (the empty file) and directory `archive`. Inside `archive`,
`clip.bin` has the specified `buffers` and directory `album` has `names`
numbered entries starting at zero, all empty files. Apply any
`rename: [old, new]` to the names before sorting. No other metadata.
Here `root` is the **literal directory CID**. Every reachable object
has an exact binary in this suite.

Independently start each history at `from`. Reopen the previous tree
for every edit, reusing unchanged children and rebuilding the affected
path. `add` adds an empty file to `album`; `remove` and `rename` also
act there. `replace`, `append` and `prepend` apply buffer runs to
`clip.bin`; `trim` removes that many octets from its end and `drop`
from its start. `expect` names the comparison checkpoint, never input
to the edit.

After **every** step follow verified links from each root. Compare
the incremental result with both the clean import and the committed
graph: same root, same set of reachable CIDs and **all raw bytes at
every CID**, including each directory and file index. Count only
reachable objects, not leftovers from old roots. Any difference fails;
counts, hash summaries or a successful range alone do not qualify.
The first two histories replay the original 21 edits and 11 checkpoints,
using `former-anchor` for the original bytes. The third starts at `wide`
and exercises the same transitions with the new `anchor`: 11 edits,
five more checkpoints. Check both widths, including shrink and regrowth.

## Offline editions and compatibility

[editions.json](./editions.json) adds four complete objects as literal
lowercase `raw_hex` with their full `cid` values. Use the frozen
[commit encoding](../../formats/public-history-v1.md#commit) and the
filesystem table above. Each commit's `id` names its checkpoint.
Reconstruct each commit from the fields, but reopen it by its cited CID
from the **original bytes**. Retain only the objects reached through
verified envelope links, starting afresh for each citation.

- `wide` has no parent. `archive/clip.bin` contains 16,384 copies of
  `61` hex. `split` appends `7f`, moving those bytes out of the file
  object into `split-data`. Its parent is the `wide` commit, **not**
  a link. Neither that commit nor its root is needed to read `split`.
- Both trees share `archive/album` (`names-257`), all its pages and
  the empty file also named `.keep`. `archive/album/n0000256` opens
  empty. `archive/album/n0000255-` is absent only with both edges
  checked. Remove `leaf-8` and expect `UnavailableLocally` instead.
- Flip bit zero of the first `split-data` octet: expect local corruption
  before parsing. Change octet 2 (zero-based) of the `split` commit to
  `82`: expect a digest mismatch at its citation, then `DraftNotAllowed`
  at step 2 under the changed bytes' own CID.

`upgrade` is a separate compatibility probe, **not** a registered
schema or a released version. Only the explicitly upgraded test reader
also knows `(FS_NS, inline-file, 2)`. Its fields are `00 || bytes(content)`
with the same length bound as v1, no children and no trailing bytes.
The probe writer puts `content_hex` in this `leaf`. Its `root` is a v1
directory with file `note` pointing to `leaf` and directory `previous`
pointing to the `wide` **data root**.

Both readers must open `previous/archive/clip.bin` unmodified. Only the
upgraded reader opens `note`. Flip the extra `00` to `01`: both reject
the changed bytes at the original CID. Under a matching new CID the
v1 reader still reports `UnsupportedSchema` with CID and triple, while
the upgraded reader reports `MalformedEncoding`. Compare the retained
bytes before and after successful reads. See the
[results](../../README.md#offline-edition-compatibility-matrix).
