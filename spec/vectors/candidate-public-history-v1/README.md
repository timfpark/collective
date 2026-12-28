# Candidate public history v1 examples

**Offline tests only.** Select version 1 of [bindings.json](./bindings.json)
and the [public object table](../candidate-public-object-v1/bindings.json)
it references. The [history specification](../../formats/candidate-public-history-v1.md)
defines two test identities, not registry entries or durable citations.
No timestamp, author, signing transcript or publication authority is
supported. Keep both draft suites and their transcripts separate.

## Reading the manifest

Each [manifest](./manifest.json) row in `valid`, `boundary` or `malformed`
names an exact binary `file`. Use the public examples'
[hex conventions](../candidate-public-object-v1/README.md#reading-the-manifest):
`raw_hex` is the complete file, `cid` is both the hex of the binary CID
and its literal text, and `links` is the ordered list after successful
envelope verification. `fields_hex`, where present, starts immediately
after the schema version. Expand `repeat` chunks by repeating the whole
hex string. For `prefix` chunks append each two-octet big-endian counter
from zero through `count - 1`; each result in a CID list is one CID.

`kind` selects the requested operation, **not** the decoder for the
bytes. Verify the raw bytes first and match the object's own triple.

| Kind | Logical inputs |
| --- | --- |
| `commit` | Public `data_root`, ordered bare `parents`, `committed_at: null`, UTF-8 `message` and `author: null`. Repeat the message `repeat` times if specified. Both nulls require explicit absent octets. |
| `history-index` | Ordered public `entries` and public `prev_index` or null. A present reference needs both the presence flag and the public tag. |
| `object` | The [synthetic application](../candidate-public-object-v1/README.md#synthetic-application) supplies the file tree below. |

Encode from the logical inputs, verify and decode, then re-encode.
Require identical bytes, CIDs, fields and links. For `malformed`, check
the first `expected_error`, including `step`, `fault` and all details.
For `UnsupportedSchema`, pair its triple with the row's `cid`.
`keyed: true` supplies a keyed caller reference. Only `bit-flip` has
a mismatched digest. The over-limit counts and length intentionally
end early: reject the bound before attempting to read the missing bytes.
Likewise reject keyed tags without needing any key material.

`empty` has no parents and an empty message. `max-message` contains
4,096 UTF-8 octets. `mixed-parents` preserves an unfamiliar framed CID
beside a known one. `max-parents` uses 16 synthetic CIDs in descending
order. `max-page` has 1,024 synthetic entries **plus** the real
`first-page` predecessor. These test framing, not child availability.

## One directory, different histories

Use a `branch` as a one-file directory **only in this example**. Its
two `text` children in order hold the name `year.txt` and the contents
`1890` or `1891`. Its fixed mention of the public examples'
[`leaf`](../candidate-public-object-v1/valid/leaf.bin) adds no link.
This does not choose a filesystem layout.

1. `first` links only `directory-1890`. Replace the contents while
   keeping the name. `correction` links only `directory-1891` and
   records `first` in its payload.
2. Import the final file directly. `import` has the **same directory
   bytes and note** as `correction`, but no parent. The commit CIDs
   differ. `different-note` changes just the note of `correction`.
3. `window` lists both commits in reverse CID order. `page` instead
   links `correction` and `first-page`, which links `first`.

For each `walks` case resolve names to fixture CIDs. Starting at `roots`,
follow only verified envelope links and compare the resulting set with
`retained`. Then read from `tip` using **only** that set. Follow the
single bare parent at each step, checking the directory separately.
Charge each visited commit once against `max_objects` and its raw length
against `max_bytes`. Compare `visited` in order and `end`: `first` only
for zero parents, `gap` with the `missing` CID for an unavailable parent,
or `incomplete` for a stopped walk. Keeping only `correction` still opens
the corrected file. Keeping both commits independently or keeping `page`
also retains the earlier edition.

From the repository root, run `./tools/check-spec-conformance` for the
[independent Node.js verifier](../../verifiers/public.test.mjs) and
`cargo test --locked -p collective-object --lib candidate::` for
the [Rust examples](../../../crates/collective-object/src/candidate/vectors/history.rs)
and the common suite. Independent qualification and a reviewed freeze
are [separate gates](../../../docs/adrs/0027-durable-public-object-profile.md#qualifying-a-candidate-without-reserving-identifiers).
