# Library fixture vectors

Each `file` in the [manifest](./manifest.json) contains one complete
[library object](../../formats/draft-namespaced-library-v0.md). Check
`raw_hex` and the draft SHA-256 `cid` before decoding. `entity_hex` gives
the uncompressed entity including its prefix. `links` lists the visible
child CIDs in envelope order. All hex is lowercase. Codec identifiers are
decimal octets: serialization 129 is the original control, 130 uses the
manifest's namespace and schema version.

`content_hex` gives the exact page bytes. `pages` and `books` list every
required entry in field order, including repeats. A reference without
`key_byte` is public. Otherwise repeat that octet 32 times for the key.
The same rule applies to the object's own key. Repeat `nonce_byte` 16
times for the nonce. These are public inputs for the draft codec only.

## Replay paths

Both catalog titles refer to one book. Pages 7 and 9 share one object.
Each book mentions the [original atlas](../draft-object-v0/valid/object-a-atlas.bin)
by bare CID. The atlas is absent from the publisher and the links.

| Case | Catalog | Book | Pages 7 and 9 | Page 8 |
| --- | --- | --- | --- | --- |
| `legacy` | `legacy-collection` | `legacy-book` | `legacy-page-7` | `legacy-page-8` |
| `public` | `public-collection` | `public-book` | `public-page-7` | `public-page-8` |
| `mixed` | `mixed-collection` (original) | `mixed-book` (namespaced) | `legacy-page-7` | `public-page-8` |
| `keyed` | `keyed-collection` | `keyed-book` | `keyed-page-7` | `public-page-8` |

The original reader can open `mixed-collection` but stops at `mixed-book`
with `UnsupportedCodec`. The expanded reader opens all four paths without
rewriting any object. See the [replay command](../../../crates/collective-sim-cli/docs/external/README.md#replay-the-library-fixtures).

## Boundary and failure cases

`boundary` covers an empty page and catalog, a compressed 128-byte page,
UTF-8 and page numbers from zero through `2^64 - 1`. All `malformed`
objects have correct CIDs and fail at step 6. Check `expected_error`,
including fault attribution, the unknown identity or both link differences
where present. `tag-shaped-uuid` would be a valid original page if read
under the wrong serialization. The unknown type and version have no body:
report the unsupported triple without trying to read one.

Run the [Rust conformance and replay tests](../../../crates/collective-sim-cli/tests/sim_cli_e2e/library_replay.rs):

```sh
cargo test --locked -p collective-sim-cli --test sim_cli_e2e library_replay
```
