# Public object v1 examples

**Frozen vectors.** [bindings.json](./bindings.json) mirrors the
[five independent assignments](../../formats/public-object-v1.md#profile-selection)
and lists the synthetic application used only in these examples.
The retired test octets `f1` through `f5` must fail even in their
original slots. Neither the simulator nor the preview selects this profile.

## Reading the manifest

Each row in [manifest.json](./manifest.json) names one exact binary
`file`. `kind` selects the operation, not a wire field:

- `cid`, `text_cid` and `reference`: decode one complete binary CID,
  ASCII CID or public reference. Require exact end of input.
- `object`: verify against `cid`, then check the envelope. Where this
  succeeds, `links` gives the exact ordered list. Relay the original
  bytes even when the reader fails later. For the reader, `keyed: true`
  means the caller expects a keyed target instead of public access.
  `output_limit` optionally tightens the local decoded byte budget.

`cid` is **both** the hex of the complete binary identifier and its
literal text spelling. For a reference it identifies the target. The
`leaf`, `leaf-cid` and `leaf-cid-text` files give all three byte strings
separately. Hex is lowercase with no separators.

`raw_hex` is the exact file in hex. To keep large examples reviewable,
an array means concatenate its parts in order:

- A string is literal hex.
- `{"repeat":"61","count":N}` means `N` copies of octet `61`.
- `{"prefix":P,"count":N}` means `N` strings: append the two-octet
  **big-endian** representation of each integer from 0 through `N-1`
  to hex prefix `P`. In `links` and `required_refs`, each expanded
  string is one CID. This shorthand is not part of the wire format.

`valid` and `boundary` must decode, encode from the logical fields and
re-encode identically. For `malformed`, compare the first `expected_error`
including `step`, `fault`, `code` and any details. An error's `id` is
the offending octet in hex. For `UnsupportedSchema`, use the row's `cid`
with the triple in `expected_error`. All object failures after step 1 have
**matching CIDs**. `computed_cid` gives the actual CID after a bit flip.
`malformed` includes unsupported formats and caller errors, not just
damaged bytes. Both suites also exercise every octet in each registry,
including reserved `00` and `ff`, unassigned durable IDs and the full
draft range.

## Synthetic application

These are test identities, **not** shared application schemas.
`schema` selects the exact triple in the binding table. All four use
its `namespace_uuid` in network order. Versions are decimal strings in
JSON to preserve the maximum unsigned value. On the wire they use `u`.

| Schema | All fields after the prefix |
| --- | --- |
| `leaf`, `widest` | None. These exercise the shortest and longest legal prefixes. |
| `text` | `bytes(UTF-8(text))`. Repeat `text` exactly `repeat` times if specified, before encoding the byte length. |
| `branch` | Bare `mention` CID, `u(number of required_refs)`, then each tagged public reference in order, including repeats. |

Only `required_refs` contributes links. Reject a count that cannot fit
at least five remaining octets per reference before reading the tags.
Require valid UTF-8, exact declared lengths and no trailing bytes.
Unknown triples have no field decoder.

`root` includes `branch` and shares `label-a` with it. `branch` repeats
that child and also requires `label-b`. Its mention of `leaf` adds no
link. `unfamiliar-siblings` puts the verifiable `label-b` before the
longest and shortest framed foreign CIDs in the envelope. `max-links` uses
4,096 distinct synthetic digest inputs to test framing, not possession
of the child objects. `max-raw` fills exactly 4 MiB including the headers.

From the repository root, run `./tools/check-spec-conformance` for the
[independent Node.js verifier](../../verifiers/public.test.mjs) and
`cargo test --locked -p collective-object --test public_v1` for the
[Rust conformance suite](../../../crates/collective-object/tests/public_v1/main.rs).
