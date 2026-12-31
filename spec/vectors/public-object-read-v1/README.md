# Public object read v1 examples

The [manifest](./manifest.json) exercises the
[peer operation](../../formats/public-object-read-v1.md) with synthetic
inputs. `operation` is a separate argument, not part of a binary file.
`wire_version` and `cid` are lowercase hex. All byte counts exclude the
operation and the adapter's framing.

- `valid` and `boundary`: `file` contains the exact request. Rebuild it
  from `wire_version` and `cid`. Assume explicit permission for the CID.
  `response` names the complete, unmodified binary reply relative to
  [public-object-v1](../public-object-v1/README.md). An unfamiliar
  application or codec is a successful blind read even if the object
  suite calls it malformed at a later reader step. The shortest and
  longest CIDs are framable but unverifiable: the server returns
  `NotFound` and the typed client refuses to send.
- `malformed`: `file` is the request, `raw_hex` its bytes using the
  [same repeat notation](../public-object-v1/README.md#reading-the-manifest).
  `expected_error` identifies the first framing failure. All map to
  `Rejected` without a lookup. `draft-frame` is valid only as a draft.
- `invalid_responses`: inject `response` from the same frozen object
  suite for a request built from `cid`. Compare the client's first
  `expected_error` and `fault` (`Peer` or `PostCid`). Cache nothing.

Run `./tools/check-spec-conformance` for [independent decoding](../../verifiers/public-object-read.test.mjs)
and `cargo test --locked -p collective-host --test host_orchestration public_object_read`
for the [Rust contract tests](../../../crates/collective-host/tests/host_orchestration/public_object_read.rs).
