# Public collection read v1 examples

The [manifest](./manifest.json) describes synthetic exchanges at the
[peer boundary](../../formats/public-collection-read-v1.md). Record
names refer to the [frozen collection examples](../public-collection-v1/README.md),
not local save numbers or fields sent to a server.

- `requests/<name>.bin` is the complete request. `tag` selects the
  control page. Use the named genesis's collection ID, the indicated
  policy CID or head hash, and the requested epoch where applicable.
  `last` exercises the largest legal epoch and request length, not a
  grant for that page. Rows with `object` use `v1.object.get` instead.
- `malformed/<name>.bin` gives the exact request to reject. The expected
  hex uses the [repeat notation](../public-object-v1/README.md#reading-the-manifest).
- `replies/<name>.bin` is the entire control reply for `request`. Frame
  the named `record` and any `certificate` unchanged, or use the exact
  `raw_hex` for broken framing. `max-head` fits the frame but fails
  detached decoding. `oversize-head` must fail at the outer bound.
  `object` replies use the named frozen binary directly. `error` means
  the transport returned that error and no reply bytes.

Start each trace with the expected `collection`, not an ID learned
from the first reply. Keep the same verifier for all `checks` in the
trace. `receive` lists replies in order, one per expected request.
Fail on additional, skipped or different requests. `minimum` and
`floor` are `epoch:sequence`. `now` defaults to zero. `budget` limits
the cumulative input checked by the record verifier. Compare `expect`,
the authenticated floor and the last `proven` body after every check.
Omitted or null state means none. Proof progress is not a selection.

The first two public roots still name the original
[directory bytes](../public-history-v1/README.md#one-directory-different-histories).
Catch-up uses the public commits, never those intervening trees.
Conflicts come from independently supplied signed records, not a
peer's claim about them.

Run the [independent reader](../../verifiers/public-collection-read.test.mjs)
and the [Rust peer tests](../../../crates/collective-host/tests/host_orchestration/public_collection_read.rs)
offline:

```sh
node --test spec/verifiers/public-collection-read.test.mjs
cargo test --locked -p collective-host --test host_orchestration \
  public_collection_read
```
