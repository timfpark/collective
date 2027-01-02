# Direct loopback binding v1 examples

**Synthetic, unqualified.** These are public test inputs for the
[candidate](../../formats/candidate-loopback-v1.md), not credentials,
session captures or assignments. No listener or real TLS exporter was
used. Select this exact version offline, never from a peer. See the
[commands and evidence](../../README.md#check-the-loopback-binding-candidate).
Human merge is required. Changing the proposal or examples invalidates
the evidence. Stop on any mismatch.

## Reading the manifest

[manifest.json](./manifest.json) version 1 pins the specification by
SHA-256. Compare each binary with its entire lowercase hex string before
use. For the two file-cap examples concatenate the literal prefix and
`count` copies of `repeat`. `id` is local to its table. `group` classifies
the case, not the expected decision. Compare `expect` at the **first**
failure, not just success versus refusal. All integer inputs are decimal;
64-bit revisions are strings. The synthetic clock starts at the indicated
second. No ambient clock or key store.

1. `records`: `records/<id>.bin` is one public handoff. Check it at
   `now`. For `Valid` compare all `fields`, including the raw public
   keys `serving`, `ca` and `adapter`, the binary peer and adapter name
   in hex, and both full display strings `k` and `f`. `f` is also the
   body ID in hex. Rebuild the exact body, certificate and signature.
   `Valid` here does not mean introduced or current.
2. `leaves`: `leaves/<id>.bin` is one DER certificate. Check it against
   the given `record`. For a valid contact the matching valid leaf has
   the same ID. Rebuild it independently. Corruption of DER structure,
   wrong signature and a valid signature on a different adapter are
   separate tests.
3. `histories`: start empty for each row. At each step observe `now`
   (`null` means unavailable) and revalidate the named record at that
   instant. The first contact has matching independent pins. Check the
   decision **and** `active` after each step: the referenced contact's
   revision and body ID or `null` for no usable route. Keep comparison
   state through expiry, invalid updates, conflict and withdrawal.
4. `frames` maps names to exact hex for `frames/<name>.bin`.
   `exchanges` gives five complete examples. From `record`, `r`, `s`,
   `u` and the local channel stand-in below, reproduce `input_hex`
   (the full serving signature input, **not** a message), sign and
   compare all four frames `<exchange>-select`, `-proof`, `-confirm`
   and `-accept`. Check both confirmations over whole original frames.
5. `sessions`: start independently from `exchange`, with matching
   pins, its contact and leaf, and the four named frames. Apply the
   following overrides only where supplied. An absent override never
   relaxes a check. Evaluate the actual bytes, not the fixture name.

`one`, `two` and `three` keep the serving key, IP and port but replace
the CA and adapter. `rival` competes at revision 1, `tie` withdraws at
that same revision, and `withdraw` retires the key at revision 2.
`min` and `max` reach both port and time extremes, including revision
`18446744073709551615` on IPv6. The key-reuse and certificate-profile
negatives carry owner signatures so the inner checks are reachable.
`endpoint-before-signature` and `order-before-count` each break two
rules to check failure priority.

### Public example derivation

For reproducibility `sample(label)` is SHA-256 of the ASCII concatenation
`"candidate-loopback-v1/example/" || label` without terminator. Use
`sample("owner/" || owner)` as RFC 8032 test input for a serving key.
For the two credentials use labels `"ca/" || id` and `"adapter/" || id`
with the **contact** ID. Only `reuse` takes both from `one` to exercise
the history rejection. For a complete exchange use labels `"r/" || name`,
`"s/" || name`, `"u/" || name` and `"channel/" || name`, where `name` is
the exchange name. The last is a synthetic 32-octet placeholder, not
derived from a connection. Never use any of these recipes in a session.

### Session observations

`k` and `f` replace the independent pins. `revoked` is a local list of
SHA-256 hashes in hex: check all three SPKIs and CA DER before dial and
the actual leaf DER at TLS. There is no online source. `tls` overrides
individual successful observations, in the
[specified order](../../formats/candidate-loopback-v1.md#one-tls-connection):

- `remote` and `local` are exact binary endpoints in hex.
  `early`, `tickets`, `cache`, `resumption`, `half_rtt` and `sni`
  default to false. `offer` defaults to the one-element ALPN list.
- `chain` is the ordered list of presented leaf file IDs. For both
  `client_` and `server_`, `version` defaults to `"1.3"`, `kind` to
  `"Full"`, `alpn` to the specified value and `finished` to true.
  Null means absent. Check the presented leaf against the selection,
  not against the record in its own standalone test.

`frames` replaces individual received frames by name or `null` (EOF).
Each input is exactly the plaintext available for that turn, including
any unwanted suffix. `seen` lists previously consumed challenges in hex.
`channel` replaces just the reader's channel label suffix. For instance
`other-connection` keeps every message byte but changes the locally
reconstructed signed input. `accept-before-confirm` supplies a valid
new third frame against the original fourth.

`guards` supplies observations at specific action boundaries. Check pins,
`dial`, TLS, `select`, S, `sign`, P, `confirm`, C, `accept`, `flush`,
A, `handoff`, `http` in that order. Within a gate apply the
[live checks](../../formats/candidate-loopback-v1.md#live-gates-and-handoff)
before the next action. Start with `cancelled` false, `now` at issue,
`elapsed_ms` (setup), `call_ms`, `received` and `sent` (below TLS) zero,
`live` the selected contact, `listener` and `admitted` true. Observations
persist until changed. `live` names current evidence, not a replacement
to install during setup. `contact-before-setup-limit` consumes the IPv6
contact's entire remaining second on the monotonic timer without a new
wall-clock tick. `setup-clock-rollback` moves only the setup timer back.
`http.ready` means neither a write nor a grant.

## Seven review requirements

Each row traces [ADR 0047](../../../docs/adrs/0047-loopback-key-separation.md#review-and-handoff)
to the same examples in both languages. Local refusal labels test decision
order, **not** runtime enforcement. #745 must supply the last column on
the identical candidate in memory. #650 still needs independent security
review and human acceptance. No authorization for #556 follows.

| Requirement and normative clause | Example IDs | Still needed on the locked stack |
| --- | --- | --- |
| 1. [Causal confirmations](../../formats/candidate-loopback-v1.md#four-frames-before-http) | `first`, `old-confirm`, `accept-before-confirm`, `accept-without-confirm`, `early-accept`, `lost-confirm`, `lost-accept` | Same stream, fresh challenges, verified proof before C, received C before A and received A before any request |
| 2. [Exact boundary](../../formats/candidate-loopback-v1.md#exact-framing-and-first-failure) | `wrong-count`, `short-final`, `http-after-confirm`, `http-after-accept`, `one-extra-octet` | Fragmentation, queued plaintext, no overread or buffered suffix passed to HTTP |
| 3. [Full handshake and ALPN](../../formats/candidate-loopback-v1.md#one-tls-connection) | `half-rtt`, `sni`, `extra-offer`, `client-resumed`, `server-retry`, `client-no-alpn`, `server-wrong-alpn`, `client-unfinished` | Both configurations, actual ClientHello rejection, both Finished and post-handshake observations, real endpoint checks |
| 4. [Distinct keys and one leaf](../../formats/candidate-loopback-v1.md#certificate-profile) | `serving-ca`, `serving-adapter`, `ca-adapter`, `ca-path-one`, `extra-leaf`, `wrong-leaf-key`, `old-issuer` | Issuance count, CA erasure, one-anchor WebPKI, real chain, time, IP, SPKI and handshake signature checks |
| 5. [Local revocation only](../../formats/candidate-loopback-v1.md#certificate-profile) | `revoked-ca`, `revoked-leaf`, `revoked-serving`, `revoked-adapter` | Block known revocations with zero network lookups |
| 6. [Canonical records](../../formats/candidate-loopback-v1.md#one-signed-statement), [strict signatures](../../formats/candidate-loopback-v1.md#signatures) and [channel](../../formats/candidate-loopback-v1.md#one-tls-connection) | `mapped-v6`, `scalar-limit`, `weak-r`, `contact-as-withdrawal`, `proof-contact-domain`, `seen-proof`, `other-connection`, `v6` | Local RFC 9266 derivation and replay across full handshakes, entropy and single use, current selection before signing |
| 7. [Serialized final write and flush](../../formats/candidate-loopback-v1.md#live-gates-and-handoff) | `withdraw-during-write`, `move-during-flush`, `cancel-during-flush`, `move-before-http`, `setup-deadline` | Race invalidation against actual I/O waits, flush, checkout, first write and pool return; drain affected work |

On refusal #745 must count zero HTTP write attempts, dispatches and
lookups, and no CID or presence disclosure, separately from setup.
Neither offline suite establishes timing, cancellation, resource release,
operator consent, file handling, or behavior of peers and operating systems.
