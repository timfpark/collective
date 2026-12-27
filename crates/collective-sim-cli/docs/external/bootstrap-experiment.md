# Opening a cited page after the publisher leaves

Run the [ADR 0020 B2 experiment](../../../../docs/adrs/0020-joining-bootstrap-and-network-membership.md#bootstrap-simulation)
from the repository root:

```sh
cargo run --locked -q -p collective-sim-cli -- bootstrap-experiment \
  --output "$TMPDIR/bootstrap.json"
```

Omit `--output` for the table alone. `--seeds` selects a subset of
`1000..=1004` (default: all five). Each arm runs twice in fresh simulators.
Replay drift or an audit failure stops the command. Expected unavailable
reads are observations, not execution errors. This is not a scorecard,
a Holdout run or a change to the loopback preview.

## What changes between arms

`hints_only` uses supplied and saved contacts. `bounded_exchange` can
also ask a verified neighbor for up to three introductions, to a depth
of three. Both use the [same search](../../../collective-host/docs/external/host.md#find-a-first-peer),
seed, starting stores, link settings and event times. An **anchor** can
introduce volunteers without serving objects or learning the target.

On a local miss, seek up to three neighbors. Open a fresh session with
each, in order. Ask each willing peer once about the first missing
content identifier (CID) with `HasObject`. Try positive replies in that
order for the remaining path. There is no provider directory or further
routing. Verify raw bytes against each CID, then decode and check the
required links before following the requested title and page number.

## Reading the cases

The [driver](../../src/bootstrap/mod.rs) publishes a draft collection
with `Town history` pages 7 and 8 and a separate `Atlas` page 7. The
publisher leaves before the cold request at one virtual second.

| Case | What to look for |
| --- | --- |
| `surviving_anchor` | Both reach a non-holder. Only exchange learns the branch's address and verifies page 7. |
| `replacement` | Both original contacts are gone. At 91 seconds an independent contact restores the same citation. At 181 and 271 seconds, try page 8 with saved contacts alone, first while the branch sleeps and then after it wakes. At 361 seconds page 7 is retained: no search, refresh or upload. |
| `no_hints`, `outbound_only` | No introductions, or an old address for a branch now behind a router that blocks inbound calls. The reader is also outbound-only. No relay is modeled. |
| `biased_cycle` | The anchor suggests the departed publisher and a peer that points back. The first call to that peer loses its reply. A surviving copy outside the cycle is not discoverable. |
| `no_holder`, `missing_page`, `not_listed` | An empty store, a listed page 7 with unavailable bytes, and page 9 absent from a verified book are different outcomes. |
| `corrupt_root`, `corrupt_page`, `invalid_links` | Reject altered bytes at the indicated hop. A root with the correct hash but missing required links also fails to establish a join. |
| `denied` | In the private pool, the simulated channel has no admission proof. No contacts, CID probes or objects follow. |

## Raw report for paired analysis

In `bootstrap_experiment` JSON (schema 1), pair by profile, case, seed
and visit. `direct` and `tor` use the respective `broadband` profiles.
`dual` tests a private reader on the mixed profile's Tor-only cohort
alongside live direct and other private endpoints, **not** transport
fallback. All pools use the same public-format fixture. Admission and
session proofs are doubles, not production authentication or a test of
content secrecy.

- `conditions` gives fixed budgets. `supplied` groups local hints by
  source: original link (1), independent introduction (2), and ineligible
  routes or pools (3). `search.sources` attributes accepted contacts and
  attempts to the original source, including descendants. Search charges
  reserve a full attempt even on failed dials; these are not wire bytes.
- `eligible_neighbor_ns`, `verified_root_ns` and `verified_page_ns` are
  separate offsets from `start_ns`. `null` means not reached; zero can
  mean local verification. `verified_path` lists only checked objects.
  `page_sha256` covers the requested plaintext, including its newline.
- `events` includes zero-byte dials and retries. `route` is the attempted
  endpoint kind; `selected_path` is `sim` (direct), `tor`, or `null` before
  dispatch. `wire_bytes` counts requests and replies once at the sender.
  `control_bytes` and `control_messages` count nonempty frames for session
  checks, introductions and presence probes, excluding both directions
  of `GetObject`. Times are virtual, not wall-clock measurements.
