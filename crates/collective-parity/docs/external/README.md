# Running the parity checks

## Isolated TLS binding

```sh
cargo test --locked -p collective-parity --test scoped_tls
```

Can a reader recognize the intended server, and can that server tell a
named reader from an anonymous one? This test uses Transport Layer
Security (TLS) 1.3 over paired in-memory streams. It generates its own
trust root, certificate and separate signing keys for the two roles.
It needs no credentials, files, name lookups, sockets or running host.

The only application exchange is one fixed public test request and
reply after authentication. The test supplies the expected contact and
reader locally. It checks neither contact distribution nor a real HTTP
pool, private admission, Tor or Iroh. It changes no command or default.

**Human review required before merge.** Follow
[ADR 0022's review gate](../../../../docs/adrs/0022-peer-session-authentication.md#review-and-evidence-still-required)
and the [implementation map](../internal/README.md#isolated-tls-binding).
Record the reviewer, exact head commit, verdict and constraints in the
pull request. Recheck a changed head. Report only outcomes, never key
material, proofs or raw captures. Passing these checks or accepting
the ADR does not authorize a network trial.

## Verified filesystem reads

On Linux or macOS, run this from the repository root:

```sh
cargo test --locked -p collective-parity --test filesystem -- --nocapture
```

This runs under `./tools/check` too. It builds the workspace's debug
`collective` executable unless `COLLECTIVE_BIN` names one you built.
Use a debug build: only it accepts isolated control directories. The
test creates temporary public input files and two private control
directories, uses OS-assigned loopback ports and cleans up on exit.

The simulator (seed `1000`, direct broadband) and `collective serve`
independently build [town-history-v1](../../../collective-sim-cli/docs/external/filesystem-read.md#public-draft-snapshot).
The check compares the root content identifier (CID), ordered object
requests, listing, exact file bytes, cache usage and failure categories.

1. Corrupt the page 7 data reply. Both readers must reject it (CLI exit
   `6`) without emitting file bytes or caching the bad object. Retrying
   must fetch just that object.
2. Start a fresh reader. `join` and `ls town/town-history` fetch only
   the two directories. Opening page 7 fetches only its file and data
   objects, not page 8 or `atlas/`. Repeating returns the same 5,120
   bytes without a peer request.
3. Withdraw the publisher. The same reader can still open page 7.
   Page 8 is listed but unreachable (exit `4`), not an absent name.

`--nocapture` shows request and raw reply bytes separately from HTTP
framing. A disconnect shows the request reaching the observer, not the
departed publisher. Failures name the step and show differing requests,
counts or the first differing output byte. A negative test substitutes
a sibling CID and changes a byte to check that both discrepancies fail.
This checks behavior, not elapsed time, disk durability or live Tor.

## Single-object exchange

From the repository root:

```sh
cargo run --locked -p collective-parity
cargo test --locked -p collective-parity
```

The first command takes no arguments. It checks one public draft object
and reports its stored size and CID. The tests also cover corrupt replies,
disconnection and cancellation.

Both hosts run in one process with separate in-memory stores. Only the
publisher listens, on an OS-assigned loopback port. Nothing is saved to
disk. This is not a CLI service, a test of peer identity or a private
transport.
