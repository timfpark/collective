# Running the parity checks

## Public collection v1

Run the [offline checks](../../../../spec/README.md#check-public-collection-v1)
to compare exact policy, signature and head bytes and check public
updates. The [synthetic examples](../../../../spec/vectors/public-collection-v1/README.md)
use no live account, peer, clock or user keys. They exercise the
library, not publication or delivery.

## Loopback binding candidate

Run `cargo test --locked --offline -p collective-parity --test candidate_loopback_v1`
and the [independent Node.js checks](../../../../spec/README.md#check-the-loopback-binding-candidate)
on the same public examples. These compare bytes and decisions without
opening a TLS connection. Neither this unqualified proposal nor the
separate test bindings below authorize a listener or #556.

## Protected storage and crash recovery

Run `cargo test --locked -p collective-parity --test storage_parity` for
the small regression. Use the [storage acceptance runbook](./storage-parity.md)
for the two-owner race, child exits, record damage and pre-cleanup disk
scans. Only the opt-in example emits an acceptance report.
Measure [working-folder open and save preparation](./save-preparation.md)
separately on a disposable protected SQLite store.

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

This test uses RFC 9266 channel binding, not TLS Exported Authenticators.
See the [RFC 9261 discovery report](../../../../docs/direct-loopback-rfc9261-qualification.md).
Passing this test does not qualify [ADR 0047's exchange](../../../../docs/adrs/0047-loopback-key-separation.md#one-exchange-before-http)
or its checks before signing and before HTTP.

**Human review required before merge.** Follow
[ADR 0022's review gate](../../../../docs/adrs/0022-peer-session-authentication.md#review-and-evidence-still-required)
and the [implementation map](../internal/README.md#isolated-tls-binding).
Record the reviewer, exact head commit, verdict and constraints in the
pull request. Recheck a changed head. Report only outcomes, never key
material, proofs or raw captures. Passing these checks or accepting
the ADR does not authorize a network trial.

## Scoped TLS and HTTP on loopback

Can a reader reuse a verified connection, then follow the same library
to a new address without trusting the old connection? `scoped_loopback`
runs the binding above through the real TCP dialer, listener and HTTP/1.1
pool. It uses only OS-assigned ports on `127.0.0.1`, temporary identities
and fixed public test bytes. No name lookup, external connection, draft
object, preview link or `collective` process is involved.

For review, start with a clean checkout and cached dependencies. Record
the commit, each step's counts and the test verdicts together:

```sh
test -z "$(git status --porcelain)" &&
  git rev-parse --verify HEAD &&
  cargo test --locked --offline -p collective-parity \
    --test scoped_tls --test scoped_loopback -- --nocapture --test-threads=1
```

Counts are changes since the previous check on that endpoint. Bytes
include HTTP framing, not TLS or proof traffic. Each successful read
checks the caller at dispatch and the exact reply at the reader.

| Step | New TCP connections | HTTP and handler |
| --- | --- | --- |
| First read, move or new revision at the same address | One each | One dispatch per read |
| Same session or unaffected reader | None | One dispatch per read |
| Wrong key, stale proof, replay or move during setup | One each | No write attempt, bytes or dispatch |
| Wrong scope or role, old route, withdrawal or expiry | None | No write attempt, bytes or dispatch |

**Before [#234](https://github.com/timfpark/collective/issues/234)** a
human must review the passing evidence and shared binding for that exact
revision. Record the reviewer, verdict and constraints in the pull request.
Recheck a changed head. Never include keys, proofs or captures.
[The separate lab hold](../../../../docs/adrs/0022-peer-session-authentication.md#review-and-evidence-still-required)
remains in force: a local pass does not authorize off-machine testing.

## Two-process direct TLS rehearsal

On macOS or Linux with cached dependencies, run:

```sh
cargo run --locked --offline -p collective-parity --example r1 -- dry-run
```

The [R1 operator runbook](./r1.md) covers `responder` and `reader` on
**one computer**. `dry-run` and `start-loopback` can only release that
rehearsal. The no-argument draft exchange below is not an R1 test.

**Stop at loopback in development and CI.** The separate
[LAN checklist and commands](./r1.md#private-lan-plan-for-234-blocked)
cover `lan-responder` on macOS, `lan-reader` on Linux, `lan-preflight`,
both manual releases and local `stop`. Never reuse a rehearsal permission.
[Review the exact head and evidence](./r1.md#human-merge-gate) before
merge. Even after merge, [#234](https://github.com/timfpark/collective/issues/234)
remains blocked pending separate human authorization.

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
3. Withdraw the publisher. The same reader can still open page 7 and
   prove `absent.txt` is missing (exit `3`) without a request. Page 8 is
   listed but unreachable (exit `4`), not an absent name.

`--nocapture` shows request and raw reply bytes separately from HTTP
framing. A disconnect shows the request reaching the observer, not the
departed publisher. Failures name the step and show differing requests,
counts or the first differing output byte. Negative checks substitute
a sibling CID, change a byte and add a request to a cached read.
This checks behavior, not elapsed time, disk durability or live Tor.

The same target includes a separate
[membership trial](../../../collective-fs/docs/external/README.md#temporary-snapshot-membership)
test. It compares root verification, cold and warm reads and resource
counts in simulation and against a confirmed loopback share. Leaving
the trial reader must not withdraw that share. This test does not change
the preview's eight-reader limit or qualify higher limits.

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
