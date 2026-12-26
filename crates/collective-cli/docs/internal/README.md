# Inside `collective-cli`

The [entrypoint](../../src/main.rs) handles help and version before any
session setup. Keep these paths independent of storage, networking, host
discovery and the simulator. Reject unexpected arguments before writing
any result. Never echo rejected input, even in diagnostics.

The [process tests](../../tests/cli.rs) exercise the executable and check
exit codes and the two output streams separately. Follow
[ADR 0019](../../../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)
when adding commands.
