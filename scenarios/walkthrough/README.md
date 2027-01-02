# Count actions in the public preview

The [standalone quickstart](../../crates/collective-cli/docs/external/README.md#four-step-quickstart)
takes **four visitor actions**: install a ready-to-run executable, copy
one public link, run `join`, then type `open town/page-07.txt` at the
same `reader>` prompt. No second terminal, listing or separate path
transfer is needed. With the files provided, the owner separately
installs, runs `serve` and confirms the share.

To compare overlapping pages, use the separate
[two-collection visit](#compare-two-collections). For timed visits, use
the [facilitator forms](./trials.md). The scripts below collect no human
observations.

## Run the installed preview

From the repository root on Linux or macOS with dependencies cached:

```sh
dir=$(mktemp -d "$TMPDIR/collective-visit.XXXXXX")
cargo run --offline --locked -q -p collective-sim-cli -- \
  product-evidence collect --suite pr_smoke --case public-preview-v1 \
  --output "$dir/visit.json"
```

This runs the [process tests](../../crates/collective-cli/tests/walkthrough.rs)
with a copy of the workspace's debug `collective` executable in each
fresh home. The publisher gets only the two synthetic `town-v1` files.
Each home has a separate control directory. No existing installation,
session, key service or external peer is needed. **Clean-machine
qualification is pending**: these directories share one OS account.

- The first visit uses the publisher's link unchanged. Count through
  the first verified page, not the later inspections or cleanup. A
  separate one-shot visit counts the path as a second transferred value:
  install, copy link, copy path, `open`.
- The other tasks count their own commands, including probes. Check help,
  listing, rejected corrupt bytes and a cached read after disconnection.
  An unopened file needs one unsuccessful request (exit `4`). An absent
  name needs none (exit `3`). This is an outage, not an offline pin.
- Check that a foreground host outlives its clients. A separate owner
  declines, confirms, withdraws and stops. After a deliberate crash,
  check explicit recovery and fresh consent before sharing again.

The [advisory report](../../crates/collective-sim-cli/docs/external/reports.md#opt-in-product-evidence)
keeps the commands with the link replaced by `@public_link`, both actors'
counts, peer requests at each checkpoint (`null` means no checkpoint)
and `ci_scripted_duration_ms` per test. A failed visit retains attempted
actions but has no score. Collection exits nonzero on failed or missing
visits. Keep the file temporary. This does not run Stage 2, schedule
Holdout, qualify Stage 4 or measure human completion or time.

## Compare two collections

**New series: `two-collections-v1`.** Keep the six `public-preview-v1`
tasks above as the single-collection control. Do not compare the count
for this longer task with the four actions to a first page.

From the repository root on Linux or macOS with dependencies cached:

```sh
dir=$(mktemp -d "$TMPDIR/collective-navigation.XXXXXX")
cargo run --offline --locked -q -p collective-sim-cli -- \
  product-evidence collect --suite pr_smoke --case two-collections-v1 \
  --output "$dir/navigation.json"
```

This runs four [installed visits](../../crates/collective-cli/tests/walkthrough.rs)
in fresh directories on one account. Each starts two public loopback
publishers. The visitor separately confirms `notices`. These are the
expected action counts for the **entire script**, not minimums or floors:

| Visit | Foreground host: visitor / owners | Standalone prompt: visitor / owners |
| --- | --- | --- |
| Compare pages and leave `town` | 25 / 9 | 30 / 9 |
| Repeat with failures and recovery | 50 / 10 | 57 / 13 |

Count each install, transferred value, command (including help and
checks), and confirmation once. The visitor pays for starting the host
when used and for confirming `notices`. The owners' column combines
the two publishers' work, including the independent read of `notices`.
Exclude the supplied files, injected faults, wire probes and teardown.
The window closes after the independent read. Cleanup must still pass.

Both visits check the [four exact targets](./two-collections.json).
At `/town/archive`, `music/page-07.txt` is absent, not a request to the
music publisher. At `/town` it reads `Band` from the town root. Leaving
there returns the prompt to `/`, where the same path reads `Waltz`.
The shell always takes a qualified path. An attempt to reopen `town`
must fail, not return the surviving page. Only `notices` is fetchable
from the visitor, never the readers' cached objects.

The recovery visit interrupts the owner during a read, checks which
roles ended, and starts again with fresh consent. A file offered as a
third directory must fail without changing either join, slot or cache.
After corrupt bytes and loss of the town publisher, the incomplete file
is unavailable, not absent. Repeat the comparison from cache and leave
`town` from another shell while the prompt is inside it.

In the [advisory JSON](../../crates/collective-sim-cli/docs/external/reports.md#opt-in-product-evidence),
`walkthrough.navigation.by_step` separates each actor's work by
[task ID](./trials.md#two-collections). `setup`, `owner-loss`,
`failed-join` and `outage` identify extra scripted work. `failure_steps`,
`recovery_steps` and `wrong_root_steps` are **one-based positions** in
`walkthrough.commands`, including both actors. Recovery marks a check
or reset that lets the visit continue, not restoration of lost bytes.
The two `wrong_root_attempts` are deliberate refusal checks, not observed
user mistakes. Each `check` records calls to `town`, `music` and `notices`
separately. Alias listings, status, help and `cd /` must show three zeros.
`null` means no checkpoint, not a measured zero. A broken visit retains
attempted work but scores no value. Keep the file temporary.

## Replay without running the CLI

From the repository root on Linux or macOS with dependencies cached:

```sh
cargo run --offline --locked -q -p collective-cli \
  --example count_walkthrough -- scenarios/walkthrough/day1-public.json \
  scenarios/walkthrough/synthetic/day1-public-linux.json
```

This replays a [synthetic Linux trace](./synthetic/day1-public-linux.json)
against the [task](./day1-public.json). It does not install or run
`collective`, ask for input or contact a peer. The JSON report lists
each step's cost, `owner_actions: 3` and `install_to_first_page_steps: 4`.
The platform names the fixture, not the computer running the counter.

## Version 1 contract

Use [the schema](../../crates/collective-cli/tests/walkthrough/task/schema.rs)
and [the allowed actions](../../crates/collective-cli/tests/walkthrough/task/mod.rs)
with [ADR 0011's rubric](../../docs/adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md#anti-gaming-ci-rules)
and [the standalone reader rules](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md#visitor).
Limit each input to 64 KiB. Use sorted JSON keys. The trace binds
`walkthrough_manifest_sha256` to the exact task file bytes, including
whitespace. The report identifies the task and version, hash, platform
(`linux` or `macos`) and rubric (`adr-0008-v1`).

- Only `preview` can be counted **offline**. `real_machine` requires
  separate evidence such as the installed two-collection visits above.
  `future_unsupported` reserves a task without claiming a proposed
  command works. Neither accepts synthetic preview steps.
- `clean_account` means no executable, configuration, keys, host, cache
  or stored data. The owner uses a different account on the same machine.
  `remote_setup` may supply only the two `town-v1` files to the owner.
  It cannot run commands or prepare the visitor's account.
- Match every event in order by phase, unique step ID, actor and action.
  Use one exact argument list per command. `@public_link` stands for
  the owner's one confirmed artifact, never shell text. `join` stays
  open. Its prompt is not an extra action, but every command or required
  answer typed there counts once.
- Count each transferred value, even when several arrive together. Count
  each install, setup task, configuration edit, manual action, prompt
  response, command or file open once. `step_count` is a required
  cross-check, not the source of the count. Reject totals, unknown
  fields, missing work and hidden commands.
- Check the full root in the link and both standard-error receipts.
  Standard output must be empty for `join` and exactly `1890` plus one
  line feed for `open`. A declared absent name or integrity failure must
  emit no file bytes. Report the failure and attempted actions, with
  `install_to_first_page_steps: null`, never a shorter success.
- An `offline` phase requires a prior loopback join, disabled transports,
  closed connections and zero peer requests across all transports.
  The cached directory can prove a name absent. It cannot supply an
  unopened file or prove durable retention.

`ci_scripted_duration_ms` is separate from human time. This fixture has
no timed run. `human_completion_rate` and `human_ttfp_p50_s` are always
`null`. This is not a [qualification](../../docs/adrs/0034-qualifying-scorecard-dimensions.md#d8-ease-of-use)
or a new limit. Ease of use remains inactive. The
[Stage 2 scorecard](../../scorecard/README.md#status) is unchanged.
