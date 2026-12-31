# Count actions to the first verified page

The [standalone quickstart](../../crates/collective-cli/docs/external/README.md#four-step-quickstart)
takes **four visitor actions**: install a ready-to-run executable, copy
one public link, run `join`, then type `open town/page-07.txt` at the
same `reader>` prompt. No second terminal, listing or separate path
transfer is needed. With the files provided, the owner separately
installs, runs `serve` and confirms the share.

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

- Only `preview` can be counted. `real_machine` requires separate
  evidence. `future_unsupported` reserves a task without claiming a
  proposed command works. Neither accepts preview steps or yields a count.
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
