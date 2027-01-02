# Recording an uncoached walkthrough

Can a person finish without help and explain what changed? Record one
study at a time. This offline check **does not run or authorize a study**.
It reads a form, not a recording, shell transcript or CI report. The
[installed preview](./README.md#run-the-installed-preview) still measures
actions, not people's time.

## Synthetic aggregate report

From the repository root, with dependencies cached:

```sh
cargo run --offline --locked -q -p collective-sim-cli -- \
  product-evidence trials --input \
  crates/collective-sim-cli/tests/sim_cli_e2e/synthetic-trials.json
```

**Synthetic only.** This [test fixture](../../crates/collective-sim-cli/tests/sim_cli_e2e/synthetic-trials.json)
models five starts on Linux. Neither its build nor its results are real.

| First page, 900 s cap | Aggregate |
| --- | --- |
| Unassisted | 3 of 5 (60%); one assisted finish and one timeout count as incomplete |
| Median time to first verified page | 240 s: rank 3 of `125, 180, 240, >900, >900` |
| Actions | 20: 5 installs, 5 link transfers, 6 join actions, 4 opens |
| Friction at `join` | 2 errors, 1 recovery, 1 help request, 1 intervention |
| Understanding: correct / incorrect / not asked | Source 4/1/0, consent 3/1/1, persistence 3/1/1, copy status 2/2/1 |

## Prepare a form

After separate human approval, generate a **blank** form with the
validator from the tested revision. Substitute the task name below:

```sh
cargo run --offline --locked -q -p collective-sim-cli -- \
  product-evidence trials --template day1-public-first-page-v1
```

Give each volunteer only the task goal, the
[published guide](../../crates/collective-cli/docs/external/README.md)
and the designated materials. Don't suggest commands. Agree on the
conditions before anyone starts. Use disposable public files only.

| Task and template name | What to observe |
| --- | --- |
| [#209](https://github.com/timfpark/collective/issues/209) [first read](./day1-public.json) `day1-public-first-page-v1` | On one machine, a separate owner shares `town` with `page-07.txt` (`1890` and a newline) and `archive/other.txt` (`unrelated`, no newline). Give the visitor one link. Time from starting installation through the first verified page at the standalone prompt. Check the exact five output bytes and both root receipts against the manifest. Stop timing before asking them to leave and explain a missing name versus an unavailable file. |
| [#432](https://github.com/timfpark/collective/issues/432) [two collections](./two-collections.json) `two-collections-v1` | Compare pages, leave just the town archive and show who can still read what. Use the [navigation rubric](#two-collections). |
| [#362](https://github.com/timfpark/collective/issues/362) [local editions](./local-editions.json) `local-editions-v1` | **Template only.** Wait for supported commands, a published guide and [offline recovery evidence](../../docs/adrs/0034-qualifying-scorecard-dimensions.md#existing-work-and-decisions). Save two versions offline without a stray note. Restart, read both without losing a pending edit, then share and withdraw only the correction. The validator refuses results for this reserved task. |

Use one file per task, arm, cap, platform (`linux` or `macos`) and build.
Leave `arm` null for the first page. Record `git_commit` (full clean
revision) and `executable_sha256` (the tested `collective`, **not** the
scoring tool), in lowercase hex. Check the exact file hashes in `protocol`
against the task and guide used, including whitespace. Never relabel old
observations after a guide change. Hashes identify inputs, not who ran
them. Keep `source: "human"` only for timed observations.

## Two collections

Use `product-evidence trials --template two-collections-v1` for #432.
Match the task, `adr-0008-v1` rubric, [manifest](./two-collections.json),
published guide, platform, revision and executable with the
[installed visits](./README.md#compare-two-collections). The manifest
lists full root identifiers and exact output bytes. Each short file
below ends in one newline. The only additional file is
`town/archive/notes.txt`: 1,048,577 ASCII `N` bytes, no newline.

Give two public links from separate publishers on this machine and a
separately confirmed `notices` share on the reader's account. Give the
goal in the table above, including finding the town band's page, **not**
the following facilitator key. Vary which prompt comes first. Record each
prompt and position separately as `alias_first`, `alias_second`,
`navigable_first` or `navigable_second`. Set a positive `cap_s` before
starting. Neither the scripted host nor its shell is an alias-only
human trial. Do not time this as a first page.

| Step ID | Required observation |
| --- | --- |
| `join-town` | The town link and verified town root agree. Count any participant setup here. |
| `join-music` | The second link verifies a distinct music root. Both names remain listed. |
| `open-town` | `town/page-07.txt` gives `1890` and the town receipt. |
| `open-music` | `music/page-07.txt` gives `Waltz` and the music receipt. |
| `find-band` | `town/music/page-07.txt` gives `Band` and the **town** receipt, not the music join. |
| `leave-town` | Only `town` closes. Leaving the active location returns to the list, not to `music`. |
| `check-music` | `music` still opens the same page against the same root. |
| `check-notices` | Show the same confirmed offer, not reader data. An independent reader still gets `9-12` from `notices/hours.txt` against the notices root. |

Check each file on stdout and its full verification receipt on stderr.
Count work against the goal being attempted, including each link transfer.
Use `wrong_root` **instead of** `error` for an action aimed at the wrong
snapshot, even if the application refuses it. This counts once as an
action, an error and a `wrong_root_attempts` entry. Record a correction
under that same goal. Don't enter the script's probes, injected failures
or another account's actions. Stop on a silent fallback to the wrong
snapshot; it is a product failure, not just a wrong turn.

Completion requires all eight outcomes. Score understanding separately:
ask which root supplied each page, who can fetch `notices`, and what
closing each terminal will stop. The standalone reader and share have
separate owners. Closing a host client stops neither; closing the host
stops both. No read donates space, saves an offline copy or proves that
another durable copy exists. These are predictions to elicit, not answers
to give volunteers.

## Record every start

Keep the UTF-8 JSON file private, outside the repository, at most 64 KiB.
Never enter names, persistent identifiers, timestamps, links, paths,
commands, free text or recordings. Count `attempts_started` independently.
Copy the blank trial once per start, numbering `trial_id` from 1 without
gaps. No retries as new participants. For no starts use `0` and `trials: []`.

1. Record `first_time` and `clean_account` separately. A newcomer has
   never used Collective. Start clean with no installation, configuration,
   keys, host, cache or saved data. Don't prepare the visitor's account.
2. Record observed `elapsed_s` in whole seconds from 1 through the cap.
   Stop at success, abandonment or the cap. Set `completed` only for the
   observed task endpoint, even if assisted. An unfinished trial at the cap
   is a timeout. Never infer times or completions from interim notes.
3. In each `steps` array count every participant action once, including
   extra setup, prompts, each transferred value, commands and retries.
   Use `action` for ordinary work, `error` for a wrong turn or `recovery`
   for an action correcting an earlier error at that step. Leave unvisited
   steps empty. Add `help_request` for each request and `intervention` for
   each hint or takeover. Neither tag adds an action. A request alone is
   not help. Exclude the owner's work and post-task questions.
4. Ask for explanations without prompting the answers. Mark `true` for
   correct, `false` for wrong or unsure, `null` only if not asked. Score
   these separately from completion:

| Topic | Ask | Listen for |
| --- | --- | --- |
| `source` | Which page did you read? | Correct snapshot, folder or edition, even with overlapping names. |
| `consent` | Who can fetch it? | Reading grants no share or donation. Only the approved snapshot is offered on this machine. |
| `persistence` | What survives leaving or closing each terminal? | Readers and shares have distinct owners. A temporary cache is not a saved edition. |
| `copy_status` | What proves another complete copy exists? | Neither verification, a local save nor offering a link confirms a durable second copy. |

## Read the result

Run the [same command](#synthetic-aggregate-report) with the private form
as `--input`. A nonzero exit means invalid input; correct the record,
don't drop attempts. Only the aggregate goes to stdout. Review it before
sharing. Never commit individual observations or feed this report to
`compare`, `record` or `history`.

Only an observed finish without intervention enters the numerator.
Divide by **all** starts. For [Day 1](../../docs/adrs/0011-user-walkthrough-and-day-1-day-2-workflows.md#pairing-with-milestone-human-usability-trials),
rank all incomplete or assisted attempts beyond 900 seconds, even an
early stop. Take rank `ceil(starts / 2)` from fastest to slowest. If
that rank is beyond the cap, `p50_outcome` is `censored` and the time
is `null`. With no starts both rate and time are `null`, not zero.

`eligible_for_review` requires at least five clean first-time human
attempts in the same Day-1 group. A returning participant or unclean
account makes the whole group ineligible; counts remain visible.
Eligibility is not a pass or a [baseline decision](../../docs/adrs/0044-defer-newcomer-trial-from-filesystem-gate.md).
All results are advisory. No study substitutes for another.
