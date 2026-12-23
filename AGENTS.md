# Working on Collective

Start with the [project goals](./README.md). They describe intended outcomes,
not guarantees about the current implementation.

- Before changing a subsystem, consult the [decision index](./docs/adrs/README.md)
  and read the relevant decision summaries and amendments.
- For work under `docs/`, read [docs/AGENTS.md](./docs/AGENTS.md) before
  editing and follow the additional guidance for the directory you are in.
- Run [tools/check](./tools/check) to validate changes.

## Fabrica

Run `tools/check` (configured in `.fabrica/config.yml`) before committing.
Leave changes to `merge.require_human_paths` for human review.

### Execution mode

- **Fabrica-managed stages:** Follow the active stage prompt and output
  contract. Never push, open PRs, or mutate GitHub directly; the outer runner
  owns claims, PRs, and Backlog updates.
- **Interactive contributors and interactive agents:** Work on a feature branch
  and follow the Backlog protocol below when triaging or queuing issues.

### Backlog protocol (interactive only)

1. Locate the pinned Backlog Issue via the `fabrica:backlog` label (currently
   `#14`).
2. Before queuing a work item, confirm that a human has approved its scope,
   acceptance criteria, and priority. Only then remove `needs-triage` and
   queue it. Keep untriaged or follow-up work labeled `needs-triage` and
   out of the prioritized table.
3. Guard **every** Backlog Issue edit with the atomic
   `refs/fabrica/locks/backlog` lease using `fabrica backlog lock`:
   - Acquire with `fabrica backlog lock acquire --purpose groom --issue <n>`
     (or wrap a script with
     `fabrica backlog lock exec --purpose groom -- <cmd>`).
   - Re-read the Backlog Issue body under the lock.
   - Insert or patch only the intended rows in priority order using these
     columns. Leave `Owner` blank on newly queued rows so Issue Agents can
     claim them; preserve existing ownership when patching rows:

     | # | Work item | Subsystems | Owner | Outcome | Prerequisite |
     | --- | --- | --- | --- | --- | --- |
     | 42 | #42 Example title | docs | | Ready for implementation | None |

   - Run `fabrica backlog lock verify --sha "$lock_sha"` immediately before
     writing; abort without writing if verification fails.
   - Re-read the issue after writing to confirm the table is intact.
   - Always run `fabrica backlog lock release --sha "$lock_sha"` afterward
     (even on error).
4. If you added `#<prereq>` entries, run
   `fabrica backlog sync-dependencies --apply` to mirror them as native GitHub
   `blocked_by` links.
