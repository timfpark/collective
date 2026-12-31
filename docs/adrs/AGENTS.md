# Writing architecture decision records

Follow the [documentation guidance](../AGENTS.md) and the conventions in
the [shared ADR index](./README.md). Record one consequential decision per
ADR. Keep unresolved choices in the GitHub backlog alongside the work they
block.

## Adding a record

1. Check the index for related decisions. Use the next four-digit number
   across all subsystems and name the file `NNNN-short-slug.md`. ADR numbers
   are independent of backlog numbers.
2. Include the affected subsystems in the YAML `subsystems` list. Start the
   body with `## Decision summary` and state the rule a contributor should
   follow, its scope, and any exceptions. Include a `Status` line.
3. Explain the problem and constraints, the alternatives considered, why
   this choice won, and the costs or limitations it introduces. Call out
   compatibility or migration consequences where relevant.
4. Add a linked row to the [index](./README.md) with the ADR number, title,
   subsystems, summary, and status. Check that the subsystems match the
   frontmatter and the summary makes sense on its own.

## Amending a decision

In each amended record, put the entire `Status` paragraph immediately after
`## Decision summary`, before the original rule. Move it rather than copying
it. Preserve the original scope, rationale, dates, and earlier links.

Link the records in both directions:

- On the new record's `Status` line, add `amends [ADR NNNN](./NNNN-slug.md)`
  for each earlier record it changes.
- On each earlier record's `Status` line, add
  `amended YYYY-MM-DD by [ADR NNNN](./NNNN-slug.md)` pointing to the new record.

Use the actual date, numbers, and filenames. In the index, note `amends NNNN`
in the new record's `Summary` and `amended by NNNN` in each earlier record's
`Summary`. Keep the `Status` column exactly `Accepted` so
`fabrica render-prompt` continues to include amended records.
