# Writing Collective documentation

Follow the [repository guidance](../AGENTS.md). For work under `docs/adrs/`,
including its index, read [adrs/AGENTS.md](./adrs/AGENTS.md) before editing.

- Write for someone who has not worked on Collective. Explain the problem in
  user terms and define specialized terms on first use.
- Distinguish goals, decisions, and implemented behavior. Describe how a
  subsystem works in its design documentation and link to the ADR that
  explains why it works that way.
- Put documentation in the right home:
  - `crates/<crate>/README.md` (see [`crates/AGENTS.md`](../crates/AGENTS.md))
    — per-crate live responsibilities and public boundaries.
  - [`docs/adrs/`](./adrs/README.md) — consequential architectural decisions,
    trade-offs, and amendments.
  - `docs/` — cross-crate design guides and user-facing documentation.
- Use relative links within the repository. Check links from the edited
  document and update any affected indexes when adding or moving files.
