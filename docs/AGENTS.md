# Writing Collective documentation

Follow the [repository guidance](../AGENTS.md). For work under `docs/adrs/`,
including its index, read [adrs/AGENTS.md](./adrs/AGENTS.md) before editing.

- Write for someone who has not worked on Collective. Explain the problem in
  user terms and define specialized terms on first use.
- Distinguish goals, decisions, and implemented behavior. Describe how a
  subsystem works in its design documentation and link to the ADR that
  explains why it works that way.
- Put documentation in the right home:
  - `crates/<crate>/` (see [`crates/AGENTS.md`](../crates/AGENTS.md)) — slim
    crate metadata and top-level responsibility in `README.md`, short
    breadcrumbs in `docs/external/` (public interface) and `docs/internal/`
    (internal modules and invariants) linked from a static `AGENTS.md`, and
    detailed API documentation in Rust `///` and `//!` comments in `src/`.
  - [`docs/adrs/`](./adrs/README.md) — consequential architectural decisions,
    trade-offs, and amendments.
  - `docs/` — cross-crate design guides and user-facing documentation.
- Use relative links within the repository. Check links from the edited
  document and update any affected indexes when adding or moving files.
