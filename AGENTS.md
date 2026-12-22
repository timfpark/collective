# Working on Collective

Start with the [project goals](./README.md). They describe intended outcomes,
not guarantees about the current implementation.

- Before changing a subsystem, consult the [decision index](./docs/adrs/README.md)
  and read the relevant decision summaries and amendments.
- For work under `docs/`, read [docs/AGENTS.md](./docs/AGENTS.md) before
  editing and follow the additional guidance for the directory you are in.
- Run [tools/check](./tools/check) to validate changes.

## Fabrica

Run the local check configured in `.fabrica/config.yml` before committing.
Leave changes to `merge.require_human_paths` for human review.
