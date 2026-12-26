# Working in `collective-object`

Follow the [workspace guide](../AGENTS.md) and read the
[crate overview](./README.md). Start with the
[public interface](./docs/external/README.md) for callers or the
[internal guide](./docs/internal/README.md) for implementation changes.

Update the affected `docs/` breadcrumbs in the same PR as any interface
change. Keep detailed contracts in Rust `///` and `//!` comments in `src/`.
Update the crate README when its responsibility, classification, or workspace
dependencies change.
