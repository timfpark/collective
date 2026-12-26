# collective-http

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-runtime`, `collective-transport`

## Responsibility

`collective-http` serves bounded HTTP/1.1 peer requests on byte streams
supplied by a listener. It passes opaque bytes to a `PeerHandler`, not to
local administration or filesystem services. The listener, authentication,
client and bulk transfers are outside this server
([ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Serving peers and framing requests](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
