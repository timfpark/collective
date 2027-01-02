# collective-http

- **Kind:** `implementation`
- **Runtime:** `io`
- **Workspace dependencies:** `collective-runtime`, `collective-transport`;
  `collective-object` for tests only

## Responsibility

`collective-http` sends and serves bounded HTTP/1.1 peer requests and
opt-in bulk streams over supplied byte streams. The client pools connections
from a `StreamDialer`; the server passes opaque bytes to a `PeerHandler`.
With an injected session adapter, only the router's verified channel can
reuse its connection ([ADR 0022](../../docs/adrs/0022-peer-session-authentication.md)).
Bulk streaming is experimental and disabled at both ends by default.
The crate also supplies a plain TCP dialer and listener for the request-only,
same-machine public preview
([ADR 0019](../../docs/adrs/0019-cli-sessions-and-hosting-consent.md)).
Authentication, object verification and transfer scheduling stay outside this crate
([ADR 0006](../../docs/adrs/0006-transport-independent-service-interfaces.md),
[ADR 0007](../../docs/adrs/0007-workspace-layout-and-dependency-rules.md)).

- [Calling and serving peers](./docs/external/README.md)
- [Module layout and implementation invariants](./docs/internal/README.md)
