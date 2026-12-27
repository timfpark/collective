# Wiring and cleanup

- [Harness](../../src/main.rs): Give each host its own clock, randomness,
  task group, router and store. Await the loopback bind before mapping the
  publisher's logical peer ID to the listening endpoint. Only the HTTP
  client and server carry the object between hosts.
- [Fault tests](../../src/tests.rs): Intercept the publisher's response
  before HTTP framing. Coordinate interruptions with the active handler,
  not elapsed time. Always release the reader's connection pool, join the
  serving task and stop both hosts.
