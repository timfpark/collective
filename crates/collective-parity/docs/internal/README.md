# Wiring and cleanup

## Filesystem comparison

- [Fixture and comparison](../../tests/filesystem/main.rs): One bounded
  path-and-byte list feeds both publishers. Check the known root and
  derive the expected path by decoding directories and the file, not
  from the observed requests or the order of the snapshot batch.
- [Simulation](../../tests/filesystem/simulated.rs): Run the filesystem
  reader against `Host::fetch_object_bytes`. Check actual `GetObject`
  calls, transport counters and the reader's cache after each operation.
- [Processes](../../tests/filesystem/standalone.rs): Wait for review,
  the public link and the reader prompt, not sleeps. Reuse the joined
  reader across shell commands. Close stdin to leave, wait for `unserve`
  and the publisher's exit before offline reads. A deadline, kill-on-drop
  children and scoped temporary directories bound cleanup.
- [Relay](../../tests/filesystem/relay.rs): Change only the link's loopback
  port. Forward uncached requests through the real HTTP adapters. Count
  the reader hop once: subtract the host request and raw reply lengths
  from stream bytes to isolate HTTP headers and operation prefixes.
  On upstream loss, close the reader connection instead of inventing
  a peer response. Compare the attempted CID, not failed-dial byte counts.

## Single-object exchange

- [Harness](../../src/main.rs): Give each host its own clock, randomness,
  task group, router and store. Await the loopback bind before mapping the
  publisher's logical peer ID to the listening endpoint. Only the HTTP
  client and server carry the object between hosts.
- [Fault tests](../../src/tests.rs): Intercept the publisher's response
  before HTTP framing. Coordinate interruptions with the active handler,
  not elapsed time. Always release the reader's connection pool, join the
  serving task and stop both hosts.
