# Running the exchange

From the repository root:

```sh
cargo run --locked -p collective-parity
cargo test --locked -p collective-parity
```

The first command checks one public draft object and reports its stored
size and content identifier (CID). It takes no arguments. The tests also
cover corrupt replies, disconnection and cancellation.

Both hosts run in one process with separate in-memory stores. Only the
publisher listens, on an OS-assigned loopback port. Nothing is saved to
disk. This is not a CLI service, a simulator comparison, a test of peer
identity or a private transport.
