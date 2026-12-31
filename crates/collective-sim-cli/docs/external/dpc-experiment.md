# Does compression still help a private folder?

**Experiment only.** [DPC-5](../../../../docs/adrs/0036-private-saves-and-adaptive-compression.md#costs-and-vetoes)
measures synthetic saves, reads and complete copies, not a deployable
profile. `security_review.status = "missing"` and `recommendation = "blocked"`.
The durable shortlist is empty. Orion's experimental CTX implementation
lacks an independent audit. Neither complete recipient profile has
established anonymity. Human review must cover their composition, key
handling, private compression policy and observable metadata. Timings
and negative tests cannot supply it.

## Reproduce the comparison

Use one release executable from the repository root. Full requires
committed, clean code and inputs. Keep the run directory temporary.
Use fewer workers on smaller machines. Run the local command alone,
substituting a short public description of the actual hardware.

```sh
cargo build --locked --release -p collective-sim-cli --features dpc-trial
sim=target/release/collective-sim-cli
d=$(mktemp -d "$TMPDIR/dpc5.XXXXXXXX")
"$sim" dpc-experiment smoke --run-dir "$d" --jobs 4
"$sim" dpc-experiment full --run-dir "$d" --jobs 4
"$sim" dpc-experiment --local --hardware 'CPU, RAM, OS, disk' --output "$d/local.json"
cargo test --locked --release -p collective-sim-cli --features dpc-trial \
  --bin collective-sim-cli filesystem::corpus::dpc
```

Repeat a collection command to resume. `plan.json` fixes the build,
revision, profiles, ordered seeds, matrix and limits. Each file in
`smoke/` or `full/` records one arm, network and seed **once**, after
two fresh simulations give identical traces and observations.
`manifest.json` binds the complete slot hashes and summarizes the
comparisons by network. Changed inputs, damaged slots, missing sealed
results, lost pins or data, unexpected traffic, disclosure, downgrade,
wrong answers and replay drift fail the run. Exit zero means valid
measurements, not successful qualification. Check `vetoes`, `measurement`
and the separate `resource_gate_passed`.

## Rules fixed before Full

- Keep [personal web](./filesystem-experiment.md#personal-web) and
  [mixed](./compression-experiment.md) intact, including the oracle,
  alternate edits, undo, retained citations, playback windows, seeks,
  missing and corrupt responses and retry. Add a sibling note to the
  album snapshot, then insert one byte in a photo. Use flat directories,
  4 KiB inline files and fixed 1 MiB parts. Report 257 names and 257
  parts as unsupported, never as free reads.
- First leave compression off. Then use DPC-2 LZ4 and Brotli separately.
  Compare each public writer with public `none`; independently check
  uncompressed costs against public v1. Require identical public roots
  and every reachable byte across histories **within** a policy.
  Private writes use [Orion CTX](./content-encryption-experiment.md)
  with fresh synthetic keys and nonces along changed paths. Reuse
  unchanged objects, not a past ciphertext for an undo.
- Only single-source synthetic inline contents and data leaves qualify.
  Never compress directories, manifests, keys or envelopes. Include
  nonce and tag in the saving test. Check raw bytes against the content
  identifier (CID) first. Authenticate the envelope, links and codec
  before bounded expansion. No fallback or real secrets.
- Use [DPC-4 grants](./recipient-experiment.md) for **each** private
  citation: ML-KEM-768 or X-Wing, 1, 5 or 1,000 readers. Check every
  wrapped slot. Scan the entire envelope to open. Add one reader by
  rewrapping the same root. Give a different guest just the album.
  Check parent and sibling denial. Omit the added reader on the next
  edit. Check every old key against the changed objects. Old and reused
  bytes remain readable. Blind helpers can see links, sizes, reuse,
  headers, exact unpadded slot counts and request timing.
- Six broadband hosts have 128 MiB each. Host 0 saves offline, then
  1 and 2 pull in turn, following verified links up to four requests
  at a time. Drop the first prepend pull by 1. Allow 600 virtual seconds
  per import, 120 per edit and 165 after losing 0 and its disk. Require
  three distinct verified, flushed copies of all retained citations.
  A late finish still rejects the arm. Hosts 3 and 4 start each one-shot
  and browsing visit with empty object caches. Check retained repeats
  with zero traffic. After loss, restart 1 and repair onto empty 3.
  Restore its archive to fresh 5, restart and recheck every supported
  request offline with separate authority.
- Smoke seeds `1000..=1004` are diagnostic. On Full `10000..=10019`,
  compare **blog history** and **mixed** separately against `none`
  under the same protection. Require at least 5% median paired reduction
  in **both** retained and cold sender bytes, an improving paired 95%
  bootstrap interval excluding zero and two-sided Wilcoxon `p < 0.05`.
  No expansion on skipped dense media, extra requests or missed deadlines.
  Allow 5% plus 1 ms extra virtual p95 to first verified data and completion
  per operation, phase, seed and network. Keep direct and simulated Tor
  separate. Direct is a cost control, never permission for private routing.

## Read a slot

Under `payload.report`, `storage` counts each retained CID once, including
framing, child keys, nonces, tags, access records and pins. Charge
serialized reader credentials and cards once, separately from the blind
disk. The workload groups overlap; don't sum them. Compare changed objects
with the immediate parent and new retention with all earlier saves.
Divide edits by bytes replaced, inserted or removed. A rename has no
content denominator. Undefined rates and local-only timings are null.

`observation` uses [durable byte-nanoseconds](./storage-experiment.md)
for custody, plus the readers' cache occupancy. Compressed bodies count
actual frame bytes. Useful storage counts distinct path and file revisions,
not copies. [Wire](./traffic-experiment.md) charges both senders once,
including retries and failures. Card exchange is out of band. The cold
primary includes all one-shot attempts; failed reads earn no useful bytes.
Check first verified window and whole-file times separately.

`--local` measures resident content, grant creation and scanning, complete
application opens and [temporary file I/O](./filesystem-benchmark.md)
on independent buffers of the observed object sizes. No account store,
draft bytes or keys on disk. Match build, fixture and `storage_sha256`.
One warmup, three checked repetitions, p95 is the maximum. Allow 768 MiB
peak process resident memory, 1 ms plus 50 ms/MiB encode or 20 ms/MiB
decode CPU per leaf, 2 s wall and 1 s CPU per grant operation. A failed
limit vetoes the affected measurements. No local timing enters replay.

## Independent confirmation only

Do not run Holdout during development. From the frozen build use a
dedicated run directory, `dpc-experiment holdout --run-dir <dir>
--frozen-full <full/manifest.json> --extra-seeds <list>`. Require the
fresh Full replay to match byte for byte and ordinary scorecard gates
to pass. Keep `90000..=90019` separate from 20 disjoint, unpublished
maintainer-supplied seeds. As in [FSX-18](./filesystem-adaptive.md),
protected seed `s` draws data `2*s` and requests `2*s+1`. Neither run
authorizes a release.
