# Does compression still help a private folder?

**Experiment only.** [DPC-5](../../../../docs/adrs/0036-private-saves-and-adaptive-compression.md#costs-and-vetoes)
measures synthetic saves, reads and complete copies, not a deployable
profile. `security_review.status = "missing"` and `recommendation = "blocked"`.
The durable shortlist is empty. Orion's experimental CTX implementation
lacks an independent audit. Neither complete recipient profile has
established anonymity. Human review must cover their composition, key
handling, private compression policy and observable metadata. Timings
and negative tests cannot supply it.

## Full and build-host evidence for DPC-6

[ADR 0040](../../../../docs/adrs/0040-provisional-algorithm-selection.md)
prioritizes adaptive Brotli compression, CTX encryption and HPKE with
ML-KEM-768 for key delivery. These are **testing priorities, not approval
for durable use**. [Starting qualification (#639)](https://github.com/timfpark/collective/issues/639)
requires a new, human-approved ADR based on fresh evidence. No protected
run or independent review took place.

The [DPC-6a implementation check](./dpc-implementation-path.md) found
matching Brotli and recipient examples but no maintained second-language
CTX decoder. The [replacement screen](./dpc-implementation-path.md#draft-aegis-256-path)
proposes a separate trial. None of the CTX results below measures it.

### Isolated local measurements

**All 21 isolated local runs passed the resource gate.** The largest
peak was **522,485,760 B (498.28 MiB)** for `orion_ctx-mlkem768-1000-none`,
below 768 MiB.

**Earlier result:** The [original shared process](#original-full-and-shared-process-measurements)
exceeded the memory limit. Isolating each configuration extends the
resource check without replacing that result or the Full comparison.

Peak resident set size (RSS) in bytes, one release process per cell,
including temporary I/O. Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.5
arm64, local APFS, Rust 1.100.0. Each `resource_gate_passed` was `true`.

| Protection, initial readers | None | LZ4 | Brotli |
| --- | ---: | ---: | ---: |
| Public | 436,502,528 | 421,429,248 | 436,404,224 |
| ML-KEM, 1 | 429,277,184 | 425,689,088 | 428,294,144 |
| ML-KEM, 5 | 439,255,040 | 420,675,584 | 430,997,504 |
| ML-KEM, 1,000 | 522,485,760 | 466,321,408 | 466,239,488 |
| X-Wing, 1 | 439,664,640 | 423,444,480 | 426,278,912 |
| X-Wing, 5 | 449,691,648 | 432,078,848 | 421,232,640 |
| X-Wing, 1,000 | 473,235,456 | 471,810,048 | 474,988,544 |

Temporary I/O raised the high-water mark in every process. The largest
peak before I/O was 384,532,480 B, in the same arm. These are process
peaks, not allocations by a codec. The input fingerprints matched the
original run below. Each process measured its own content rather than
sharing timings across audiences. All 6,333 leaf encode/decode pairs
and 72 grant cases met their time limits. All 126 application opens
matched their expected answers.

Local rerun for #627 on base `2ccd921c3919da129a0c378c3c13a50bbd8c9f0e`.
Git tree for `crates/collective-sim-cli/src` and SHA-256 digests of the
executable and sorted report checksums:

```text
source   06848c27d82cb6be0b2ee9ba79e7cecc5b12b88a
release  8f2a2fb7b8cff0879ca019e66d9c8837e593a856d5e9336b1f00885d45c9e81d
reports  5edffe73cd2bb61db659ceacbd9aa369ff6c796e0defa6ece7b6c982292014e1
```

### Original Full and shared-process measurements

**The original local run failed the memory gate.** The single
process peaked at **958,529,536 B (914.125 MiB)** against 768 MiB.
`resource_gate_passed = false`. The first over-limit sample was during
temporary I/O. The high-water mark includes all preceding arms, so it
cannot identify an individual codec's allocation.

**Follow-up:** The [isolated rerun](#isolated-local-measurements) extends
the memory check to one process per configuration. Each passed on its own.

Full at `8a370b0fa5e725aa11b19cb505623b85631301ab`, release, 20 workers.
All 840 arm/network/seed results matched replay and the local archive
fingerprints. Each network had 420 runs, each with 115 supported requests,
two unavailable cold opens, one rejected corrupt reply and two retries
(one read, one edit). All 115 reopened offline after recovery. Retained
repeats sent zero bytes. No scope, extra-request, p95 or deadline veto.
The largest object was 1,208,321 B.

**Byte screen only.** Median percentage reductions, retained / cold
sender bytes. Direct and simulated Tor gave identical byte deltas,
tested separately, not pooled. Private rows include CTX and grants.

| Protection, initial readers | Blog LZ4 | Blog Brotli | Mixed LZ4 | Mixed Brotli |
| --- | ---: | ---: | ---: | ---: |
| Public | 91.92 / 78.73 | 92.28 / 79.03 | 28.95 / 33.64 | 31.40 / 36.48 |
| ML-KEM, 1 | 75.57 / 46.45 | 75.85 / 46.62 | 28.94 / 33.60 | 31.38 / 36.44 |
| ML-KEM, 5 | 50.23 / 21.01 | 50.42 / 21.09 | 28.90 / 33.49 | 31.34 / 36.32 |
| ML-KEM, 1,000 | 0.60 / 0.15 | 0.60 / 0.15 | 22.07 / 18.84 | 23.93 / 20.43 |
| X-Wing, 1 | 75.34 / 46.07 | 75.63 / 46.24 | 28.94 / 33.60 | 31.38 / 36.44 |
| X-Wing, 5 | 49.74 / 20.62 | 49.93 / 20.70 | 28.90 / 33.49 | 31.34 / 36.32 |
| X-Wing, 1,000 | 0.58 / 0.15 | 0.58 / 0.15 | 22.00 / 18.62 | 23.86 / 20.19 |

Both writers cleared both margins on mixed and on blogs through five
readers. Prefer `none` for the 1,000-reader blog and dense media (zero
savings). Across **all** checkpoints only Brotli through five readers
cleared both margins. Every passing endpoint had `n = 20`, two-sided
`p = 0.00000190735`. Network draws varied time, not these byte counts.
For example, ML-KEM-5 blog Brotli's paired 95% intervals were
[-56,996, -56,996] B retained and [-65,138, -65,138] B cold. They do
not measure uncertainty across different folders.

For Brotli with five ML-KEM readers, protection added 103,980 graph
bytes, 104,259 envelope bytes, 8,736 separate key bytes and 210 pin
bytes over public. The one-byte correction changed six objects (7,052 B),
reusing one. Undo added 7,047 B versus zero for public. Per useful byte
the complete workflow retained 0.906 B, sent 4.919 B and spent 0.906 B
of that traffic repairing the lost copy.

Cold journal, five requests public or six private. Virtual p95 to the
first verified MiB in ms, whole-read throughput in decimal MB/s and
p95 repair in seconds. Each cell is **direct / simulated Tor**.

| Arm | First MiB | MB/s | Repair |
| --- | ---: | ---: | ---: |
| Public none | 628 / 1,369 | 1.74 / 0.97 | 29.34 / 66.12 |
| Public Brotli | 113 / 855 | 11.82 / 1.85 | 28.02 / 64.81 |
| ML-KEM, 5, none | 653 / 1,648 | 1.71 / 0.88 | 29.66 / 68.90 |
| ML-KEM, 5, Brotli | 139 / 1,134 | 10.59 / 1.55 | 28.33 / 67.59 |
| X-Wing, 1,000, Brotli | 780 / 1,774 | 2.98 / 1.13 | 39.22 / 78.48 |

**Local, not virtual:** Apple M5 Max, 18 cores, 128 GiB, macOS 26.7.4
arm64, APFS, Rust 1.100.0. All 1,803 leaf encode/decode pairs and 72
grant cases met their CPU and applicable wall limits. Grant maxima:
62,289 us CPU and 63.451 ms wall. Median journal open CPU with ML-KEM-5
was 11.012 ms uncompressed and 2.640 ms Brotli. Median write / sync /
read wall times for those archives were 5.314 / 6.389 / 2.912 ms and
111.027 / 7.640 / 2.918 ms. Smaller objects did not guarantee faster I/O.

SHA-256 of the executable and reports (local timings are run-specific).
Input prefixes: personal web `2c4442308593`, mixed `a0dab3589643`,
extended `99c906facbdb`, direct `f2574ac3d27e`, Tor `b8a3115014ba`.

```text
release  367b47b516958868af0b33ade0fb651c19ff010363d0452a7e39a9ce19119f35
Full     145310e35f88cee6642a66bad1ccfa90f485c591f4fbd6754e6c97ad057eb08c
local    697ccee7adc7596711e6ba3b0027a47e085ea0905fb362555e23bc2f3381df04
```

## Reproduce the comparison

Use one release executable from the repository root. Full requires
committed, clean code and inputs. Keep the run directory temporary.
Use fewer workers on smaller machines. For local measurements only,
skip the `smoke` and `full` commands. Run one arm at a time on Linux
or macOS, substituting a short public description of the actual hardware.

```sh
cargo build --locked --release -p collective-sim-cli --features dpc-trial
sim=target/release/collective-sim-cli
d=$(mktemp -d "$TMPDIR/dpc5.XXXXXXXX")
"$sim" dpc-experiment smoke --run-dir "$d" --jobs 4
"$sim" dpc-experiment full --run-dir "$d" --jobs 4
for codec in none lz4 brotli; do
  for mode in public orion_ctx-mlkem768-1 orion_ctx-mlkem768-5 \
    orion_ctx-mlkem768-1000 orion_ctx-xwing-1 orion_ctx-xwing-5 orion_ctx-xwing-1000
  do
    arm="$mode-$codec"
    "$sim" dpc-experiment --local --arm "$arm" \
      --hardware 'CPU, RAM, OS, disk' --output "$d/$arm.json" || exit 1
  done
done
(cd "$d" && shasum -a 256 ./*.json | LC_ALL=C sort -k2 | shasum -a 256)
cargo test --locked --release -p collective-sim-cli --features dpc-trial \
  --bin collective-sim-cli --test sim_cli_e2e dpc -- --include-ignored
```

`--local` requires one exact `--arm` ID from the simulation matrix and a
new output path. Each report has one entry in `arms`, `policies` and
`temporary_io`. Match `arms[0].arm.id`, build, fixture and `storage_sha256`
before comparing with a simulation. A local run needs no simulation files.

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

`--local` measures resident content, grant creation and scanning, and
complete application opens. `process_peak_before_io_bytes` includes setup
and all that work. Release the inputs and archive before
[temporary file I/O](./filesystem-benchmark.md). Keep separate synthetic
write and readback buffers at the observed object sizes to check every
byte without timing buffer generation. No account store, draft bytes or
keys on disk.

One warmup, three checked repetitions, p95 is the maximum. The gate uses
`process_peak_rss_bytes` **after** I/O, not the difference between peaks.
Allow 768 MiB for the process, 1 ms plus 50 ms/MiB encode or 20 ms/MiB
decode CPU per leaf, 2 s wall and 1 s CPU per grant operation. Any excess
sets `resource_gate_passed` to `false` for that arm. No local timing
enters replay.

## Independent confirmation only

Do not run Holdout during development. From the frozen build use a
dedicated run directory, `dpc-experiment holdout --run-dir <dir>
--frozen-full <full/manifest.json> --extra-seeds <list>`. Require the
fresh Full replay to match byte for byte and ordinary scorecard gates
to pass. Keep `90000..=90019` separate from 20 disjoint, unpublished
maintainer-supplied seeds. As in [FSX-18](./filesystem-adaptive.md),
protected seed `s` draws data `2*s` and requests `2*s+1`. Neither run
authorizes a release.
