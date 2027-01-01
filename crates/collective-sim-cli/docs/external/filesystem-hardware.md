# FSX-19: compare a Mac and a Raspberry Pi

How much do smaller parts cost on a slow disk? In
[FSX-18](../../../../scorecard/records/fsx-18/README.md#costs-and-safety)
the adaptive layout needed **33** serial calls to read the original file
versus **12** for flat. Measure the application on resident objects, then
replay the verified access lengths with unrelated bytes on local storage.
Neither measurement is an end-to-end durable read.

This is preparation for [#218](https://github.com/timfpark/collective/issues/218),
not a layout vote. A maintainer must obtain genuine verified cold samples
on approved hardware before clearing the cold-storage requirement.
**A rehearsal, buffered results or merging this change cannot clear it.**
The [newcomer trial](https://github.com/timfpark/collective/issues/209)
is independent. No storage-engine comparison, mount or protected simulation
is needed.

## Before either run

Use the same clean Git commit, pinned Rust toolchain and cached dependencies
on both machines. Use a quiet, powered, 64-bit Mac with local APFS and a
Raspberry Pi with local ext4 (64-bit or 32-bit Linux userspace; record the
actual userspace and kernel architecture). Identify the actual medium (e.g. SSD
or microSD) and interface. Set `TMPDIR` to an existing approved disposable
directory on that volume, outside the checkout. Never use personal files,
an account store, RAM disk, network mount, disk image or container.

- Build separately, one job at a time. Allow extra space and RAM for Cargo.
  For measurement use a quiet Pi with at least 2 GiB RAM, preferably 4 GiB
  (4 GiB is recommended if compiling locally with Cargo). The
  [earlier Mac peaks](../../../../scorecard/records/fsx-18/README.md#local-caveat-not-a-gate)
  reached 675 MB (~643 MiB) for `flat` and 172 MB (~164 MiB) for `adaptive`.
  The preflight requires **1,024 MiB (1 GiB) available**, not just installed
  (Linux `MemAvailable`; Mac free plus inactive pages), leaving headroom for
  both measurement and the OS on a 2 GiB Pi. This is an estimate, not a
  reservation. Stop on swapping or thermal throttling.
- Require **1 GiB free** before each layout. Approve up to **704 MiB of
  scratch writes per layout**, 2,112 MiB for all three, plus reports,
  filesystem overhead and possible device write amplification. The program
  checks the actual schedule including warmups and per-slot page padding
  before writing. One anonymous file at a time, at most 12 MiB, with two
  roughly file-sized buffers. The 257-part capacity case does not write a
  257 MiB file.
- Use an ordinary user. No peers, services or machine-wide cache changes.
  Never automate an elevated command, global flush, cache purge or reboot.
  Any machine-wide intervention needs separate operator approval. Otherwise
  stop or record unsupported. Do not substitute a timer for missing evidence.

## Build and dry run

From the repository root in a fresh shell on each device, set `TMPDIR` to an
approved local directory outside the checkout and replace `hardware` with the
actual public description. Record and compare the printed commits before
continuing. `--features macos-cold-io` enables the optional Swift bridge using
Xcode command line tools on macOS only (Linux/Pi builds use `/proc/self/io`
and `posix_fadvise` without extra features). Resolve Git before changing
`TMPDIR` so the Mac developer tools do not cache their lookup in the scratch
directory.

```sh
set -eu
umask 077
hardware='CPU model and cores, RAM, OS version, medium, interface, filesystem'
: "${TMPDIR:?set TMPDIR to an approved existing local directory outside the checkout}"
test -d "$TMPDIR"
build_features=''
if [ "$(uname -s)" = Darwin ]; then
  git_bin=$(xcrun --find git)
  export PATH="$(dirname "$git_bin"):$PATH"
  sw_vers -productVersion
  build_features='--features macos-cold-io'
fi
uname -mrs
test -z "$(git --no-pager status --porcelain)"
revision=$(git --no-pager rev-parse HEAD)
git --no-pager rev-parse HEAD
rustc -Vv
cargo -V
compiler=$(rustc --version)
# shellcheck disable=SC2086
cargo build --offline --locked --release -j 1 -p collective-sim-cli \
  $build_features
sim=target/release/collective-sim-cli
work=$(mktemp -d "$TMPDIR/fsx19.XXXXXXXX")
bench() {
  TMPDIR="$work" "$sim" filesystem-benchmark --case combined \
    --hardware "$hardware" --rustc "$compiler" --repeats 5 "$@"
}
bench --fsx-19 dry-run --layout flat
```

Dry run checks resources, counter access and policy inputs. It prints
expected fingerprints, **not** measurements. It does not build the
fixture, write proxies or test eviction. Stop on any error or dirty
revision. If stopping here, `rmdir "$work"`.

## Measure once per layout

In the same shell, after approval, let the device cool after the build.
Use the same order, no concurrent work and no selective retries. Each
invocation starts one release process. Ctrl-C (`SIGINT`) or `SIGTERM`
stops the run cleanly, unwinding so temporary output files are removed
before exit, while the OS reclaims anonymous scratch files automatically.
Reports are published without overwriting files. Record any interruption or
failure; discard an incomplete set and use a new directory to start over.

```sh
for layout in flat ordered adaptive; do
  test "$(git --no-pager rev-parse HEAD)" = "$revision"
  test -z "$(git --no-pager status --porcelain)"
  bench --fsx-19 measure --layout "$layout" --output "$work/$layout.json"
done
```

`flat` is the fixed 1 MiB control, `ordered` is ordered/indexed and
`adaptive` is adaptive/adaptive. The [plan](../../src/filesystem/corpus/benchmark/fsx19.rs)
checks the FSX-18 Full policy hash, both link hashes and the `combined`
fixture (data 205, requests 285, Smoke seed labels 1000 through 1004).
No network runs. Within each policy, clean and equivalent incremental
histories must match **root CID and every reachable CID and byte**.
The history hash covers `layouts[].control.comparisons`, the control
hash the complete replayed `control`, using compact sorted JSON without
a newline. A difference stops the run. Flat's 257-name and 257-part
checkpoints are unsupported; their requests have `costs: null`. Never
report these or `unsupported_parent` edits as free.

## Which reads were cold?

Use the [benchmark report guide](./filesystem-benchmark.md#read-the-observations).
For each operation discard one checked warmup and keep all five samples
in order. Report minimum, middle sample **by value** and maximum. CPU is
user plus system time. Peak resident set size (RSS) includes earlier work.
Use total bytes divided by total elapsed time, not the mean of five rates.

| Work | Application measurement in `results` | Index into `disk_proxies` |
| --- | --- | --- |
| Fresh import | `checkpoints` id `original`, `fresh_build` | `reachable_objects_proxy` |
| Insert 64 bytes | id `insert`, `incremental_edit.measurement` | `incremental_edit.new_objects_proxy` |
| Root listing / file lookup | `requests[14]` / `[16]`, `costs.measurement` | `costs.lookup_proxy` |
| Random 64 KiB / sequential 8 MiB + 17 B | `requests[18]` / `[98]`, `costs.measurement` | `costs.lookup_proxy` |

**Application-cold** means a new reader per operation. The backing graph
is **resident** throughout; no application read measures storage. The
ordinary **buffered** proxies time contiguous synthetic writes, `sync_all`
and immediate readback separately. `original_input_io` reads generated
source contents. Neither establishes cold storage. Draft objects stay
in memory.

For the four read targets inspect `results.fsx19.probes[].storage`.
**Scope of cold probes:** all four probes target the `original` checkpoint
(where `adaptive` is still flat for both directory and manifest, differing
from `flat` in Gear 256 KiB chunking — 33 vs 12 lookups on the full scan).
The transitioned `names-257` and `parts-257` checkpoints remain resident and
buffered-only because `flat` cannot represent them.

**Cold access geometry (`page_aligned_interleaved_slots_no_readahead`):**
Each attempt creates a fresh anonymous file of unrelated bytes. Every lookup
in the verified sequence gets its own page-aligned slot (padded to a whole
system page) so no two lookups ever share a kernel VM page. Slots are laid
out in interleaved order in the file (odd lookup indices before even lookup
indices) and replayed in exact lookup order via positioned reads (`pread`),
so consecutive lookups jump across the file rather than streaming forward.
Sequential kernel readahead is disabled on the file descriptor after sync.
Both the cold pass and the immediate warm pass read the exact logical lookup
lengths and verify every returned byte.

| Platform | File-local preparation | Independent process counter |
| --- | --- | --- |
| Mac/APFS | Enable `F_NOCACHE` before the aligned write, sync, then restore normal caching (`F_NOCACHE=0`) and disable sequential readahead (`F_RDAHEAD=0`). | `proc_pid_rusage` (`RUSAGE_INFO_V2`) `ri_diskio_bytesread` |
| Pi/Linux ext4 | Write, sync, then request `POSIX_FADV_DONTNEED` and `POSIX_FADV_RANDOM` for this file only. | `/proc/self/io` `read_bytes`, **not** `rchar` |

Inspect all six `evidence` rows, warmup first. Require successful cache
control, at least `expected_physical_bytes` (the sum of page-aligned slot
sizes) and at most `max_physical_bytes` on the cold pass
(`cold_physical_bytes = physical_bytes_after_read - physical_bytes_before`,
with any process-wide metadata/page overhead recorded in
`extra_physical_bytes`), then **strictly zero** additional bytes through
`physical_bytes_after_warm` on the immediate warm repeat (`warm_physical_bytes
== 0`). Warmup (`evidence[0]`) is recorded for auditability, but a warmup-only
page fault does not disqualify five clean measured repetitions (`evidence[1..5]`).
A new process, a successful hint or a slow read alone proves nothing. Only
`verified_storage_cold` across all five measured repetitions reports
`cold_read` and `warm_control` timings. Missing controls or counters mean
`unavailable`; partial cold reads, regressing counters, excessive unrelated
I/O or any warm physical I/O in a measured repetition is `inconclusive`.
Either withholds the whole timing series, even on exit 0. Do not pool
successful attempts.

**Remaining limitations:** these probes use one anonymous file with
non-contiguous page-aligned slots rather than separate OS files/inodes.
Counters establish OS storage-layer reads, not cold SSD/microSD controller
caches, physical media seek latency, filesystem directory/inode eviction,
end-to-end object store framing or durability.

## Sanitized report for the maintainer

Attach the completed template and ordered evidence to
[#218](https://github.com/timfpark/collective/issues/218) after human
review. Keep raw JSON temporary. Remove paths, host and user names, serial
numbers and identifiers of actual devices. Use one table per machine.
Reject different commits, toolchains, fixture, simulator, policy or
profile hashes. Require one executable hash **within** each device.
Across devices match each layout's history, control, checkpoint roots,
reachable hashes and proxy `sizes_sha256` by operation. Never compare
roots across policies.

```text
Device A or B; approval, date; CPU/cores, architecture, RAM, OS/kernel:
Medium/interface, filesystem, free space, power/cooling, background load:
Git HEAD, preflight.code_revision, rustc, Cargo, lock/toolchain/binary hashes:
Build and measurement commands (replace paths); order; 1 warmup + 5 runs:
Fixture, seeds, simulator, link hashes, FSX-18 policy hash:
Per layout: policy ID, control/history hashes, identity and support checks,
process peak RSS (B), planned_write_bytes, failures and limitations:

Repeat per layout, operation and cache state:
Layout | operation/index | state | useful B or entries | accesses/proxy B
CPU us [1..5], min/p50/max | wall ns [1..5], min/p50/max | B/s or entries/s
Buffered proxy write / sync / read (separate series); sizes hash:
Cold method, counter, page size, expected B; warmup then five triples
(before, after read, after warm), control success, status and both series:

Within each device: layout differences, including full read vs range:
Same layout across devices: differences and confounders:
Separate simulation context only (no virtual + local time totals):
Missing or inconclusive evidence; cold requirement still open if missing:
```

After review remove only the disposable reports and empty directory:

```sh
rm -f "$work/flat.json" "$work/ordered.json" "$work/adaptive.json"
rmdir "$work"
```
