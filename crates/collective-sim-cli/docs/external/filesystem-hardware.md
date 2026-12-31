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
64-bit Raspberry Pi with local ext4. Identify the actual medium (e.g. SSD
or microSD) and interface. Set `TMPDIR` to an existing approved disposable
directory on that volume, outside the checkout. Never use personal files,
an account store, RAM disk, network mount, disk image or container.

- Build separately, one job at a time. Allow extra space and RAM for Cargo.
  For measurement use a Pi with at least 2 GiB RAM, preferably 4 GiB.
  The [earlier Mac peaks](../../../../scorecard/records/fsx-18/README.md#local-caveat-not-a-gate)
  reached 675 MB. The preflight requires **1,536 MiB available**, not just
  installed (Linux `MemAvailable`; Mac free plus inactive pages). This
  is an estimate, not a reservation. Stop on swapping or thermal throttling.
- Require **1 GiB free** before each layout. Approve up to **704 MiB of
  scratch writes per layout**, 2,112 MiB for all three, plus reports,
  filesystem overhead and possible device write amplification. The program
  checks the actual schedule including warmups and padding before writing.
  One anonymous file at a time, at most 10 MiB, with two roughly file-sized
  buffers. The 257-part capacity case does not write a 257 MiB file.
- Use an ordinary user. No peers, services or machine-wide cache changes.
  Never automate an elevated command, global flush, cache purge or reboot.
  Any machine-wide intervention needs separate operator approval. Otherwise
  stop or record unsupported. Do not substitute a timer for missing evidence.

## Build and dry run

From the repository root in a fresh shell on each device, replace `hardware`
with the actual public description. Record and compare the printed commits
before continuing. The optional Swift bridge uses Xcode command line tools
on Mac only. Resolve Git before changing `TMPDIR` so the Mac developer tools
do not cache their lookup in the scratch directory.

```sh
set -eu
umask 077
hardware='CPU model and cores, RAM, OS version, medium, interface, filesystem'
test -d "$TMPDIR"
if [ "$(uname -s)" = Darwin ]; then
  git_bin=$(xcrun --find git)
  export PATH="$(dirname "$git_bin"):$PATH"
  sw_vers -productVersion
fi
uname -mrs
test -z "$(git --no-pager status --porcelain)"
revision=$(git --no-pager rev-parse HEAD)
git --no-pager rev-parse HEAD
rustc -Vv
cargo -V
compiler=$(rustc --version)
cargo build --offline --locked --release -j 1 -p collective-sim-cli \
  --features macos-cold-io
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
invocation starts one release process. Ctrl-C stops the run. The OS
reclaims anonymous scratch on exit, including after an error. Reports
are published without overwriting files. Record any interruption or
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
Each attempt uses a fresh anonymous file of unrelated bytes. Only its
preparation write is padded to a whole system page. The two timed passes
read the original lengths in lookup order and verify every returned byte.

| Platform | File-local preparation | Independent process counter |
| --- | --- | --- |
| Mac/APFS | Enable `F_NOCACHE` before the aligned write, sync, then restore normal caching before reading. | `proc_pid_rusage` (`RUSAGE_INFO_V2`) `ri_diskio_bytesread` |
| Pi/Linux ext4 | Write, sync, then request `POSIX_FADV_DONTNEED` for this file only. | `/proc/self/io` `read_bytes`, **not** `rchar` |

Inspect all six `evidence` rows, warmup first. Require successful cache
control, `physical_bytes_after_read - physical_bytes_before` **exactly**
`expected_physical_bytes`, then **zero** additional bytes through
`physical_bytes_after_warm` on the same file. A new process, a successful
hint or a slow read alone proves nothing. Only `verified_storage_cold`
reports `cold_read` and `warm_control` timings. Missing controls or
counters mean `unavailable`; partial, extra, regressing or warm I/O is
`inconclusive`. Either withholds the whole timing series, even on exit 0.
Do not pool successful attempts. These counters establish storage-layer
reads, not cold controller caches, physical media latency, directory
eviction or durability.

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
