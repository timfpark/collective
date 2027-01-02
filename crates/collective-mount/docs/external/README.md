# Read a synthetic snapshot with ordinary Linux tools

**Native result: pending human verification.** No hardware run is
authorized by this guide, a build, a passing double or a merge. Follow
[ADR 0042](../../../../docs/adrs/0042-read-only-snapshot-mounts.md#native-prototype)
and stop for review if any prerequisite or check fails. For development
and automation use only the [driver-free checks](../internal/README.md#driver-free-checks).

This is a non-shipping Filesystem in Userspace (FUSE) example. It presents
two fixed public readers from memory. It accepts no input tree, mount
path, link, credentials or peers. It never starts a listener, contacts
the network, donates storage or writes a snapshot to disk. It is **not**
`collective mount`. Normal `join`, `leave` and `stop` do not control it.

## Two separate opt-ins

Require a consenting operator on an approved disposable Ubuntu 24.04 LTS
x86-64 desktop running Linux 6.8. Use an ordinary account with its own
`0700` runtime directory, no personal files, working folders or account
store and no other trial. Require existing `/dev/fuse` access, FUSE 3
user mounts, `fusermount3`, `findmnt`, GNU coreutils, Python 3, GNOME
Files and GNOME Text Editor. No installation, elevation, policy change,
driver substitution or privileged cache flush.

**Build only:** review the revision and the exact `fuser` 0.23.0 source
and [lockfile](../../../../Cargo.lock) first. Use the
[pinned toolchain](../../../../rust-toolchain.toml) and cached dependencies
in a clean checkout. Record the revision, tool and application versions,
machine, commands and executable digest.

```sh
git status --porcelain
git rev-parse HEAD
uname -rm
fusermount3 --version
findmnt --version
rustc -Vv
cargo build --locked --offline -p collective-cli --features mount-trial \
  --release --example mount-trial --target-dir target
sha256sum target/release/examples/mount-trial
```

**Run only after separate authorization:** in terminal A, start one
foreground owner. Nothing in a build or test invokes this command.

```sh
target/release/examples/mount-trial --run-approved-trial
```

Review the process and account IDs, new empty temporary directory under
`/run/user/<uid>`, aliases, full root content identifiers (CIDs), permitted
replacement, limits and lifetime. Record the directory's device and inode
with `stat -c '%d:%i'` before attachment. Other applications on this
account may retain copies, thumbnails or recent-file entries. Only `y`
attaches. Check that declining removes just the original empty directory.
On acceptance record the mount ID, path, flags and negotiated read-ahead.
Use `status` in A for the current bindings, costs and last reader error.

## Native checks still required

In terminal B set `view` to the **exact** printed path. Do not change
permissions or move it. Check `fuse.collective-trial`, ID, source name,
`user_id`, `ro,nodev,nosuid,noexec,default_permissions` and
`max_read=131072`. No `allow_other` or `allow_root`. Have an approved
second account try the same path: it must be denied.

```sh
findmnt -M "$view" -o ID,TARGET,FSTYPE,SOURCE,OPTIONS
ls -1p "$view"
ls -1 --color=never "$view/photos/coast"
post="$view/web/blog/posts/hello-world.html"
stat -c '%F %a %s' "$view/web" "$post"
cat "$post"
dd if="$post" bs=1 skip=1 count=3 status=none
```

Expect `photos/`, `web/`, then `photo-000.jpg` through `photo-255.jpg`.
A plain listing must not fetch any children. Expect directory mode `500`,
file mode `400`, a six-byte post `Hello` plus newline and `ell` from
`dd`. `web/photos/index.txt` belongs to `web`, not the other alias.
`web/blog/empty.txt` really is empty. The media names hold synthetic
bytes only. Check positioned reads, the short tail, end of file and
read-only memory mappings in B:

```sh
python3 -I -B - "$view/web/music/track.flac" <<'PY'
import errno, mmap, os, sys
path = sys.argv[1]
part = 1 << 20
expected = b"A" * part + b"!" * 17
with open(path, "rb") as f:
    assert f.read() == expected
    for at in (62043, part - 3, part, len(expected), len(expected) + 1):
        assert os.pread(f.fileno(), 64, at) == expected[at:at + 64]
    for sharing in (mmap.MAP_PRIVATE, mmap.MAP_SHARED):
        with mmap.mmap(f.fileno(), 0, sharing, mmap.PROT_READ) as m:
            assert m[:] == expected
    try:
        mmap.mmap(f.fileno(), 0, mmap.MAP_SHARED, mmap.PROT_WRITE)
    except OSError as e:
        assert e.errno in (errno.EACCES, errno.EROFS)
    else:
        raise AssertionError("writable shared mapping")
PY
```

On fresh, separately approved runs:

- Browse the album in GNOME Files and read the post as text in GNOME
  Text Editor without saving. Record metadata, thumbnail, indexing and
  attempted writes separately, including activity not seen by userspace.
  Verify refusal of write opens, create, truncate, delete, rename, links,
  execution, ownership, mode and extended attribute changes. No editing,
  media playback, Finder, Spotlight, Explorer, browser or WebDAV support.
- Keep the track open and mapped. Use `switch web` in A. Check that a
  new open sees `Updated` plus newline and track data `B` instead of `A`.
  The old handle and mapping still select the original. Check invalidation
  counts and a new page fault, not just the file contents. Use
  `rename photos album` and reopen the top directory. `leave web` must
  revoke both roots, including cached and mapped pages. Probe faults in
  a disposable child process: stale reads must fail, not return old bytes
  or zeroes. The album must still work.
- `unplug` disconnects the synthetic source. An uncached file must fail
  with `EHOSTUNREACH`, a proven miss with `ENOENT`. `resume` restores
  the same source. Use `pause` before fresh misses to interrupt a blocked
  caller, race `leave` and stop the owner. Check no late output or cache
  growth. The deadline is five seconds. Two requests can be active
  (one with `--concurrency=1`); excess work gets `EAGAIN`.
  Repeat with `--offline` (`--local-only`):
  only the joined roots start cached, and no miss may reach the source.

## Cleanup and recovery

Close files and mappings and leave the directory in every shell. In A,
`unmount` removes the view, not the joins. `stop`, terminal loss or Ctrl-C
ends the owner. Last leave also detaches. Require the receipt ID and path
to disappear from `findmnt` and the original empty directory to be gone.
Restart requires a fresh approval. Detach cannot recall copies.

Test a busy unmount and an approved owner crash separately. On `UNKNOWN`,
keep access closed, release applications and retry `unmount` in A. After
owner death the kernel may return `ENOTCONN`. Compare `findmnt` with the
recorded ID, type, source, path and user. **Only** for that exact stale
mount, as its owner, use `fusermount3 -u -- "$view"`. Verify absence,
then compare device, inode, ownership and emptiness before `rmdir` of
only the original directory. Never force, lazily detach or delete through
a mount. If uncertain, stop for human help. Socket cleanup is unrelated.

## Evidence for PW E4

This interactive fixture exercises the adapter, **not** the
[#527 paired experiment](../../../../docs/adrs/0042-read-only-snapshot-mounts.md#paired-browsing-experiment).
For that comparison follow the [benchmark runbook](../../../collective-sim-cli/docs/external/mount-benchmark.md).
The same example accepts a fixed simulator-issued plan with `--check-reader`
(no mount) or `--run-approved-benchmark` (separately authorized Linux
only). Every fresh attachment requires its own review and confirmation.
The following controls describe the interactive example; the paired
runner pins its settings and accepts no overrides.

- Capture `status` deltas per operation. `source_requests`, `request_bytes`
  and `reply_bytes` are **modeled wire cost**, including failed attempts,
  not network traffic. `delivered_bytes` includes kernel requests. Credit
  useful bytes only for complete caller-verified results. Check failed
  proofs, a corrupt second part and a dropped first attempt separately.
- `--cold` discards even the verified roots after join. Use a new mount
  per cold pair. Warm only the parent after listing. Require zero source
  requests on repeat. Compare sequential, prefix and scattered reads with
  and without `--no-read-ahead`. The kernel does not label speculation:
  all read misses count against the prefetch budget when enabled. Compare
  the additional requests and bytes, not just the charged upper bound.
  Lower the per-second limits with `--requests=N` (1–8192; also caps source
  fetches below the 1024/s default), `--wire-mib=N` (1–16) and
  `--prefetch-mib=N` (1–12).
- Record setup and teardown separately. Time lookup through caller
  delivery, first byte, windows, seeks, throughput, CPU, peak memory,
  cache evidence, background probes and failures. Report medians, p95,
  spread and amplification per workload. Separate source, reader,
  application and kernel memory. Keep native times apart from simulation.
  Retain only temporary reports. Reject stale or wrong data, failed
  isolation, writes, unexpected traffic, breached limits or residue.
  Incomplete evidence is inconclusive, not a scorecard or release gate pass.
