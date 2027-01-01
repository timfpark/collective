//! Non-shipping ADR 0042 synthetic snapshot trial. Not a `collective` command.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod browsing;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if matches!(
        args.first().and_then(|s| s.to_str()),
        Some("--check-reader" | "--run-approved-benchmark")
    ) {
        return browsing::run(&args);
    }
    interactive(args)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn interactive(args: Vec<std::ffi::OsString>) -> Result<(), Box<dyn std::error::Error>> {
    let limits = trial::options(args.into_iter())?;
    let (web, photos, replacement) = trial::fixtures()?;
    collective_mount::run(web, photos, replacement, limits)?;
    Ok(())
}

#[cfg(all(
    any(target_os = "linux", target_os = "macos"),
    not(all(target_os = "linux", target_arch = "x86_64"))
))]
fn interactive(_: Vec<std::ffi::OsString>) -> Result<(), Box<dyn std::error::Error>> {
    Err("Unsupported: this trial requires an approved Ubuntu 24.04 x86-64 desktop.".into())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() -> Result<(), &'static str> {
    Err("Unsupported: this trial requires an approved Ubuntu 24.04 x86-64 desktop.")
}

#[cfg(any(
    all(target_os = "linux", target_arch = "x86_64"),
    all(test, any(target_os = "linux", target_os = "macos"))
))]
mod trial {
    use std::collections::BTreeSet;
    use std::ffi::OsString;

    use collective_fs::draft::file::MAX_DATA_BYTES;
    use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
    use collective_mount::{Limits, Snapshot};
    use collective_object::FormatPolicy;

    const REFUSED: &str =
        "Expected --run-approved-trial and only documented trial limits. No mount.";

    pub fn options(args: impl Iterator<Item = OsString>) -> Result<Limits, &'static str> {
        let mut limits = Limits::default();
        let mut seen = BTreeSet::new();
        for arg in args {
            let text = arg.to_str().ok_or(REFUSED)?;
            let (key, value) = text
                .split_once('=')
                .map_or((text, None), |(k, v)| (k, Some(v)));
            let key = if key == "--local-only" {
                "--offline"
            } else {
                key
            };
            if !seen.insert(key.to_owned()) {
                return Err(REFUSED);
            }
            let amount = |max| {
                value
                    .and_then(|v| v.parse::<u32>().ok())
                    .filter(|v| (1..=max).contains(v))
                    .ok_or(REFUSED)
            };
            match (key, value) {
                ("--run-approved-trial", None) => {}
                ("--offline", None) => limits.offline = true,
                ("--cold", None) => limits.cold = true,
                ("--no-read-ahead", None) => limits.read_ahead = false,
                ("--concurrency", _) => {
                    limits.concurrency = amount(limits.concurrency as u32)? as usize
                }
                ("--requests", _) => {
                    limits.requests_per_second = amount(limits.requests_per_second)?;
                    limits.source_requests_per_second = limits
                        .source_requests_per_second
                        .min(limits.requests_per_second);
                }
                ("--wire-mib", _) => {
                    limits.wire_bytes_per_second =
                        (amount((limits.wire_bytes_per_second >> 20) as u32)? as usize) << 20
                }
                ("--prefetch-mib", _) => {
                    limits.prefetch_bytes_per_second =
                        (amount((limits.prefetch_bytes_per_second >> 20) as u32)? as usize) << 20
                }
                _ => return Err(REFUSED),
            }
        }
        if !seen.contains("--run-approved-trial") {
            return Err(REFUSED);
        }
        Ok(limits)
    }

    fn snapshot(entries: &[SnapshotEntry<'_>]) -> Result<Snapshot, Box<dyn std::error::Error>> {
        let limits = SnapshotLimits {
            max_entries: 257,
            max_content_bytes: 16 << 20,
        };
        Ok(Snapshot::verify(build_snapshot(
            entries,
            limits,
            FormatPolicy::AllowDraft,
        )?)?)
    }

    fn web(post: &[u8], first: u8) -> Result<Snapshot, Box<dyn std::error::Error>> {
        use SnapshotEntry::File;
        let mut track = vec![first; MAX_DATA_BYTES];
        track.extend_from_slice(&[b'!'; 17]);
        snapshot(&[
            File {
                path: "blog/posts/hello-world.html",
                bytes: post,
            },
            File {
                path: "blog/empty.txt",
                bytes: b"",
            },
            File {
                path: "music/track.flac",
                bytes: &track,
            },
            File {
                path: "photos/index.txt",
                bytes: b"From web\n",
            },
        ])
    }

    pub fn fixtures() -> Result<(Snapshot, Snapshot, Snapshot), Box<dyn std::error::Error>> {
        let photos: Vec<_> = (0..=255u8)
            .map(|i| {
                (
                    format!("coast/photo-{i:03}.jpg"),
                    vec![i; (16 << 10) << (i % 4)],
                )
            })
            .collect();
        let entries: Vec<_> = photos
            .iter()
            .map(|(path, bytes)| SnapshotEntry::File { path, bytes })
            .collect();
        Ok((
            web(b"Hello\n", b'A')?,
            snapshot(&entries)?,
            web(b"Updated\n", b'B')?,
        ))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use collective_host::GetObjectRequest;
        use collective_mount::{Operation, ROOT, Reply, View};

        #[test]
        fn run_authority_cannot_be_inferred_from_a_build_or_a_path() {
            let parse = |args: &[&str]| options(args.iter().map(OsString::from));
            let run = "--run-approved-trial";
            for args in [
                &[][..],
                &["--offline"],
                &[run, "/somewhere"],
                &[run, "--allow-other"],
                &[run, "--offline", "--local-only"],
                &[run, "--concurrency=3"],
                &[run, "--requests=0"],
                &[run, "--wire-mib=17"],
                &[run, "--prefetch-mib=13"],
            ] {
                assert!(parse(args).is_err());
            }
            let limits = parse(&[
                run,
                "--local-only",
                "--no-read-ahead",
                "--requests=3",
                "--concurrency=1",
            ])
            .unwrap();
            assert!(limits.offline && !limits.read_ahead);
            assert_eq!(limits.concurrency, 1);
            assert_eq!(limits.requests_per_second, 3);
            assert_eq!(limits.source_requests_per_second, 3);
        }

        #[test]
        fn cold_trial_uses_the_host_get_object_cost_and_never_reads_siblings() {
            let (web, photos, next) = fixtures().unwrap();
            assert_ne!(web.root(), next.root());
            let cost = GetObjectRequest::new(web.root().clone()).encode().len();
            let view = View::new(
                7,
                vec![("web", web), ("photos", photos)],
                Limits {
                    cold: true,
                    ..Limits::default()
                },
            )
            .unwrap();
            let op = Operation::Lookup {
                parent: ROOT,
                name: b"web",
            };
            assert!(matches!(
                view.dispatch(7, 1, op, |r| r),
                Ok(Reply::Attributes(_))
            ));
            let status = view.status();
            assert_eq!(status.counters.request_bytes, cost as u64);
            assert_eq!(status.counters.reply_bytes, status.cache_bytes as u64);
            assert_eq!(status.counters.source_requests, 1);
        }
    }
}
