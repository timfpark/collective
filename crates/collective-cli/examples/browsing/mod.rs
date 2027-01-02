//! Version 1 handoff for the advisory personal-web companion. The controller
//! streams results; neither accumulated JSON nor a previous arm's RSS peak
//! belongs to a measured child.

mod measure;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod native;
mod plan;

use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use plan::Plan;

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn build(mode: &str) -> Result<Value> {
    let mut hash = Sha256::new();
    let mut binary = File::open(std::env::current_exe()?)?;
    let mut buffer = [0; 64 << 10];
    loop {
        let n = binary.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    let rustc = std::process::Command::new("rustc").arg("-Vv").output()?;
    if !rustc.status.success() {
        return Err("cannot identify the pinned Rust compiler".into());
    }
    Ok(json!({
        "command": format!("mount-trial {mode} PLAN OUTPUT"),
        "executable_sha256": format!("{:x}", hash.finalize()),
        "cargo_lock_sha256": digest(include_bytes!("../../../../Cargo.lock")),
        "toolchain_sha256": digest(include_bytes!("../../../../rust-toolchain.toml")),
        "rustc": String::from_utf8(rustc.stdout)?.trim(),
        "arch": std::env::consts::ARCH, "os": std::env::consts::OS,
        "debug_assertions": cfg!(debug_assertions),
    }))
}

pub fn run(args: &[OsString]) -> Result<()> {
    let [mode, path, rest @ ..] = args else {
        return Err("expected trial mode, plan and unused output path".into());
    };
    let path = Path::new(path);
    let (document, plan) = Plan::load(path)?;
    let mode = mode.to_str().ok_or("invalid trial mode")?;
    let check = mode == "--check-reader";
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if !check && rest.len() > 1 {
        return native::worker(&document, &plan, rest);
    }
    let [output] = rest else {
        return Err("expected trial mode, plan and unused output path".into());
    };
    let mut header = json!({
        "schema_version": 1, "kind": "mount_benchmark_raw",
        "mode": if check { "reader_check" } else { "native" },
        "build": build(mode)?, "plan": document, "machine": null, "operator": null,
        "stop": null, "veto": false,
    });
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(output)?;
    file.write_all(b"{\"arms\":[")?;
    let mut count = 0;
    let mut record = |mut row: Value, pair: u64| -> Result<bool> {
        row["pair"] = json!(pair);
        if count != 0 {
            file.write_all(b",")?;
        }
        file.write_all(&serde_json::to_vec(&row)?)?;
        count += 1;
        Ok(row["failed"] == false && row["cleaned"] == true)
    };
    let result = if check {
        (|| -> Result<()> {
            for index in 0..plan.visits.len() {
                if !record(measure::arm(&plan, index, false)?, 0)? {
                    return Err("reader answer or cleanup failed".into());
                }
            }
            Ok(())
        })()
    } else {
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            native::collect(path, &plan, &mut header, record)
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            Err("pending human verification: approved Ubuntu 24.04 x86-64 desktop required".into())
        }
    };
    if let Err(error) = &result {
        header["stop"] = json!(error.to_string());
    }
    file.write_all(b"],")?;
    file.write_all(&serde_json::to_vec(&header)?[1..])?;
    file.sync_all()?;
    result?;
    eprintln!(
        "Recorded {count} arms. Use mount-benchmark score; no native inference from reader checks."
    );
    Ok(())
}
