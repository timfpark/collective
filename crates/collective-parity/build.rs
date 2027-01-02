//! Attribute only clean builds to a revision. An archive or dirty build
//! can still run all the local checks, but cannot arm an R1 LAN role.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn main() {
    for path in ["../../Cargo.toml", "../../Cargo.lock", "../../crates"] {
        println!("cargo::rerun-if-changed={path}");
    }
    let branch = git(&["symbolic-ref", "-q", "HEAD"]);
    for name in ["HEAD", "index"].into_iter().chain(branch.as_deref()) {
        if let Some(path) = git(&["rev-parse", "--git-path", name]) {
            println!("cargo::rerun-if-changed={path}");
        }
    }
    let revision = git(&["rev-parse", "--verify", "HEAD"])
        .filter(|_| git(&["status", "--porcelain"]).as_deref() == Some(""));
    println!(
        "cargo::rustc-env=R1_REVISION={}",
        revision.as_deref().unwrap_or("unreviewable")
    );
}
