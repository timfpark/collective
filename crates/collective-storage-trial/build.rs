//! Identify the binary that actually ran, not the checkout or compiler
//! that happens to be on the path when someone later collects evidence.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let output = Command::new(std::env::var_os("RUSTC").unwrap())
        .arg("--version")
        .output()
        .expect("query the build compiler");
    assert!(output.status.success());
    let compiler = String::from_utf8(output.stdout).unwrap();
    println!(
        "cargo::rustc-env=TRIAL_RUSTC={}",
        compiler.split_whitespace().nth(1).unwrap()
    );
    println!(
        "cargo::rustc-env=TRIAL_PROFILE={}",
        std::env::var("PROFILE").unwrap()
    );
    // A source archive can build and analyze reports, but not attribute a
    // disk measurement to an unknown revision.
    if let Some(revision) = git(&["rev-parse", "--verify", "HEAD"]) {
        println!("cargo::rustc-env=TRIAL_REVISION={revision}");
        let branch = git(&["symbolic-ref", "-q", "HEAD"]);
        for name in std::iter::once("HEAD").chain(branch.as_deref()) {
            if let Some(path) = git(&["rev-parse", "--git-path", name]) {
                println!("cargo::rerun-if-changed={path}");
            }
        }
    }
}
