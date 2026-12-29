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
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        #[cfg(target_os = "macos")]
        build_macos_io();
        #[cfg(not(target_os = "macos"))]
        panic!("the macOS disk I/O bridge requires a macOS build host");
    }
}

#[cfg(target_os = "macos")]
fn build_macos_io() {
    use std::{env, path::PathBuf};

    let bridge = "src/telemetry/macos_io.rs";
    let source = "src/telemetry/macos_io.swift";
    println!("cargo::rerun-if-changed={bridge}");
    println!("cargo::rerun-if-changed={source}");
    println!("cargo::rerun-if-env-changed=DEVELOPER_DIR");
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    swift_bridge_build::parse_bridges([bridge]).write_all_concatenated(&out, "Bindings");

    let arch = match env::var("CARGO_CFG_TARGET_ARCH").unwrap().as_str() {
        "aarch64" => "arm64",
        "x86_64" => "x86_64",
        _ => panic!("unsupported macOS architecture"),
    };
    let swiftc = Command::new("xcrun")
        .args(["--find", "swiftc"])
        .output()
        .unwrap();
    assert!(
        swiftc.status.success(),
        "install the Xcode command line tools"
    );
    let swiftc = PathBuf::from(String::from_utf8(swiftc.stdout).unwrap().trim());
    let status = Command::new("xcrun")
        .args(["--sdk", "macosx", "swiftc"])
        .args([
            "-parse-as-library",
            "-emit-library",
            "-static",
            "-O",
            "-target",
        ])
        .arg(format!("{arch}-apple-macosx11.0"))
        .arg("-module-cache-path")
        .arg(out.join("modules"))
        .arg("-import-objc-header")
        .arg(out.join("SwiftBridgeCore.h"))
        .arg(out.join("SwiftBridgeCore.swift"))
        .arg(out.join("Bindings/Bindings.swift"))
        .arg(source)
        .arg("-o")
        .arg(out.join("libcollective_trial_io.a"))
        .status()
        .expect("run swiftc for the macOS disk I/O bridge");
    assert!(
        status.success(),
        "building the macOS disk I/O bridge failed"
    );

    let runtime = swiftc
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("lib/swift/macosx");
    println!("cargo::rustc-link-search=native={}", out.display());
    println!("cargo::rustc-link-search=native={}", runtime.display());
    println!("cargo::rustc-link-search=native=/usr/lib/swift");
    println!("cargo::rustc-link-lib=static=collective_trial_io");
}
