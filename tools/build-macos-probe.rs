//! Build an opt-in Swift measurement shim without linking the two binaries.

pub fn build(bridge: &str, source: &str, library: &str) {
    use std::{env, path::PathBuf, process::Command};

    println!("cargo::rerun-if-changed=../../tools/build-macos-probe.rs");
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
    assert!(swiftc.status.success(), "need Xcode command line tools");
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
        .arg(out.join(format!("lib{library}.a")))
        .status()
        .expect("run swiftc for the macOS probe");
    assert!(status.success(), "building {library} failed");
    let runtime = swiftc
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("lib/swift/macosx");
    println!("cargo::rustc-link-search=native={}", out.display());
    println!("cargo::rustc-link-search=native={}", runtime.display());
    println!("cargo::rustc-link-search=native=/usr/lib/swift");
    println!("cargo::rustc-link-lib=static={library}");
}
