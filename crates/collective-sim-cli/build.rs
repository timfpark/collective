fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if cfg!(feature = "macos-cold-io")
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
    {
        #[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
        build_probe();
        #[cfg(not(target_os = "macos"))]
        panic!("the macOS cold-read probe requires a macOS build host");
    }
}

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
fn build_probe() {
    use std::{env, path::PathBuf, process::Command};

    let bridge = "src/filesystem/corpus/benchmark/cold/macos.rs";
    let source = "src/filesystem/corpus/benchmark/cold/macos.swift";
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
        .arg(out.join("libcollective_cold_io.a"))
        .status()
        .expect("run swiftc for the macOS cold-read probe");
    assert!(
        status.success(),
        "building the macOS cold-read probe failed"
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
    println!("cargo::rustc-link-lib=static=collective_cold_io");
}
