fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        #[cfg(target_os = "macos")]
        build_keychain();
        #[cfg(not(target_os = "macos"))]
        panic!("the Data Protection Keychain bridge requires a macOS build host");
    }
}

#[cfg(target_os = "macos")]
fn build_keychain() {
    use std::{env, path::PathBuf, process::Command};

    let bridge = "src/keychain/native.rs";
    let sources = [
        "../../platform/macos/Keychain.swift",
        "../../platform/macos/Bridge.swift",
    ];
    println!("cargo::rerun-if-changed={bridge}");
    for source in sources {
        println!("cargo::rerun-if-changed={source}");
    }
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
        .args(sources)
        .arg("-o")
        .arg(out.join("libcollective_keychain.a"))
        .status()
        .expect("run swiftc for the Data Protection Keychain bridge");
    assert!(status.success(), "building the Keychain bridge failed");

    let runtime = swiftc
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("lib/swift/macosx");
    println!("cargo::rustc-link-search=native={}", out.display());
    println!("cargo::rustc-link-search=native={}", runtime.display());
    println!("cargo::rustc-link-search=native=/usr/lib/swift");
    println!("cargo::rustc-link-lib=static=collective_keychain");
}
