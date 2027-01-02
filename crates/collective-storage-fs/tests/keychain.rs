#![cfg(target_os = "macos")]

use std::process::Command;

#[test]
fn native_queries_and_returned_attributes_are_scoped_without_a_signing_identity() {
    let dir = tempfile::tempdir().unwrap();
    let test = dir.path().join("keychain-tests");
    let compile = Command::new("xcrun")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../../platform/macos"))
        .args(["--sdk", "macosx", "swiftc", "-module-cache-path"])
        .arg(concat!(env!("OUT_DIR"), "/modules"))
        .args(["Keychain.swift", "KeychainTests.swift", "-o"])
        .arg(&test)
        .status()
        .unwrap();
    assert!(compile.success());
    let result = Command::new(test).output().unwrap();
    assert!(
        result.status.success(),
        "native Keychain tests failed: {}",
        result.status
    );
    assert!(result.stdout.is_empty() && result.stderr.is_empty());
}
