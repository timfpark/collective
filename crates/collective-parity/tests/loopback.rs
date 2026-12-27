use std::process::Command;

#[test]
fn exchange_verifies_the_publishers_bytes_and_cid() {
    let output = Command::new(env!("CARGO_BIN_EXE_collective-parity"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(
        output
            .stdout
            .starts_with(b"DRAFT PUBLIC | Loopback TCP | Verified ")
    );
}

#[test]
fn unsupported_transport_requirement_does_not_run_the_exchange() {
    let output = Command::new(env!("CARGO_BIN_EXE_collective-parity"))
        .arg("--tor-only")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("takes no arguments")
    );
}
