#[cfg(all(target_os = "macos", feature = "share-trial"))]
#[path = "../../tools/build-macos-probe.rs"]
mod probe;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if cfg!(feature = "share-trial")
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
    {
        #[cfg(all(target_os = "macos", feature = "share-trial"))]
        probe::build(
            "src/session/trial/macos.rs",
            "src/session/trial/macos.swift",
            "collective_share_probe",
        );
        #[cfg(not(target_os = "macos"))]
        panic!("the macOS share probe requires a macOS build host");
    }
}
