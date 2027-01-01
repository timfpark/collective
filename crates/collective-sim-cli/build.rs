#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
#[path = "../../tools/build-macos-probe.rs"]
mod probe;

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if cfg!(feature = "macos-cold-io")
        && std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
    {
        #[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
        probe::build(
            "src/filesystem/corpus/benchmark/cold/macos.rs",
            "src/filesystem/corpus/benchmark/cold/macos.swift",
            "collective_cold_io",
        );
        #[cfg(not(target_os = "macos"))]
        panic!("the macOS cold-read probe requires a macOS build host");
    }
}
