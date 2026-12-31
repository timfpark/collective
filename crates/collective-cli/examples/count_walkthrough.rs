//! Replay synthetic actions only. Never start an installed executable or a peer.

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "../tests/walkthrough/task/mod.rs"]
mod task;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::fs::File;
    use std::io::Read;

    let mut args = std::env::args_os().skip(1);
    let (Some(manifest), Some(trace), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: count_walkthrough <manifest.json> <synthetic-trace.json>".into());
    };
    let read = |path| -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take(64 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 64 * 1024 {
            return Err(std::io::Error::other("walkthrough input exceeds 64 KiB"));
        }
        Ok(bytes)
    };
    println!("{}", task::replay(&read(manifest)?, &read(trace)?)?);
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() -> Result<(), &'static str> {
    Err("the public preview walkthrough requires Linux or macOS")
}
