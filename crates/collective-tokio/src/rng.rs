use collective_runtime::ChaCha20RngSource;

/// Seed a host's [`collective_runtime::RngSource`] from 256 bits of OS entropy.
///
/// Create a fresh source on every host start. Within one source, deriving the
/// same stream twice replays it: retain each stream and advance it for new
/// draws, especially when generating keys or nonces.
///
/// # Errors
///
/// Returns the OS entropy error without constructing a source if seeding fails.
pub fn os_rng_source() -> Result<ChaCha20RngSource, getrandom::Error> {
    seed_with(getrandom::fill)
}

fn seed_with(
    fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Result<ChaCha20RngSource, getrandom::Error> {
    let mut seed = [0; 32];
    fill(&mut seed)?;
    Ok(ChaCha20RngSource::from_seed(seed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_entropy_is_not_used_after_a_seeding_failure() {
        let result = seed_with(|seed| {
            seed[..8].fill(1);
            Err(getrandom::Error::UNSUPPORTED)
        });
        assert_eq!(result.unwrap_err(), getrandom::Error::UNSUPPORTED);
    }
}
