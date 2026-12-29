//! Shared identifier namespace conventions and reader format policies.
//!
//! Per ADR 0009, Collective separates frozen durable identifiers (`0x01..=0x7F`)
//! from an unstable/draft namespace (`0x80..=0xFE`) used during Stage 1
//! in-memory simulation. Draft identifiers are rejected by durable readers and
//! are never promoted in place to durable identifiers.

/// Reserved unassigned identifier (`0x00`), or `None` for optional codec stages.
pub const RESERVED_ZERO: u8 = 0x00;

/// Inclusive lower bound of the frozen durable identifier namespace.
pub const DURABLE_ID_MIN: u8 = 0x01;

/// Inclusive upper bound of the frozen durable identifier namespace.
pub const DURABLE_ID_MAX: u8 = 0x7F;

/// Inclusive lower bound of the unstable/draft identifier namespace (ADR 0009).
pub const DRAFT_ID_MIN: u8 = 0x80;

/// Inclusive upper bound of the unstable/draft identifier namespace (ADR 0009).
pub const DRAFT_ID_MAX: u8 = 0xFE;

/// Reserved upper sentinel (`0xFF`).
pub const RESERVED_MAX: u8 = 0xFF;

/// Returns `true` if `raw` lies in the durable identifier namespace (`0x01..=0x7F`).
#[must_use]
pub const fn is_durable_id(raw: u8) -> bool {
    raw >= DURABLE_ID_MIN && raw <= DURABLE_ID_MAX
}

/// Returns `true` if `raw` lies in the unstable/draft identifier namespace (`0x80..=0xFE`).
#[must_use]
pub const fn is_draft_id(raw: u8) -> bool {
    raw >= DRAFT_ID_MIN && raw <= DRAFT_ID_MAX
}

/// Select a profile before processing any bytes. Neither profile falls back
/// to the other; enabling durable verification must not upgrade a preview.
///
/// Durable readers must use [`FormatPolicy::DurableOnly`] so draft Stage 1
/// simulation identifiers are never accepted for durable data (ADR 0009).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FormatPolicy {
    /// Accept only frozen durable identifiers; reject unstable/draft IDs.
    DurableOnly,
    /// Use the draft formats for simulation, tests and the disposable preview.
    AllowDraft,
}

impl FormatPolicy {
    /// Returns `true` if draft-namespace identifiers are allowed under this policy.
    #[must_use]
    pub const fn allows_draft(self) -> bool {
        matches!(self, Self::AllowDraft)
    }
}
