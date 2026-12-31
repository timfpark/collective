//! Explicit, read-only ADR 0013 peer exchange. Each endpoint serves a single
//! collection. [`PublicRelease`] and [`PublicReleaseReader`] use only the
//! public v1 records and a separately authorized control operation. They do
//! not use the draft local state, verifier or framing below.
//!
//! # Draft framing
//!
//! Each draft request and response starts with `0x81` (rejected by `DurableOnly`).
//! Every request then carries one self-delimiting `CollectionId`. The operation
//! selects the remaining fields below. Integers are minimal unsigned LEB128;
//! `bytes(X)` is the byte length followed by exactly X. CIDs and collection
//! records retain their existing canonical encodings. No trailing bytes.
//!
//! | Operation | Request suffix | Response after version |
//! | --- | --- | --- |
//! | [`OP_GET_POLICY_CHAIN`] | first epoch, previous policy CID if nonzero | total chain length, then one page of `bytes(raw policy)` and, except at genesis, `bytes(endorsement)` |
//! | [`OP_GET_SIGNED_HEAD`] | policy CID | latest `SignedHead` under that policy |
//! | [`OP_GET_EQUIVOCATION_PROOF`] | policy epoch, head sequence, policy CID | `EquivocationProof` at that position |
//! | [`OP_GET_GOVERNANCE_CONFLICT`] | successor epoch, previous policy CID | `bytes(PolicyEquivocationProof or GovernanceForkConflict)` then `bytes(raw policy)` per endorsement, in order |
//!
//! Policy pages start on multiples of [`POLICIES_PER_PAGE`]. Each contains
//! the lesser of that many entries and the remaining entries in the serving
//! peer's current chain (at most 1,024 total). A continuation names the last
//! verified policy to prevent branch splicing. Each raw policy is limited to
//! [`MAX_POLICY_RECORD_BYTES`]; signed records use the draft collection and
//! conflict bounds. [`CollectionRequest::response_limit`] caps the entire call.

mod client;
mod codec;
mod handler;
mod public;
mod scope;
mod share;

pub use client::{CollectionPeerError, FetchedGovernanceConflict, FetchedPolicyChain};
pub use codec::{
    CollectionRequest, MAX_COLLECTION_REQUEST_BYTES, MAX_EQUIVOCATION_RESPONSE_BYTES,
    MAX_GOVERNANCE_CONFLICT_RESPONSE_BYTES, MAX_POLICY_PAGE_BYTES, MAX_POLICY_RECORD_BYTES,
    MAX_SIGNED_HEAD_RESPONSE_BYTES, OP_GET_EQUIVOCATION_PROOF, OP_GET_GOVERNANCE_CONFLICT,
    OP_GET_POLICY_CHAIN, OP_GET_SIGNED_HEAD, POLICIES_PER_PAGE, is_collection_control_operation,
};
pub use public::{
    MAX_PUBLIC_RELEASE_HEADS, MAX_PUBLIC_RELEASE_REQUEST_BYTES, OP_GET_PUBLIC_RELEASE,
    PublicRelease, PublicReleaseError, PublicReleasePage, PublicReleaseReader,
};
pub use scope::CollectionScope;
pub(crate) use scope::{CollectionAccess, InboundScope};
pub use share::{ShareLimits, ShareRequest, ShareResource};
