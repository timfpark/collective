//! Local editions. Bindings belong to the account, not to a CLI session.

use collective_object::{
    Cid, Commit, CommitBounds, CommitParentRef, CompressionCodec, EncodedObject, FormatPolicy,
    ObjectBounds, ObjectError, ObjectRef, WriteEncryption, encode_commit_object,
};

pub use collective_working_folder::{Directory, Error, Registry, WorkingFolder};

pub mod review;

/// Encode only. The protected owner flushes the commit with the tree,
/// independent pin, pending tip, label and folder binding, never separately.
pub(crate) fn encode_edition(
    root: &Cid,
    previous: Option<&Cid>,
    note: &str,
) -> Result<EncodedObject, ObjectError> {
    let commit = Commit::new(
        ObjectRef::public(root.clone()),
        previous
            .cloned()
            .map(CommitParentRef::bare)
            .into_iter()
            .collect(),
        None,
        note,
        None,
        &CommitBounds::PUBLIC_V1,
    )?;
    encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )
}

#[cfg(test)]
mod tests;
