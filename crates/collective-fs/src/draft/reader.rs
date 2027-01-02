//! Read one immutable draft filesystem by relative path (ADR 0018).
//! The application keeps the capabilities. The source sees only bare CIDs.

mod indexed;

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

use collective_object::{Cid, FormatPolicy, ObjectError, ObjectRef};
use zeroize::Zeroizing;

use super::directory::{Directory, EntryKind};
use super::file::{Data, File, FilePart, FileSchema, MAX_FILE_BYTES};
use super::{path_components, require_draft};
use crate::EntityError;

/// A verified target. Its children have been checked against its visible
/// links, not opened. An inline file already contains its verified bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolved {
    Directory(Directory),
    File(File),
}

/// A failed request, retaining the source's own error type `E`. In particular
/// a peer's `NotFound` is a fetch failure, never evidence of an absent name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadError<E> {
    InvalidPath(ObjectError),
    /// The entire parent directory verified and contained no exact match.
    NameAbsent {
        directory: Cid,
        name: String,
    },
    /// The operation disagrees with the declared kind. A child that actually
    /// contradicts its parent is instead a malformed entity.
    WrongKind {
        cid: Cid,
        expected: EntryKind,
        declared: EntryKind,
    },
    InvalidRange {
        range: Range<u64>,
        length: u64,
    },
    Fetch {
        cid: Cid,
        source: E,
    },
    Entity {
        cid: Cid,
        source: EntityError,
    },
}

impl<E: fmt::Display> fmt::Display for ReadError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath(error) => write!(f, "invalid relative path: {error}"),
            Self::NameAbsent { directory, name } => write!(f, "{name} absent from {directory}"),
            Self::WrongKind {
                cid,
                expected,
                declared,
            } => write!(f, "expected {expected:?} at {cid}, declared {declared:?}"),
            Self::InvalidRange { range, length } => {
                write!(f, "invalid range {range:?} for {length}-byte file")
            }
            Self::Fetch { cid, source } => write!(f, "cannot fetch {cid}: {source}"),
            Self::Entity { cid, source } => write!(f, "cannot decode {cid}: {source}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ReadError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidPath(error) => Some(error),
            Self::Fetch { source, .. } => Some(source),
            Self::Entity { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Simulation page source. Return the bytes for `cid` or identify the failed
/// fetch. `ready` offers other required pages selected by already checked
/// parents, not all visible links. It may contain repeated CIDs. A source
/// may overlap those fetches, but must still supply bytes for each later
/// request. Only the reader can check an occurrence in its parent context.
pub trait PageSource {
    type Bytes: AsRef<[u8]>;
    type Error;
    const OFFER_SIBLINGS: bool = true;

    fn fetch_page(
        &mut self,
        cid: &Cid,
        ready: &[Cid],
    ) -> impl Future<Output = Result<Self::Bytes, ReadError<Self::Error>>>;
}

impl<F, B, E> PageSource for F
where
    F: AsyncFnMut(&Cid) -> Result<B, E>,
    B: AsRef<[u8]>,
{
    type Bytes = B;
    type Error = E;
    const OFFER_SIBLINGS: bool = false;

    async fn fetch_page(&mut self, cid: &Cid, _ready: &[Cid]) -> Result<B, ReadError<E>> {
        self(cid).await.map_err(|source| ReadError::Fetch {
            cid: cid.clone(),
            source,
        })
    }
}

// The parent vouches for the reference and declared kind, not the child bytes.
struct Target {
    reference: ObjectRef,
    kind: EntryKind,
}

impl Target {
    fn require<E>(&self, expected: EntryKind) -> Result<&ObjectRef, ReadError<E>> {
        if self.kind != expected {
            return Err(ReadError::WrongKind {
                cid: self.reference.cid().clone(),
                expected,
                declared: self.kind,
            });
        }
        Ok(&self.reference)
    }
}

/// Resolves every request from the same directory. `""` selects that root.
/// Other paths are slash-separated, case-sensitive and never normalized.
/// The reader checks every name and the [`super::MAX_PATH_COMPONENTS`] and
/// [`super::MAX_PATH_BYTES`] limits (including separators) before fetching.
pub struct Reader<F> {
    root: ObjectRef,
    policy: FormatPolicy,
    file_schema: FileSchema,
    fetch: F,
}

impl<F, B, E> Reader<F>
where
    F: AsyncFnMut(&Cid) -> Result<B, E>,
    B: AsRef<[u8]>,
{
    /// Supply a local-first lookup returning exact stored bytes, for example
    /// the `raw_bytes` from a host's `fetch_object_bytes`. Preserve local
    /// unavailability and unreachable peers as different errors in `E`.
    /// Requires [`FormatPolicy::AllowDraft`]. Construction fetches nothing.
    pub fn new(root: ObjectRef, policy: FormatPolicy, fetch: F) -> Result<Self, ObjectError> {
        Self::from_page_source(root, policy, fetch)
    }
}

impl<F, B, E> Reader<F>
where
    F: PageSource<Bytes = B, Error = E>,
    B: AsRef<[u8]>,
{
    /// Opt in to sibling requests for experimental index pages. File data
    /// and ordinary path components still use one lookup at a time.
    pub fn from_page_source(
        root: ObjectRef,
        policy: FormatPolicy,
        fetch: F,
    ) -> Result<Self, ObjectError> {
        require_draft(policy)?;
        Ok(Self {
            root,
            policy,
            file_schema: FileSchema::V1,
            fetch,
        })
    }

    /// Simulation only: pin the exact flat file schema for this trial.
    /// Directory and data schemas are unchanged. There is no fallback to v1.
    #[must_use]
    pub fn with_file_schema(mut self, schema: FileSchema) -> Self {
        self.file_schema = schema;
        self
    }

    /// Verify the path through its final directory or file, but no data parts.
    pub async fn resolve(&mut self, path: &str) -> Result<Resolved, ReadError<E>> {
        let target = self.locate(path).await?;
        match target.kind {
            EntryKind::Directory => self.directory(&target).await.map(Resolved::Directory),
            EntryKind::File => self.file(&target).await.map(Resolved::File),
        }
    }

    /// Return the checked directory for [`Directory::entries`]. Never fetch
    /// the objects named by the listing, even for small inline files.
    pub async fn list(&mut self, path: &str) -> Result<Directory, ReadError<E>> {
        let target = self.locate(path).await?;
        self.directory(&target).await
    }

    /// Return the entire file in logical byte order or fail without a prefix.
    pub async fn read_file(&mut self, path: &str) -> Result<Vec<u8>, ReadError<E>> {
        self.read(path, None).await
    }

    /// Require `start <= end <= file length`. Verify each intersecting part
    /// in full before taking its slice. An empty range still verifies the
    /// path and file, but needs no data objects.
    pub async fn read_range(
        &mut self,
        path: &str,
        range: Range<u64>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        self.read(path, Some(range)).await
    }

    async fn locate(&mut self, path: &str) -> Result<Target, ReadError<E>> {
        let mut target = Target {
            reference: self.root.clone(),
            kind: EntryKind::Directory,
        };
        if path.is_empty() {
            return Ok(target);
        }
        for name in path_components(path).map_err(ReadError::InvalidPath)? {
            let parent = self.directory(&target).await?;
            let entry = parent
                .lookup(name)
                .map_err(ReadError::InvalidPath)?
                .ok_or_else(|| ReadError::NameAbsent {
                    directory: target.reference.cid().clone(),
                    name: name.to_owned(),
                })?;
            target = Target {
                reference: entry.child.clone(),
                kind: entry.kind,
            };
        }
        Ok(target)
    }

    async fn directory(&mut self, target: &Target) -> Result<Directory, ReadError<E>> {
        self.load(target.require(EntryKind::Directory)?, Directory::decode)
            .await
    }

    async fn file(&mut self, target: &Target) -> Result<File, ReadError<E>> {
        let schema = self.file_schema;
        self.load(target.require(EntryKind::File)?, |r, raw, policy| {
            schema.decode(r, raw, policy)
        })
        .await
    }

    async fn load<T>(
        &mut self,
        reference: &ObjectRef,
        decode: impl FnOnce(&ObjectRef, &[u8], FormatPolicy) -> Result<T, EntityError>,
    ) -> Result<T, ReadError<E>> {
        let raw = self.fetch_bytes(reference.cid()).await?;
        decode(reference, raw.as_ref(), self.policy).map_err(|source| ReadError::Entity {
            cid: reference.cid().clone(),
            source,
        })
    }

    async fn fetch_bytes(&mut self, cid: &Cid) -> Result<B, ReadError<E>> {
        self.fetch.fetch_page(cid, &[]).await
    }

    async fn read(
        &mut self,
        path: &str,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        let target = self.locate(path).await?;
        let file = self.file(&target).await?;
        self.read_file_root(&file, range).await
    }

    /// Read a file already verified by [`FileSchema::decode`], for example
    /// after a simulation catalog lookup. The caller selects the exact schema
    /// when decoding the root. Fetch only intersecting data, never the root
    /// again. `None` reads the whole file.
    pub async fn read_file_root(
        &mut self,
        file: &File,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        file.read_verified_range(range, self).await
    }

    async fn read_parts(
        &mut self,
        parts: &[FilePart],
        range: Range<u64>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        File::read_parts(parts, range, self).await
    }
}

/// Application-side verification of one whole data leaf. Unlike [`PageSource`],
/// this reader has the parent reference. Pass only its bare CID to the source
/// and verify raw bytes, codec, schema and links before returning data.
pub trait DataReader {
    type Error;

    fn read_data(
        &mut self,
        part: &FilePart,
    ) -> impl Future<Output = Result<Data, ReadError<Self::Error>>>;
}

impl<F: PageSource> DataReader for Reader<F> {
    type Error = F::Error;

    async fn read_data(&mut self, part: &FilePart) -> Result<Data, ReadError<Self::Error>> {
        self.load(&part.child, |_, raw, policy| part.decode_data(raw, policy))
            .await
    }
}

impl File {
    /// Assemble a range from an already verified file. Use a [`DataReader`]
    /// for an experimental encoding or [`Reader::read_file_root`] for drafts.
    pub async fn read_verified_range<E>(
        &self,
        range: Option<Range<u64>>,
        reader: &mut impl DataReader<Error = E>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        let length = self.byte_len();
        let range = range.unwrap_or(0..length);
        if range.start > range.end || range.end > length {
            return Err(ReadError::InvalidRange { range, length });
        }
        if let Some(bytes) = self.inline_bytes() {
            return Ok(bytes[range.start as usize..range.end as usize].to_vec());
        }
        Self::read_parts(self.parts(), range, reader).await
    }

    async fn read_parts<E>(
        parts: &[FilePart],
        range: Range<u64>,
        reader: &mut impl DataReader<Error = E>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        // Plan slices from the checked lengths, never allocate the declared
        // file size. Only repetitions inside this range need a cached copy.
        let mut slices = Vec::new();
        let mut last_use = BTreeMap::new();
        let mut offset = 0;
        for part in parts {
            if offset >= range.end {
                break;
            }
            let start = range.start.saturating_sub(offset);
            let end = (range.end - offset).min(part.length);
            offset += part.length;
            if start < end {
                last_use.insert(part.child.cid(), slices.len());
                slices.push((part, start as usize..end as usize));
            }
        }

        // File validation guarantees equal length, tag and key for one CID.
        let mut repeated = BTreeMap::new();
        let mut bytes = Zeroizing::new(Vec::new());
        for (index, (part, slice)) in slices.into_iter().enumerate() {
            let cid = part.child.cid();
            let data = match repeated.remove(cid) {
                Some(data) => data,
                None => part
                    .check_length(reader.read_data(part).await?)
                    .map_err(|source| ReadError::Entity {
                        cid: cid.clone(),
                        source,
                    })?,
            };
            // Uneven parts can make Vec double past the entire draft file
            // budget. Grow from verified slices, capping that last resize.
            if bytes.capacity() > MAX_FILE_BYTES as usize / 2
                && slice.len() > bytes.capacity() - bytes.len()
                && range.end - range.start <= MAX_FILE_BYTES
            {
                let remaining = (range.end - range.start) as usize - bytes.len();
                bytes.reserve_exact(remaining);
            }
            bytes.extend_from_slice(&data.as_bytes()[slice]);
            if index < last_use[cid] {
                repeated.insert(cid, data);
            }
        }
        Ok(std::mem::take(&mut *bytes))
    }
}
