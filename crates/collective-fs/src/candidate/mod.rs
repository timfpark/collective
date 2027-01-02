//! Offline application contract for candidate-public-filesystem-v1 (ADR 0046).
//! Only the conformance build selects this table. Neither object policy
//! selects a filesystem, and no production caller can use these bindings.

pub mod build;
mod file;
pub mod reader;
mod tests;
mod wire;

use collective_object::{FormatPolicy, ObjectError, ObjectRef};

use crate::draft::directory::{DirectoryEntry, EntryKind, validate_name};
use crate::draft::{MAX_PATH_BYTES, MAX_PATH_COMPONENTS, path_components};

const FS_NS: [u8; 16] = 0xcd141aa5_c3a7_45ef_9d85_7216e6390c5a_u128.to_be_bytes();
const POLICY: FormatPolicy = FormatPolicy::DurableOnly;

#[derive(Clone, Copy)]
enum SchemaSet {
    Candidate,
    UpgradeFixture,
}

#[derive(Clone, Copy)]
struct Bound {
    field: &'static str,
    max: u64,
}

const fn bound(field: &'static str, max: u64) -> Bound {
    Bound { field, max }
}

const NAME_BYTES: Bound = bound("NameBytes", 255);
const COMPONENTS: Bound = bound("Components", MAX_PATH_COMPONENTS as u64);
const PATH_BYTES: Bound = bound("PathBytes", MAX_PATH_BYTES as u64);
const DIRECTORY_ENTRIES: Bound = bound("DirectoryEntries", 256);
const LEAF_ENTRIES: Bound = bound("LeafEntries", 32);
const DIRECTORY_HEIGHT: Bound = bound("DirectoryHeight", 5);
const DIRECTORY_WIDTH: Bound = bound("DirectoryWidth", 8);
const DIRECTORY_NAMES: Bound = bound("DirectoryNames", 1_048_576);
const INLINE_BYTES: Bound = bound("InlineBytes", 16_384);
const DATA_BYTES: Bound = bound("DataBytes", 1_048_576);
const MIN_PART: u64 = 65_536;
const FLAT_BYTES: Bound = bound("FlatBytes", 268_435_456);
const FLAT_PARTS: Bound = bound("FlatParts", 256);
const FILE_BYTES: Bound = bound("FileBytes", 1_073_741_824);
const FILE_PARTS: Bound = bound("FileParts", 16_384);
const FILE_HEIGHT: Bound = bound("FileHeight", 4);
const FILE_WIDTH: Bound = bound("FileWidth", 16);
const INDEX_RAW: Bound = bound("IndexRawBytes", 2_048);
const INDEX_ENTITY: Bound = bound("IndexEntityBytes", 2_048);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Object {
        step: u8,
        source: ObjectError,
    },
    BoundsExceeded {
        field: &'static str,
        actual: u64,
        limit: u64,
    },
    ResourceLimit,
}

impl From<ObjectError> for Error {
    fn from(source: ObjectError) -> Self {
        Self::Object { step: 6, source }
    }
}

fn malformed(detail: &'static str) -> Error {
    ObjectError::MalformedEncoding { detail }.into()
}

fn add(a: u64, b: u64) -> Result<u64, Error> {
    a.checked_add(b)
        .ok_or_else(|| malformed("integer overflow"))
}

impl Bound {
    fn check(self, actual: u64) -> Result<u64, Error> {
        if actual > self.max {
            return Err(Error::BoundsExceeded {
                field: self.field,
                actual,
                limit: self.max,
            });
        }
        Ok(actual)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Span {
    names: u64,
    first: String,
    last: String,
    child: ObjectRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Child {
    length: u64,
    // A data occurrence always has width zero and parts one.
    width: u64,
    parts: u64,
    child: ObjectRef,
}

#[derive(Debug, PartialEq, Eq)]
struct Manifest {
    // Zero denotes a flat file, not a height-zero wire index.
    height: u64,
    total: u64,
    children: Vec<Child>,
}

#[derive(PartialEq, Eq)]
enum Entity {
    Directory(Vec<DirectoryEntry>),
    Leaf(Vec<DirectoryEntry>),
    DirectoryIndex { height: u64, spans: Vec<Span> },
    Inline(Vec<u8>),
    Manifest(Manifest),
    Data(Vec<u8>),
}
