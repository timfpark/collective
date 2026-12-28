//! Byte images of the flat, private trial directory, not database exports.
//! Read sidecars and slack inside files even if no live row refers to them.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

use collective_storage_fs::PrivateDirectory;

use crate::telemetry::Result;
use crate::trial;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct Image(pub BTreeMap<String, Vec<u8>>);

impl Image {
    pub fn capture(path: &Path) -> io::Result<Self> {
        let private = PrivateDirectory::anchor(path, &File::open(path)?)?;
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(path)? {
            let name = entry?
                .file_name()
                .into_string()
                .map_err(|_| io::ErrorKind::InvalidData)?;
            let mut bytes = Vec::new();
            private.open_file(&name)?.read_to_end(&mut bytes)?;
            files.insert(name, bytes);
        }
        if !files.contains_key("data") || !files.contains_key("lock") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self(files))
    }

    /// Never let a recovering engine checkpoint or remove the evidence.
    /// SQLite must rebuild its volatile shared-memory index from the WAL.
    pub fn isolated<T>(&self, operation: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        trial::disposable(|root, private| {
            for (name, bytes) in &self.0 {
                if name != "data-shm" {
                    private.create_file(name)?.write_all(bytes)?;
                }
            }
            operation(root)
        })
    }
}
