//! Depth-first interval traversal. Only verified, whole data occurrences
//! reach the slicer, including the first and last partial reads.

use std::ops::Range;

use collective_object::{Cid, ObjectError};

use super::super::{Child, Entity, Error, Manifest, add, file::Gear, malformed};
use super::{Bytes, EntryKind, Pages, ReadError, Walk};

struct Occurrence {
    part: Child,
    height: u64,
    start: u64,
    right: bool,
}

pub(super) struct Parts {
    pub(super) range: Range<u64>,
    inline: Option<Vec<u8>>,
    pending: Vec<Occurrence>,
}

impl Parts {
    pub(super) async fn open<F, B, E>(
        walk: &mut Walk<'_, F>,
        cid: &Cid,
        range: Option<Range<u64>>,
    ) -> Result<Self, ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        let root = walk
            .open(cid, |entity| match entity {
                Entity::Inline(_) => Ok(()),
                Entity::Manifest(file) => file.check_root(),
                _ => Err(ObjectError::WrongEntityType.into()),
            })
            .await?;
        let length = match &root {
            Entity::Inline(bytes) => bytes.len() as u64,
            Entity::Manifest(file) => file.total,
            _ => unreachable!("checked file root"),
        };
        let range = range.unwrap_or(0..length);
        if range.start > range.end || range.end > length {
            return Err(ReadError::InvalidRange);
        }
        let mut parts = Self {
            range,
            inline: None,
            pending: Vec::new(),
        };
        if !parts.range.is_empty() {
            match root {
                Entity::Inline(bytes) => {
                    parts.inline =
                        Some(bytes[parts.range.start as usize..parts.range.end as usize].to_vec());
                }
                Entity::Manifest(file) => parts
                    .descend(file, 0, true)
                    .map_err(|source| ReadError::at(cid, source))?,
                _ => unreachable!("checked file root"),
            }
        }
        Ok(parts)
    }

    fn descend(&mut self, file: Manifest, mut start: u64, right: bool) -> Result<(), Error> {
        let base = self.pending.len();
        let width = file.children.len();
        for (i, part) in file.children.into_iter().enumerate() {
            if start >= self.range.end {
                break;
            }
            let end = add(start, part.length)?;
            if self.range.start < end {
                self.pending.push(Occurrence {
                    part,
                    height: file.height.saturating_sub(1),
                    start,
                    right: right && i + 1 == width,
                });
            }
            start = end;
        }
        self.pending[base..].reverse();
        Ok(())
    }

    pub(super) async fn next<F, B, E>(
        &mut self,
        walk: &mut Walk<'_, F>,
    ) -> Result<Option<Vec<u8>>, ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        if let Some(bytes) = self.inline.take() {
            return Ok(Some(bytes));
        }
        while let Some(Occurrence {
            part,
            height,
            start,
            right,
        }) = self.pending.pop()
        {
            let cid = part.child.cid();
            let entity = walk
                .open(cid, |entity| match entity {
                    Entity::Manifest(file) if height > 0 && file.height != 0 => {
                        file.check_group(height, &part, right)
                    }
                    Entity::Data(bytes) if height == 0 => {
                        if bytes.len() as u64 != part.length {
                            return Err(malformed("data length contradicts parent"));
                        }
                        match Gear::default().scan(bytes) {
                            Some(end) if end == bytes.len() => Ok(()),
                            None if right => Ok(()),
                            _ => Err(malformed("noncanonical data cut")),
                        }
                    }
                    _ => Err(ObjectError::WrongEntityType.into()),
                })
                .await?;
            match entity {
                Entity::Manifest(file) => self
                    .descend(file, start, right)
                    .map_err(|source| ReadError::at(cid, source))?,
                Entity::Data(mut bytes) => {
                    let lo = self.range.start.saturating_sub(start) as usize;
                    let hi = (self.range.end - start).min(part.length) as usize;
                    bytes.copy_within(lo..hi, 0);
                    bytes.truncate(hi - lo);
                    return Ok(Some(bytes));
                }
                _ => unreachable!("checked file child"),
            }
        }
        Ok(None)
    }

    pub(super) async fn collect<F, B, E>(
        mut self,
        walk: &mut Walk<'_, F>,
    ) -> Result<Vec<u8>, ReadError<E>>
    where
        F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
        B: AsRef<[u8]>,
    {
        let length = (self.range.end - self.range.start) as usize;
        let mut result = Vec::new();
        while let Some(bytes) = self.next(walk).await? {
            // Grow from verified slices, not a publisher's declared length.
            if result.len() + bytes.len() > result.capacity() && result.capacity() > length / 2 {
                result
                    .try_reserve_exact(length - result.len())
                    .map_err(|_| ReadError::ResourceLimit)?;
            }
            result.extend_from_slice(&bytes);
        }
        Ok(result)
    }
}

impl<F, B, E> Walk<'_, F>
where
    F: AsyncFnMut(&Cid) -> Result<Bytes<B>, E>,
    B: AsRef<[u8]>,
{
    pub(super) async fn read(
        &mut self,
        path: Option<&str>,
        range: Option<Range<u64>>,
    ) -> Result<Vec<u8>, ReadError<E>> {
        let cid = if let Some(path) = path {
            let target = self.locate(path).await?;
            if path.is_empty() {
                Pages::new(self.root).visit(self, None).await?;
            }
            if target.kind != EntryKind::File {
                return Err(ReadError::NotFile);
            }
            target.cid
        } else {
            self.root.clone()
        };
        Parts::open(self, &cid, range).await?.collect(self).await
    }
}
