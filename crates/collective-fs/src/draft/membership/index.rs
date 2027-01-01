//! Keep records in reusable slots. Only small slot numbers move when a sorted
//! index changes. Unlike tree nodes, these buffers expose their full capacity.

use std::ops::{Index, IndexMut};

use collective_object::Cid;

use super::{Binding, Error, Id, Limits, Name, PublicLink};

pub(super) fn allocated<T>(items: &Vec<T>) -> usize {
    items.capacity() * size_of::<T>()
}

// Charge the entire replacement, not just the difference: the old allocation
// can still be live during growth. Counts come from budgeted lengths, not input.
pub(super) fn growth<T>(items: &Vec<T>, count: usize) -> usize {
    if count <= items.capacity() {
        0
    } else {
        count.next_power_of_two() * size_of::<T>()
    }
}

pub(super) fn reserve<T>(items: &mut Vec<T>, count: usize) -> Result<(), Error> {
    if count > items.capacity() {
        items
            .try_reserve_exact(count.next_power_of_two() - items.len())
            .map_err(|_| Error::Busy)?;
    }
    Ok(())
}

enum Slot<T> {
    Free(Option<usize>),
    Used(T),
}

pub(super) struct Slots<T> {
    rows: Vec<Slot<T>>,
    free: Option<usize>,
}

impl<T> Default for Slots<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            free: None,
        }
    }
}

impl<T> Slots<T> {
    pub fn allocated(&self) -> usize {
        allocated(&self.rows)
    }

    pub fn growth(&self, count: usize) -> usize {
        growth(&self.rows, count)
    }

    pub fn reserve(&mut self, count: usize) -> Result<(), Error> {
        reserve(&mut self.rows, count)
    }

    fn get(&self, i: usize) -> Option<&T> {
        match &self.rows[i] {
            Slot::Used(row) => Some(row),
            Slot::Free(_) => None,
        }
    }

    pub fn insert(&mut self, item: T) -> usize {
        if let Some(i) = self.free {
            let Slot::Free(next) = self.rows[i] else {
                unreachable!("free list contains a live row")
            };
            self.free = next;
            self.rows[i] = Slot::Used(item);
            i
        } else {
            let i = self.rows.len();
            debug_assert!(i < self.rows.capacity());
            self.rows.push(Slot::Used(item));
            i
        }
    }

    pub fn remove(&mut self, i: usize) -> T {
        let Slot::Used(item) = std::mem::replace(&mut self.rows[i], Slot::Free(self.free)) else {
            unreachable!("row released twice")
        };
        self.free = Some(i);
        item
    }
}

impl<T> Index<usize> for Slots<T> {
    type Output = T;

    fn index(&self, i: usize) -> &T {
        self.get(i).expect("index refers to a live row")
    }
}

impl<T> IndexMut<usize> for Slots<T> {
    fn index_mut(&mut self, i: usize) -> &mut T {
        let Slot::Used(item) = &mut self.rows[i] else {
            unreachable!("index refers to a free row")
        };
        item
    }
}

#[derive(Default)]
pub(super) struct Members {
    pub rows: Slots<Binding>,
    pub visible: Vec<usize>,
    // Closing generations keep both their spelling and their root until drain.
    spellings: Vec<usize>,
    roots: Vec<usize>,
    cid_bytes: usize,
    vacancies: u64,
    pub revision: u64,
    pub alias_comparisons: u64,
    pub root_comparisons: u64,
}

impl Members {
    pub fn leaving(&self) -> usize {
        self.roots.len() - self.visible.len()
    }

    pub fn bytes(&self) -> usize {
        super::CATALOG_BASE
            + self.rows.allocated()
            + allocated(&self.visible)
            + allocated(&self.spellings)
            + allocated(&self.roots)
            + self.cid_bytes
    }

    pub fn reservation(&self, root: &Cid, limits: Limits) -> Result<usize, Error> {
        let count = self.roots.len() + 1;
        let extra = self.rows.growth(count)
            + growth(&self.visible, count)
            + growth(&self.spellings, count)
            + growth(&self.roots, count)
            + root.as_canonical_bytes().len();
        self.bytes()
            .checked_add(extra)
            .filter(|&total| total <= limits.catalog_bytes)
            .map(|_| extra)
            .ok_or(Error::CatalogFull)
    }

    pub fn find(&mut self, name: &str) -> Option<usize> {
        let at = self
            .visible
            .binary_search_by(|&slot| {
                self.alias_comparisons += 1;
                self.rows[slot].name.as_str().cmp(name)
            })
            .ok()?;
        Some(self.visible[at])
    }

    pub fn by_root(&mut self, root: &Cid) -> Option<usize> {
        let at = self
            .roots
            .binary_search_by(|&slot| {
                self.root_comparisons += 1;
                self.rows[slot].root.cmp(root)
            })
            .ok()?;
        Some(self.roots[at])
    }

    fn spelling(&self, name: Name) -> Result<usize, usize> {
        self.spellings
            .binary_search_by_key(&name.folded(), |&slot| self.rows[slot].name.folded())
    }

    pub fn owner(&self, name: Name) -> Option<usize> {
        self.spelling(name).ok().map(|at| self.spellings[at])
    }

    pub fn active(&self, id: Id) -> bool {
        self.rows
            .get(id.slot)
            .is_some_and(|row| !row.closing && row.generation == id.generation)
    }

    // A run of identical labels need not retry every occupied suffix. Recheck
    // the candidate itself (the previous join might have been cancelled).
    // Any freed spelling invalidates all lower bounds, including short stems.
    pub fn suggest(&mut self, link: &PublicLink) -> Name {
        let name = Name::checked(link.name());
        let Some(base) = self.owner(name) else {
            return name;
        };
        let (epoch, hint) = self.rows[base].suffix_hint;
        let first = if epoch == self.vacancies { hint } else { 2 };
        let (number, alias) = link.free_suffix(first, |candidate| {
            self.owner(Name::checked(candidate)).is_some()
        });
        self.rows[base].suffix_hint = (self.vacancies, number);
        Name::checked(&alias)
    }

    fn publish_name(&mut self, slot: usize) {
        let name = self.rows[slot].name;
        let at = self.visible.partition_point(|&i| self.rows[i].name < name);
        self.visible.insert(at, slot);
        let at = self.spelling(name).expect_err("reserved unique spelling");
        self.spellings.insert(at, slot);
        self.revision += 1;
        self.rows[slot].named_at = self.revision;
    }

    fn hide(&mut self, slot: usize) {
        let name = self.rows[slot].name;
        let at = self
            .visible
            .binary_search_by_key(&name, |&i| self.rows[i].name);
        self.visible.remove(at.expect("visible name"));
    }

    pub fn add(&mut self, row: Binding) -> Result<Id, Error> {
        let count = self.roots.len() + 1;
        self.rows.reserve(count)?;
        reserve(&mut self.visible, count)?;
        reserve(&mut self.spellings, count)?;
        reserve(&mut self.roots, count)?;
        self.cid_bytes += row.root.as_canonical_bytes().len();
        let at = self
            .roots
            .partition_point(|&i| self.rows[i].root < row.root);
        let generation = row.generation;
        let slot = self.rows.insert(row);
        self.roots.insert(at, slot);
        self.publish_name(slot);
        Ok(Id { slot, generation })
    }

    pub fn rename(&mut self, slot: usize, name: Name) {
        self.hide(slot);
        let at = self.spelling(self.rows[slot].name).expect("occupied name");
        self.spellings.remove(at);
        self.vacancies += 1;
        self.rows[slot].name = name;
        self.publish_name(slot);
    }

    pub fn close(&mut self, slot: usize) {
        self.hide(slot);
        self.rows[slot].closing = true;
        self.revision += 1;
    }

    pub fn retire(&mut self, slot: usize) {
        let row = &self.rows[slot];
        let at = self.spelling(row.name).expect("closing name");
        self.spellings.remove(at);
        self.vacancies += 1;
        let at = self
            .roots
            .binary_search_by(|&i| self.rows[i].root.cmp(&row.root));
        self.roots.remove(at.expect("closing root"));
        self.cid_bytes -= row.root.as_canonical_bytes().len();
        self.rows.remove(slot);
    }
}
