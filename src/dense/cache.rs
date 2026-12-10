use anyhow::Result;
use std::hash::{DefaultHasher, Hash, Hasher};

// Fixed direct-mapped slots. Lazily allocating small slabs avoids reserving
// the entire byte budget for small fixtures. Both the directory and the
// backing slots are charged, including tags, key bytes and alignment.
const SLAB: usize = 16;
type Slab<K, V> = Box<[Option<(K, V)>; SLAB]>;

pub(super) struct BoundedCache<K, V> {
    slabs: Box<[Option<Slab<K, V>>]>,
    allocated: usize,
}

impl<K: Copy + Eq + Hash, V: Copy> BoundedCache<K, V> {
    pub fn new(bytes: usize) -> Self {
        let count = bytes / (size_of::<Option<Slab<K, V>>>() + size_of::<[Option<(K, V)>; SLAB]>());
        Self {
            slabs: (0..count).map(|_| None).collect(),
            allocated: count * size_of::<Option<Slab<K, V>>>(),
        }
    }

    pub fn bytes(&self) -> usize {
        self.allocated
    }

    fn position(&self, key: &K) -> Option<(usize, usize)> {
        if self.slabs.is_empty() {
            return None;
        }
        // The benchmark's pinned toolchain gives every run the same placement.
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let index = hasher.finish() as usize % (self.slabs.len() * SLAB);
        Some((index / SLAB, index % SLAB))
    }

    pub fn get(&self, key: K) -> Option<V> {
        let (slab, slot) = self.position(&key)?;
        let (stored, value) = self.slabs[slab].as_ref()?[slot]?;
        (stored == key).then_some(value)
    }

    pub fn insert(&mut self, key: K, value: V) {
        if let Some((slab, slot)) = self.position(&key) {
            let rows = self.slabs[slab].get_or_insert_with(|| {
                self.allocated += size_of::<[Option<(K, V)>; SLAB]>();
                Box::new([None; SLAB])
            });
            rows[slot] = Some((key, value));
        }
    }

    pub fn remove(&mut self, key: K) {
        if let Some((slab, slot)) = self.position(&key)
            && let Some(rows) = &mut self.slabs[slab]
            && rows[slot].is_some_and(|(stored, _)| stored == key)
        {
            rows[slot] = None;
        }
    }

    pub fn read_many(
        &mut self,
        keys: &[K],
        read: impl FnOnce(&[K]) -> Result<Vec<V>>,
    ) -> Result<(Vec<V>, usize)> {
        if keys.is_empty() {
            return Ok((Vec::new(), 0));
        }
        if self.slabs.is_empty() {
            let rows = read(keys)?;
            anyhow::ensure!(rows.len() == keys.len(), "incomplete dense cache refill");
            return Ok((rows, keys.len()));
        }
        let hits: Vec<_> = keys.iter().map(|&key| self.get(key)).collect();
        let missing: Vec<_> = keys
            .iter()
            .zip(&hits)
            .filter_map(|(&key, hit)| hit.is_none().then_some(key))
            .collect();
        let rows = if missing.is_empty() {
            Vec::new()
        } else {
            read(&missing)?
        };
        anyhow::ensure!(rows.len() == missing.len(), "incomplete dense cache refill");
        let mut rows = rows.into_iter();
        let results = keys
            .iter()
            .zip(hits)
            .map(|(&key, hit)| {
                hit.unwrap_or_else(|| {
                    let value = rows.next().expect("one row per cache miss");
                    self.insert(key, value);
                    value
                })
            })
            .collect();
        Ok((results, missing.len()))
    }
}
