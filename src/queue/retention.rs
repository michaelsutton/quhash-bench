//! Keep every frame reachable from a head in the last W committed updates.
//! The ring records prior heads even when an update consumes zero or many frames.
use super::DB;
use anyhow::{Context, Result, ensure};
use rocksdb::WriteBatch;

const STATE: [u8; 1] = [0xe7];

pub(super) struct Retention {
    window: u64,
    update: u64,
    floor: u64,
    head: u64,
}

impl Retention {
    pub(super) fn open(db: &DB, window: u64, head: u64) -> Result<Self> {
        let Some(bytes) = db.get_pinned(STATE)? else {
            ensure!(head == 0, "missing queue retention state");
            return Ok(Self {
                window,
                update: 0,
                floor: head,
                head,
            });
        };
        let bytes: &[u8; 32] = bytes
            .as_ref()
            .try_into()
            .context("invalid queue retention state")?;
        let word = |i: usize| u64::from_be_bytes(bytes[i..i + 8].try_into().unwrap());
        let floor = word(16);
        ensure!(
            word(0) == window && word(24) == head && floor <= head,
            "queue retention state differs from requested window or head"
        );
        Ok(Self {
            window,
            update: word(8),
            floor,
            head,
        })
    }

    #[cfg(test)]
    pub(super) fn floor(&self) -> u64 {
        self.floor
    }

    pub(super) fn advance(
        &mut self,
        db: &DB,
        batch: &mut WriteBatch,
        head_after: u64,
    ) -> Result<(u64, u64)> {
        ensure!(
            head_after >= self.head,
            "retention update moved head backwards"
        );
        let update = self
            .update
            .checked_add(1)
            .context("retention update overflow")?;
        let old_floor = self.floor;
        let floor = if self.window == 0 {
            head_after
        } else {
            let mut slot = [STATE[0]; 9];
            slot[1..].copy_from_slice(&(update % self.window).to_be_bytes());
            let floor = if update > self.window {
                let bytes = db.get_pinned(slot)?.context("missing retained head")?;
                let entry: &[u8; 16] =
                    bytes.as_ref().try_into().context("invalid retained head")?;
                let epoch = u64::from_be_bytes(entry[..8].try_into()?);
                ensure!(
                    epoch == update - self.window,
                    "wrong epoch in retained head slot"
                );
                u64::from_be_bytes(entry[8..].try_into()?)
            } else {
                old_floor
            };
            let mut entry = [0; 16];
            entry[..8].copy_from_slice(&update.to_be_bytes());
            entry[8..].copy_from_slice(&head_after.to_be_bytes());
            batch.put(slot, entry);
            floor
        };
        ensure!(
            (old_floor..=head_after).contains(&floor),
            "invalid retention floor"
        );
        let mut state = [0; 32];
        for (bytes, word) in state
            .chunks_exact_mut(8)
            .zip([self.window, update, floor, head_after])
        {
            bytes.copy_from_slice(&word.to_be_bytes());
        }
        batch.put(STATE, state);
        self.update = update;
        self.floor = floor;
        self.head = head_after;
        Ok((old_floor, floor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn retirement_follows_updates_and_survives_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let heads = [8, 8, 12, 90, 90, 90];
        for window in [0, 2, 50] {
            let store = Store::open(&dir.path().join(window.to_string()), 0, 16, 1)?;
            let mut ring = Retention::open(&store.db, window, 0)?;
            let mut floor = 0;
            for (i, head) in heads.iter().copied().enumerate() {
                let mut batch = WriteBatch::default();
                let expected = i
                    .checked_sub(window as usize)
                    .map(|j| heads[j])
                    .unwrap_or(0);
                assert_eq!(
                    ring.advance(&store.db, &mut batch, head)?,
                    (floor, expected)
                );
                store.commit(batch)?;
                ring = Retention::open(&store.db, window, head)?;
                assert_eq!(ring.floor(), expected);
                assert!(Retention::open(&store.db, window + 1, head).is_err());
                floor = expected;
            }
        }
        Ok(())
    }
}
