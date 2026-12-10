use super::{
    Cursor, Digest, EVENT_BYTES, Event, Frame, FrameHeader, QueueMode, QueueStats, Work,
    apply_group_measured,
};
use crate::types::ResolvedGroup;
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, Default)]
pub struct QueueTimings {
    pub record_hash: Duration,
    pub fifo: Duration,
    pub tree_hash: Duration,
    pub append_finish: Duration,
}

/// A page-merge queue with decoded frames resident in memory. Clones share immutable frames.
#[derive(Clone)]
pub struct RamQueueState {
    page_size: usize,
    cursor: Cursor,
    pending_canceled_pluses: HashMap<Digest, u64>,
    frames: VecDeque<Arc<ResidentFrame>>,
    retained_event_slots: usize,
    index_high_water: usize,
    peak_budget_charge: usize,
}

impl RamQueueState {
    pub fn new(page_size: usize) -> Result<Self> {
        ensure!(
            page_size > 0 && page_size <= usize::MAX / EVENT_BYTES,
            "invalid page size"
        );
        Ok(Self {
            page_size,
            cursor: Cursor::initial(QueueMode::PageMerge, page_size as u64),
            pending_canceled_pluses: HashMap::new(),
            frames: VecDeque::new(),
            retained_event_slots: 0,
            index_high_water: 0,
            peak_budget_charge: 0,
        })
    }

    pub fn root(&self) -> String {
        self.cursor
            .commitment(QueueMode::PageMerge, self.page_size as u64)
    }

    pub fn peak_budget_charge(&self) -> usize {
        self.peak_budget_charge
    }

    // This diagnostic admits only replays whose entire resident commitment state
    // fits the component budget. Charge the retained frames plus a conservative
    // upper bound for this transition before allocating any new queue state.
    fn admit_transition(&mut self, groups: &[ResolvedGroup]) -> Result<()> {
        let adds: usize = groups.iter().map(|g| g.added.len()).sum();
        let removes: usize = groups.iter().map(|g| g.removed.len()).sum();
        let possible_keys = self.pending_canceled_pluses.len().saturating_add(removes);
        self.index_high_water = self.index_high_water.max(possible_keys);
        // Four buckets per high-water key cover hash-table growth, tombstones
        // and spare capacity; count the rounded allocation and control bytes.
        let buckets = self
            .index_high_water
            .max(4)
            .checked_next_power_of_two()
            .context("resident index capacity overflow")?
            .saturating_mul(4);
        let index_bytes = buckets.saturating_mul(size_of::<(Digest, u64)>() + 1);
        let staged = adds.saturating_add(removes.saturating_mul(1 + super::CLEANUP_STEPS));
        let staged_slots = staged
            .max(4)
            .checked_next_power_of_two()
            .context("resident frame capacity overflow")?;
        let event_bytes = self
            .retained_event_slots
            .saturating_add(staged_slots)
            .saturating_mul(size_of::<Event>());
        // The deque of frame pointers can retain its historically high capacity.
        let frame_bytes = self
            .frames
            .len()
            .saturating_add(1)
            .saturating_mul(size_of::<ResidentFrame>() + 64)
            .saturating_add(
                self.frames
                    .capacity()
                    .saturating_add(1)
                    .saturating_mul(2 * size_of::<Arc<ResidentFrame>>()),
            );
        let charge = event_bytes
            .saturating_add(index_bytes)
            .saturating_add(frame_bytes)
            .saturating_add(1024);
        ensure!(
            charge <= crate::COMPONENT_CACHE_BYTES,
            "resident queue exceeds the {} MiB component budget; reduce the CPU fixture",
            crate::COMPONENT_CACHE_BYTES >> 20
        );
        self.peak_budget_charge = self.peak_budget_charge.max(charge);
        Ok(())
    }

    pub fn advance(&mut self, groups: &[ResolvedGroup]) -> Result<(String, QueueStats)> {
        let (root, stats, _) = self.advance_inner::<false>(groups)?;
        Ok((root, stats))
    }

    pub fn advance_profiled(
        &mut self,
        groups: &[ResolvedGroup],
    ) -> Result<(String, QueueStats, QueueTimings)> {
        self.advance_inner::<true>(groups)
    }

    fn advance_inner<const PROFILE: bool>(
        &mut self,
        groups: &[ResolvedGroup],
    ) -> Result<(String, QueueStats, QueueTimings)> {
        self.admit_transition(groups)?;
        let mut timings = QueueTimings::default();
        let mut stats = QueueStats::default();
        let mut work = RamWork {
            cursor: self.cursor,
            initial_first: self.cursor.first,
            frames: &self.frames,
            staged: VecDeque::new(),
        };
        for group in groups {
            apply_group_measured::<PROFILE>(
                &mut work,
                &mut self.pending_canceled_pluses,
                group,
                &mut stats,
                &mut timings,
            )?;
        }
        let start = PROFILE.then(Instant::now);
        let RamWork {
            cursor,
            initial_first,
            staged,
            ..
        } = work;
        let events: Vec<Event> = staged.into();
        if let Some(start) = start {
            timings.fifo += start.elapsed();
        }

        let start = PROFILE.then(Instant::now);
        let frame = (!events.is_empty()).then(|| Frame::new(events, self.page_size));
        if let Some(start) = start {
            timings.tree_hash += start.elapsed();
        }

        let start = PROFILE.then(Instant::now);
        for old in self.frames.drain(..(cursor.first - initial_first) as usize) {
            self.retained_event_slots -= old.events.capacity();
        }
        self.cursor = cursor;
        if let Some(frame) = frame {
            #[cfg(feature = "queue-oneshot")]
            drop(frame.encoded_pages);
            stats.pages = frame.events.len().div_ceil(self.page_size) as u64;
            stats.frames = 1;
            self.cursor.append_frame(frame.header);
            self.retained_event_slots += frame.events.capacity();
            self.frames.push_back(Arc::new(ResidentFrame {
                header: frame.header,
                events: frame.events,
            }));
        }
        stats.len = self.cursor.len;
        let root = self.root();
        if let Some(start) = start {
            timings.append_finish += start.elapsed();
        }
        Ok((root, stats, timings))
    }
}

struct ResidentFrame {
    header: FrameHeader,
    events: Vec<Event>,
}

struct RamWork<'a> {
    cursor: Cursor,
    initial_first: u64,
    frames: &'a VecDeque<Arc<ResidentFrame>>,
    staged: VecDeque<Event>,
}

impl Work for RamWork<'_> {
    type Item = Event;

    fn len(&self) -> u64 {
        self.cursor.len
    }

    fn push(&mut self, event: Event) {
        self.cursor.len += 1;
        self.staged.push_back(event);
    }

    fn pop(&mut self) -> Result<Event> {
        self.cursor.len -= 1;
        if self.cursor.first == self.cursor.next {
            return self.staged.pop_front().context("missing staged page event");
        }
        let frame = self
            .frames
            .get((self.cursor.first - self.initial_first) as usize)
            .context("missing resident queue frame")?;
        let event = *frame
            .events
            .get(self.cursor.skip as usize)
            .context("invalid head offset")?;
        self.cursor
            .step_frame_head(frame.header.count, Some(frame.header));
        Ok(event)
    }
}
