//! A store held at a block behind the feed.
//!
//! [`client`](crate::client) follows the head: it applies every diff as it
//! comes. A consumer that works on an earlier block (simulating block N+1 on
//! state N, or comparing with state another source has only for a block
//! minutes back) holds its store at that block instead, and the diffs past
//! it wait.
//!
//! A reorg notice must not wait with them. It says that diffs already sent
//! are off the chain, and the feed sends it after those diffs. A consumer
//! that stops reading once its store has reached the block it wants can stop
//! on a dropped block: the notice is the next frame, unread, and nothing
//! later tells it. [`Held`] takes every frame in the order the feed sent it,
//! and acts on a notice at once: on the diffs still waiting, and on the
//! store.
//!
//! So read the feed without pause, hand each frame to [`Held::take`], and
//! call [`Held::advance`] whenever the block to hold at moves:
//!
//! ```ignore
//! let mut held = Held::new(store.clone());
//! while let Some(frame) = read_frame(&mut feed).await? {
//!     if let Err(other) = held.take(frame) {
//!         eyre::bail!("unexpected frame {other:?}");
//!     }
//!     held.advance(block_to_hold_at());
//! }
//! ```

use std::collections::VecDeque;
use std::sync::Arc;

use silt_wire::{BlockDiff, Frame};

use crate::DEFAULT_EVICT_AFTER_BLOCKS;
use crate::client::{Continuity, continuity};
use crate::store::Store;

/// The default [`Held::with_max_waiting`]: 1024 diffs, about 3.4 hours of
/// blocks.
pub const DEFAULT_MAX_WAITING: usize = 1024;

/// How many blocks pass between eviction sweeps.
const EVICT_EVERY_BLOCKS: u64 = 8;

/// Something that cost the store what it held, for the caller to report.
/// Cold costs time, not correctness: the next diff applied seeds the store
/// again, and reads fall back until it has warmed up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dropped {
    /// The diff ending at this block did not continue the store's chain.
    Break(u64),
    /// A reorg to this block that the store's journal could not undo.
    Reorg(u64),
    /// The feed can't serve from where the subscriber asked.
    Gap,
    /// This many diffs were waiting and one more came: they are dropped
    /// with the store, and the new diff waits alone.
    Overflow(usize),
}

impl std::fmt::Display for Dropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Break(number) => write!(f, "break at {number}: store dropped to cold"),
            Self::Reorg(number) => write!(
                f,
                "reorg to {number}: can't roll back; store dropped to cold"
            ),
            Self::Gap => write!(f, "gap: store dropped to cold"),
            Self::Overflow(waiting) => {
                write!(f, "{waiting} diffs waiting: store dropped to cold")
            }
        }
    }
}

/// A store and the diffs waiting for it.
pub struct Held {
    store: Arc<Store>,
    waiting: VecDeque<BlockDiff>,
    evict_after: Option<u64>,
    max_waiting: usize,
}

impl Held {
    /// Holds `store`, evicting like [`Cache`](crate::Cache) does by default
    /// and keeping up to [`DEFAULT_MAX_WAITING`] diffs.
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            waiting: VecDeque::new(),
            evict_after: Some(DEFAULT_EVICT_AFTER_BLOCKS),
            max_waiting: DEFAULT_MAX_WAITING,
        }
    }

    /// Evicts what the store has not read or written for `blocks` blocks, as
    /// diffs are applied. `None` leaves eviction to the caller.
    pub fn with_evict_after(mut self, blocks: Option<u64>) -> Self {
        self.evict_after = blocks;
        self
    }

    /// Keeps at most `diffs` diffs waiting (at least 1). A consumer that
    /// falls further behind than that loses what it held: see
    /// [`Dropped::Overflow`].
    pub fn with_max_waiting(mut self, diffs: usize) -> Self {
        self.max_waiting = diffs.max(1);
        self
    }

    /// Diffs taken and not yet applied.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// Takes the feed's next frame. A diff waits for [`Self::advance`]. A
    /// reorg notice drops the diffs above its fork: the waiting ones, and by
    /// rolling the store back, the applied ones. A heartbeat changes nothing.
    ///
    /// `Hello`, `Subscribe` and `Refused` are not part of the diff stream:
    /// they come back as `Err` for the caller to deal with.
    pub fn take(&mut self, frame: Frame) -> Result<Option<Dropped>, Box<Frame>> {
        match frame {
            Frame::Diff(diff) => {
                let dropped = (self.waiting.len() >= self.max_waiting).then(|| {
                    let waiting = self.waiting.len();
                    self.waiting.clear();
                    self.store.clear();
                    Dropped::Overflow(waiting)
                });
                self.waiting.push_back(diff);
                Ok(dropped)
            }
            Frame::Reorg {
                fork_number,
                fork_hash,
            } => {
                self.waiting.retain(|diff| diff.number <= fork_number);
                Ok(match self.store.tip() {
                    // Held below the fork: nothing applied is off the chain.
                    Some((tip, _)) if tip < fork_number => None,
                    None => None,
                    Some(_) if self.store.rollback(fork_number, fork_hash) => None,
                    Some(_) => {
                        self.store.clear();
                        Some(Dropped::Reorg(fork_number))
                    }
                })
            }
            Frame::GapTooOld { .. } => {
                self.store.clear();
                Ok(Some(Dropped::Gap))
            }
            Frame::Heartbeat { .. } => Ok(None),
            other @ (Frame::Hello { .. } | Frame::Subscribe { .. } | Frame::Refused { .. }) => {
                Err(Box::new(other))
            }
        }
    }

    /// Applies the waiting diffs up to block `to`; later ones keep waiting.
    /// A diff that does not continue the store's chain drops the store and
    /// seeds it again, as in [`client`](crate::client).
    pub fn advance(&mut self, to: u64) -> Vec<Dropped> {
        let mut dropped = Vec::new();
        while self.waiting.front().is_some_and(|diff| diff.number <= to) {
            let diff = self.waiting.pop_front().expect("front");
            match continuity(&self.store, &diff) {
                Continuity::Stale => continue,
                Continuity::Break => {
                    dropped.push(Dropped::Break(diff.number));
                    self.store.clear();
                    self.store.apply(&diff);
                }
                Continuity::Extends | Continuity::Overlaps => self.store.apply(&diff),
            }
            if let Some(max_age) = self.evict_after
                && diff.number.is_multiple_of(EVICT_EVERY_BLOCKS)
            {
                self.store.evict(diff.number, max_age);
            }
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use silt_wire::{Addr, HeadLite, Word};

    use super::*;

    const SLOT: (Addr, Word) = ([7; 20], [1; 32]);

    /// Block `number` with hash `[hash; 32]` on `[parent; 32]`, writing
    /// `hash` to one slot.
    fn diff(number: u64, hash: u8, parent: u8) -> Frame {
        Frame::Diff(BlockDiff {
            span_start: number,
            number,
            hash: [hash; 32],
            parent_hash: [parent; 32],
            heads: vec![HeadLite {
                number,
                hash: [hash; 32],
                parent_hash: [parent; 32],
                timestamp: number * 12,
                basefee: [0; 32],
                gas_limit: 30_000_000,
                coinbase: [0; 20],
                prevrandao: [0; 32],
            }],
            accounts: vec![],
            storage: vec![(SLOT.0, SLOT.1, [hash; 32])],
            code: vec![],
            receipts: vec![],
            read_accounts: vec![],
            read_storage: vec![],
        })
    }

    fn reorg(fork_number: u64, fork_hash: u8) -> Frame {
        Frame::Reorg {
            fork_number,
            fork_hash: [fork_hash; 32],
        }
    }

    /// Blocks 1..=3, then block 4 as `0xbb`, replaced by `0xcc`, then
    /// block 5.
    fn feed() -> Vec<Frame> {
        vec![
            diff(1, 1, 0),
            diff(2, 2, 1),
            diff(3, 3, 2),
            diff(4, 0xbb, 3),
            reorg(3, 3),
            diff(4, 0xcc, 3),
            diff(5, 5, 0xcc),
        ]
    }

    fn slot(held: &Held) -> Option<Word> {
        held.store.slot(&SLOT.0, &SLOT.1, 0)
    }

    /// The case that stopped a run: the store is held at the height of a
    /// block that was replaced, and everything the feed sent is there to
    /// take before it advances.
    #[test]
    fn held_at_the_height_of_a_replaced_block_it_has_the_block_that_stayed() {
        let mut held = Held::new(Arc::new(Store::new(16)));
        for frame in feed() {
            assert_eq!(held.take(frame), Ok(None));
        }
        assert_eq!(held.advance(4), vec![]);
        assert_eq!(held.store.tip(), Some((4, [0xcc; 32])));
        assert_eq!(slot(&held), Some([0xcc; 32]));
        assert_eq!(held.waiting(), 1);
        assert_eq!(held.advance(5), vec![]);
        assert_eq!(held.store.tip(), Some((5, [5; 32])));
    }

    /// The notice comes after the store has applied the block it drops:
    /// rolled back.
    #[test]
    fn a_notice_for_a_block_already_applied_rolls_the_store_back() {
        let mut held = Held::new(Arc::new(Store::new(16)));
        let mut feed = feed().into_iter();
        for frame in feed.by_ref().take(4) {
            held.take(frame).unwrap();
        }
        held.advance(4);
        assert_eq!(held.store.tip(), Some((4, [0xbb; 32])));
        assert_eq!(slot(&held), Some([0xbb; 32]));

        for frame in feed {
            assert_eq!(held.take(frame), Ok(None));
        }
        assert_eq!(held.store.tip(), Some((3, [3; 32])));
        assert_eq!(slot(&held), Some([3; 32]));
        assert_eq!(held.advance(4), vec![]);
        assert_eq!(held.store.tip(), Some((4, [0xcc; 32])));
        assert_eq!(slot(&held), Some([0xcc; 32]));
    }

    /// The store is held below the fork: only waiting diffs go, nothing is
    /// dropped to cold.
    #[test]
    fn a_notice_above_the_store_only_drops_waiting_diffs() {
        let mut held = Held::new(Arc::new(Store::new(16)));
        let mut feed = feed().into_iter();
        for frame in feed.by_ref().take(4) {
            held.take(frame).unwrap();
        }
        held.advance(2);
        assert_eq!(held.waiting(), 2);
        assert_eq!(held.take(feed.next().expect("the notice")), Ok(None));
        assert_eq!(held.waiting(), 1);
        assert_eq!(held.store.tip(), Some((2, [2; 32])));
        for frame in feed {
            held.take(frame).unwrap();
        }
        assert_eq!(held.advance(5), vec![]);
        assert_eq!(held.store.tip(), Some((5, [5; 32])));
        assert_eq!(slot(&held), Some([5; 32]));
    }

    /// A reorg deeper than the journal: the store is dropped, and says so.
    #[test]
    fn a_reorg_the_journal_cannot_undo_drops_the_store() {
        let mut held = Held::new(Arc::new(Store::with_reorg_depth(16, 1)));
        for frame in [diff(1, 1, 0), diff(2, 2, 1), diff(3, 3, 2)] {
            held.take(frame).unwrap();
        }
        held.advance(3);
        assert_eq!(held.take(reorg(1, 1)), Ok(Some(Dropped::Reorg(1))));
        assert_eq!(held.store.tip(), None);
        // The new side seeds it again.
        held.take(diff(2, 0x22, 1)).unwrap();
        assert_eq!(held.advance(2), vec![]);
        assert_eq!(held.store.tip(), Some((2, [0x22; 32])));
    }

    /// A diff that does not continue the store's chain: dropped and seeded
    /// from that diff, as the head-following client does.
    #[test]
    fn a_break_drops_the_store_and_seeds_it_from_the_diff() {
        let mut held = Held::new(Arc::new(Store::new(16)));
        for frame in [diff(1, 1, 0), diff(2, 2, 1), diff(4, 4, 3)] {
            held.take(frame).unwrap();
        }
        assert_eq!(held.advance(4), vec![Dropped::Break(4)]);
        assert_eq!(held.store.tip(), Some((4, [4; 32])));
        assert_eq!(slot(&held), Some([4; 32]));
    }

    /// A consumer that never advances does not keep every diff: past the
    /// bound it loses the store and the diffs, and starts again from the
    /// newest one.
    #[test]
    fn more_diffs_than_the_bound_drop_the_store_and_the_waiting() {
        let mut held = Held::new(Arc::new(Store::new(16))).with_max_waiting(2);
        held.take(diff(1, 1, 0)).unwrap();
        held.advance(1);
        assert_eq!(held.take(diff(2, 2, 1)), Ok(None));
        assert_eq!(held.take(diff(3, 3, 2)), Ok(None));
        assert_eq!(held.take(diff(4, 4, 3)), Ok(Some(Dropped::Overflow(2))));
        assert_eq!(held.waiting(), 1);
        assert_eq!(held.store.tip(), None);
        // Nothing to hold at below the diff that is left.
        assert_eq!(held.advance(3), vec![]);
        assert_eq!(held.store.tip(), None);
        assert_eq!(held.advance(4), vec![]);
        assert_eq!(held.store.tip(), Some((4, [4; 32])));
    }

    /// A gap drops the store; heartbeats pass; handshake frames and a
    /// refusal are the caller's.
    #[test]
    fn frames_that_are_not_diffs_or_notices() {
        let mut held = Held::new(Arc::new(Store::new(16)));
        held.take(diff(1, 1, 0)).unwrap();
        held.advance(1);

        let heartbeat = Frame::Heartbeat {
            height: 1,
            spool_depth: 1,
        };
        assert_eq!(held.take(heartbeat), Ok(None));
        assert_eq!(held.store.tip(), Some((1, [1; 32])));

        let refused = Frame::Refused {
            reason: "no".into(),
        };
        assert_eq!(held.take(refused.clone()), Err(Box::new(refused)));
        assert_eq!(held.store.tip(), Some((1, [1; 32])));

        let gap = Frame::GapTooOld {
            oldest_available: 9,
        };
        assert_eq!(held.take(gap), Ok(Some(Dropped::Gap)));
        assert_eq!(held.store.tip(), None);
    }

    /// Eviction runs as diffs are applied, unless it is left to the caller.
    #[test]
    fn applied_diffs_evict_what_went_unused() {
        const OTHER: (Addr, Word) = ([9; 20], [2; 32]);
        for (evict_after, kept) in [(Some(4), false), (None, true)] {
            let store = Arc::new(Store::new(64));
            let mut held = Held::new(store.clone()).with_evict_after(evict_after);
            // A slot the diffs never touch again, last used at block 1.
            store.insert_lazy_slot(OTHER.0, OTHER.1, [5; 32], 1, store.epoch());
            for number in 1..=16u8 {
                held.take(diff(number as u64, number, number - 1)).unwrap();
            }
            assert_eq!(held.advance(16), vec![]);
            assert_eq!(store.has_slot(&OTHER.0, &OTHER.1), kept);
            // The slot every diff writes stays either way.
            assert!(store.has_slot(&SLOT.0, &SLOT.1));
        }
    }
}
