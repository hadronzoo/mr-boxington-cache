//! The S3-FIFO eviction policy, apart from where its queues are kept.
//!
//! S3-FIFO (Yang et al., "FIFO Queues are All You Need for Cache Eviction",
//! SOSP 2023) keeps new blobs in a small FIFO queue and the rest in a main
//! FIFO queue. Each blob counts its uses, from 0 to 3. The small queue's head
//! moves to the main queue if it was used and is evicted if not, leaving its
//! key in a ghost queue; an insert of a ghost key goes straight to the main
//! queue. The main queue's head goes back to the tail with one use fewer if
//! it was used, and is evicted if not. Blobs used once, as most build outputs
//! are, therefore leave from the small queue before they displace reused ones.
//!
//! [`Fifo`] decides what happens to each head; a metadata store fetches the
//! heads and applies its verdicts.

use super::StoreUsage;

/// The most uses a blob counts; more hits leave it at this.
pub const MAX_USES: i16 = 3;

/// How far one eviction should go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictionTarget {
    /// Evict until the small and main queues hold at most this many bytes.
    pub store_bytes: u64,
    /// Evict from the small queue while it holds more than this.
    pub small_queue_bytes: u64,
    /// Examine at most this many queue heads, so one eviction holds its
    /// transaction for a bounded time.
    pub max_examined: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Queue {
    Small,
    Main,
}

impl Queue {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::Main => "main",
        }
    }
}

/// The head of a queue, as far as the policy needs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    pub size: u64,
    pub uses: i16,
}

/// What happens to one queue head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// A used head of the small queue joins the main queue's tail, with its
    /// uses cleared so that it must be used again there to stay.
    Promote,
    /// A used head of the main queue goes back to its tail with one use fewer.
    Rotate,
    /// An unused head leaves the cache. From the small queue its key also
    /// joins the ghost queue.
    Evict,
}

/// One eviction's progress through the queues.
#[derive(Debug)]
pub struct Fifo {
    target: EvictionTarget,
    small_bytes: u64,
    main_bytes: u64,
    examined: u32,
    small_drained: bool,
    main_drained: bool,
}

impl Fifo {
    pub fn new(usage: StoreUsage, target: EvictionTarget) -> Self {
        Self {
            target,
            small_bytes: usage.small_bytes,
            main_bytes: usage.main_bytes,
            examined: 0,
            small_drained: false,
            main_drained: false,
        }
    }

    /// The queue to take the next head from, or `None` once the store fits
    /// the target, both queues are empty, or the examination budget is spent.
    pub fn next_queue(&self) -> Option<Queue> {
        if self.small_bytes + self.main_bytes <= self.target.store_bytes
            || self.examined >= self.target.max_examined
        {
            return None;
        }
        let small_over = self.small_bytes > self.target.small_queue_bytes;
        if !self.small_drained && (small_over || self.main_drained) {
            Some(Queue::Small)
        } else if !self.main_drained {
            Some(Queue::Main)
        } else {
            None
        }
    }

    /// Heads left to examine in this eviction.
    pub fn remaining(&self) -> u32 {
        self.target.max_examined - self.examined
    }

    /// Record that `queue` has no more heads to give.
    pub fn drained(&mut self, queue: Queue) {
        match queue {
            Queue::Small => self.small_drained = true,
            Queue::Main => self.main_drained = true,
        }
    }

    /// Decide the fate of `queue`'s head and account for it.
    pub fn judge(&mut self, queue: Queue, head: Head) -> Verdict {
        self.examined += 1;
        match (queue, head.uses > 0) {
            (Queue::Small, true) => {
                self.small_bytes -= head.size.min(self.small_bytes);
                self.main_bytes += head.size;
                Verdict::Promote
            }
            (Queue::Small, false) => {
                self.small_bytes -= head.size.min(self.small_bytes);
                Verdict::Evict
            }
            (Queue::Main, true) => Verdict::Rotate,
            (Queue::Main, false) => {
                self.main_bytes -= head.size.min(self.main_bytes);
                Verdict::Evict
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fifo(small_bytes: u64, main_bytes: u64, store_bytes: u64) -> Fifo {
        Fifo::new(
            StoreUsage {
                small_bytes,
                main_bytes,
                ..Default::default()
            },
            EvictionTarget {
                store_bytes,
                small_queue_bytes: 10,
                max_examined: 100,
            },
        )
    }

    #[test]
    fn does_nothing_while_the_store_fits() {
        assert_eq!(fifo(10, 90, 100).next_queue(), None);
    }

    #[test]
    fn takes_from_the_small_queue_only_while_it_is_over_its_share() {
        assert_eq!(fifo(11, 90, 100).next_queue(), Some(Queue::Small));
        assert_eq!(fifo(10, 91, 100).next_queue(), Some(Queue::Main));
    }

    #[test]
    fn takes_from_the_other_queue_once_one_is_drained() {
        let mut both = fifo(10, 91, 100);
        both.drained(Queue::Main);
        assert_eq!(both.next_queue(), Some(Queue::Small));
        both.drained(Queue::Small);
        assert_eq!(both.next_queue(), None);

        let mut small = fifo(50, 51, 100);
        small.drained(Queue::Small);
        assert_eq!(small.next_queue(), Some(Queue::Main));
    }

    #[test]
    fn promotes_a_used_small_head_to_the_main_queue() {
        let mut fifo = fifo(20, 90, 100);
        assert_eq!(
            fifo.judge(Queue::Small, Head { size: 5, uses: 1 }),
            Verdict::Promote
        );
        assert_eq!((fifo.small_bytes, fifo.main_bytes), (15, 95));
    }

    #[test]
    fn evicts_an_unused_small_head() {
        let mut fifo = fifo(20, 90, 100);
        assert_eq!(
            fifo.judge(Queue::Small, Head { size: 5, uses: 0 }),
            Verdict::Evict
        );
        assert_eq!((fifo.small_bytes, fifo.main_bytes), (15, 90));
    }

    #[test]
    fn rotates_a_used_main_head_and_evicts_an_unused_one() {
        let mut fifo = fifo(0, 120, 100);
        assert_eq!(
            fifo.judge(Queue::Main, Head { size: 30, uses: 2 }),
            Verdict::Rotate
        );
        assert_eq!(fifo.main_bytes, 120);
        assert_eq!(
            fifo.judge(Queue::Main, Head { size: 30, uses: 0 }),
            Verdict::Evict
        );
        assert_eq!(fifo.main_bytes, 90);
        assert_eq!(fifo.next_queue(), None);
    }

    #[test]
    fn stops_after_examining_its_budget() {
        let mut fifo = fifo(0, 120, 100);
        for _ in 0..100 {
            assert_eq!(fifo.next_queue(), Some(Queue::Main));
            fifo.judge(Queue::Main, Head { size: 1, uses: 3 });
        }
        assert_eq!(fifo.remaining(), 0);
        assert_eq!(fifo.next_queue(), None);
    }
}
