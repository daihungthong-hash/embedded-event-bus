use heapless::Deque;

#[derive(Clone, Copy, Debug, Default)]
pub struct QueueStats {
    pub received: u32,
    pub dropped: u32,
    pub current_depth: usize,
    pub high_watermark: usize,
}

pub struct EventQueue<E, const N: usize> {
    buffer: Deque<E, N>,
    stats: QueueStats,
}

impl<E, const N: usize> EventQueue<E, N> {
    pub fn new() -> Self {
        Self {
            buffer: Deque::new(),
            stats: QueueStats::default(),
        }
    }

    /// Push event using Drop Oldest policy.
    ///
    /// Returns true if an old event was dropped.
    pub fn push(&mut self, event: E) -> bool {
        assert!(N > 0);

        let dropped = if self.buffer.is_full() {
            self.buffer.pop_front();
            self.stats.dropped = self.stats.dropped.saturating_add(1);
            true
        } else {
            false
        };

        // Capacity is guaranteed after removing oldest.
        let _ = self.buffer.push_back(event);

        self.stats.received = self.stats.received.saturating_add(1);

        self.stats.current_depth = self.buffer.len();

        self.stats.high_watermark = self.stats.high_watermark.max(self.stats.current_depth);

        dropped
    }

    /// Pop oldest event.
    pub fn pop(&mut self) -> Option<E> {
        let event = self.buffer.pop_front();

        self.stats.current_depth = self.buffer.len();

        event
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.buffer.is_full()
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub const fn capacity(&self) -> usize {
        N
    }

    pub fn stats(&self) -> QueueStats {
        self.stats
    }

    pub fn clear(&mut self) {
        self.buffer.clear();
        self.stats.current_depth = 0;
    }
}

impl<E, const N: usize> Default for EventQueue<E, N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::EventQueue;

    #[test]
    fn overflow_evicts_the_oldest_item() {
        let mut queue = EventQueue::<u8, 2>::new();

        assert!(!queue.push(1));
        assert!(!queue.push(2));
        assert!(queue.push(3));

        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), None);
        assert_eq!(queue.stats().dropped, 1);
    }
}
