use crate::filter::TopicFilter;
use crate::types::MessageRecord;
use std::collections::VecDeque;
use std::sync::Arc;

/// Default maximum message count per broker stream ring buffer.
pub const DEFAULT_RING_MAX_MESSAGES: usize = 2_000;
/// Default maximum cumulative payload bytes per broker stream ring buffer (32 MB).
pub const DEFAULT_RING_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Dual-bounded FIFO ring buffer (count cap AND byte cap) with non-blocking Pause snapshot support.
///
/// While paused:
/// - Live incoming messages continue to be ingested and FIFO-evicted in the live buffer,
///   incrementing `buffered_while_paused`.
/// - The frozen snapshot taken at pause time remains pinned (zero payload copies via `Arc`)
///   until `set_paused(false)` is called.
#[derive(Debug)]
pub struct MessageRing {
    max_messages: usize,
    max_bytes: usize,
    entries: VecDeque<Arc<MessageRecord>>,
    current_bytes: usize,
    total_received: u64,
    evicted_count: u64,
    paused: bool,
    buffered_while_paused: u64,
    frozen_snapshot: Option<Vec<Arc<MessageRecord>>>,
}

impl Default for MessageRing {
    fn default() -> Self {
        Self::new(DEFAULT_RING_MAX_MESSAGES, DEFAULT_RING_MAX_BYTES)
    }
}

impl MessageRing {
    pub fn new(max_messages: usize, max_bytes: usize) -> Self {
        let max_messages = max_messages.max(1);
        let max_bytes = max_bytes.max(1);
        Self {
            max_messages,
            max_bytes,
            entries: VecDeque::with_capacity(max_messages.min(2048)),
            current_bytes: 0,
            total_received: 0,
            evicted_count: 0,
            paused: false,
            buffered_while_paused: 0,
            frozen_snapshot: None,
        }
    }

    /// Push a message into the ring, enforcing both count and byte budgets via FIFO eviction.
    pub fn push(&mut self, record: MessageRecord) -> Arc<MessageRecord> {
        let arc = Arc::new(record);
        self.push_arc(Arc::clone(&arc));
        arc
    }

    /// Push a pre-wrapped `Arc<MessageRecord>` into the ring.
    pub fn push_arc(&mut self, record: Arc<MessageRecord>) {
        self.total_received = self.total_received.saturating_add(1);
        if self.paused {
            self.buffered_while_paused = self.buffered_while_paused.saturating_add(1);
        }

        let msg_bytes = record_byte_weight(&record);

        // A single record larger than the whole byte budget can never fit: reject only that
        // record (counted as evicted) and keep every existing valid entry untouched.
        if msg_bytes > self.max_bytes {
            self.evicted_count = self.evicted_count.saturating_add(1);
            return;
        }

        while self.entries.len() >= self.max_messages
            || self.current_bytes.saturating_add(msg_bytes) > self.max_bytes
        {
            if let Some(old) = self.entries.pop_front() {
                self.current_bytes = self
                    .current_bytes
                    .saturating_sub(record_byte_weight(&old));
                self.evicted_count = self.evicted_count.saturating_add(1);
            } else {
                break;
            }
        }

        self.current_bytes = self.current_bytes.saturating_add(msg_bytes);
        self.entries.push_back(record);
    }

    /// Update limits dynamically, immediately evicting oldest messages if needed.
    pub fn set_limits(&mut self, max_messages: usize, max_bytes: usize) {
        self.max_messages = max_messages.max(1);
        self.max_bytes = max_bytes.max(1);
        while self.entries.len() > self.max_messages || self.current_bytes > self.max_bytes {
            if let Some(old) = self.entries.pop_front() {
                self.current_bytes = self
                    .current_bytes
                    .saturating_sub(record_byte_weight(&old));
                self.evicted_count = self.evicted_count.saturating_add(1);
            } else {
                break;
            }
        }
    }

    /// Enter or exit Pause mode.
    ///
    /// Entering Pause pins a frozen `Arc` snapshot of the current ring without copying payloads.
    /// Exiting Pause drops the frozen snapshot and resets `buffered_while_paused`.
    pub fn set_paused(&mut self, paused: bool) {
        if paused == self.paused {
            return;
        }
        if paused {
            self.frozen_snapshot = Some(self.entries.iter().cloned().collect());
            self.buffered_while_paused = 0;
            self.paused = true;
        } else {
            self.frozen_snapshot = None;
            self.buffered_while_paused = 0;
            self.paused = false;
        }
    }

    pub fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn buffered_while_paused(&self) -> u64 {
        self.buffered_while_paused
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.current_bytes
    }

    pub fn max_messages(&self) -> usize {
        self.max_messages
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn total_received(&self) -> u64 {
        self.total_received
    }

    pub fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    /// Return up to `limit` newest messages from the visible view (frozen snapshot while paused,
    /// live ring otherwise), ordered oldest-to-newest within the tail.
    pub fn visible_tail(&self, limit: usize) -> Vec<MessageRecord> {
        if limit == 0 {
            return Vec::new();
        }
        if let Some(frozen) = &self.frozen_snapshot {
            let start = frozen.len().saturating_sub(limit);
            return frozen[start..].iter().map(|r| (**r).clone()).collect();
        }
        let start = self.entries.len().saturating_sub(limit);
        self.entries
            .iter()
            .skip(start)
            .map(|r| (**r).clone())
            .collect()
    }

    /// Return up to `limit` newest visible messages matching `filter`, ordered oldest-to-newest.
    pub fn visible_filtered(&self, filter: &TopicFilter, limit: usize) -> Vec<MessageRecord> {
        if limit == 0 {
            return Vec::new();
        }
        if filter.is_all() {
            return self.visible_tail(limit);
        }

        let mut matched: Vec<MessageRecord> = Vec::with_capacity(limit.min(256));
        if let Some(frozen) = &self.frozen_snapshot {
            for r in frozen.iter().rev() {
                if filter.matches_message(r) {
                    matched.push((**r).clone());
                    if matched.len() >= limit {
                        break;
                    }
                }
            }
        } else {
            for r in self.entries.iter().rev() {
                if filter.matches_message(r) {
                    matched.push((**r).clone());
                    if matched.len() >= limit {
                        break;
                    }
                }
            }
        }

        matched.reverse();
        matched
    }

    /// Clear all buffered messages (including any frozen snapshot).
    pub fn clear(&mut self) {
        self.entries.clear();
        self.current_bytes = 0;
        self.buffered_while_paused = 0;
        if self.paused {
            self.frozen_snapshot = Some(Vec::new());
        }
    }
}

#[inline]
fn record_byte_weight(record: &MessageRecord) -> usize {
    record.size_bytes.max(record.payload_text.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PayloadEncoding;

    fn make_msg(id: u64, topic: &str, size_bytes: usize) -> MessageRecord {
        MessageRecord {
            id,
            broker_id: "b1".to_string(),
            topic: topic.to_string(),
            ts_ms: 1_700_000_000_000 + id as i64,
            qos: 0,
            retain: false,
            outgoing: false,
            size_bytes,
            encoding: PayloadEncoding::Utf8,
            payload_text: "x".repeat(size_bytes.min(16)),
            payload_hex: None,
            v5: None,
        }
    }

    #[test]
    fn evicts_fifo_by_count_cap() {
        let mut ring = MessageRing::new(3, 1024 * 1024);
        for i in 1..=5 {
            ring.push(make_msg(i, "sensor/a", 10));
        }
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.evicted_count(), 2);
        let ids: Vec<u64> = ring.visible_tail(10).into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![3, 4, 5]);
    }

    #[test]
    fn evicts_fifo_by_byte_cap() {
        let mut ring = MessageRing::new(100, 100);
        for i in 1..=5 {
            ring.push(make_msg(i, "sensor/a", 40));
        }
        assert!(ring.bytes() <= 100);
        assert_eq!(ring.len(), 2);
        assert_eq!(ring.bytes(), 80);
        let ids: Vec<u64> = ring.visible_tail(10).into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![4, 5]);
    }

    #[test]
    fn oversized_single_message_does_not_wipe_existing_ring() {
        let mut ring = MessageRing::new(100, 100);
        ring.push(make_msg(1, "a", 30));
        ring.push(make_msg(2, "a", 30));
        assert_eq!(ring.evicted_count(), 0);

        ring.push(make_msg(3, "a", 500));

        assert_eq!(ring.len(), 2);
        assert_eq!(ring.bytes(), 60);
        assert_eq!(ring.evicted_count(), 1);
        assert_eq!(ring.total_received(), 3);
        let ids: Vec<u64> = ring.visible_tail(10).into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![1, 2]);
    }

    #[test]
    fn pause_freezes_snapshot_while_counting_live_arrivals() {
        let mut ring = MessageRing::new(3, 1024 * 1024);
        ring.push(make_msg(1, "a", 10));
        ring.push(make_msg(2, "a", 10));

        ring.set_paused(true);
        assert!(ring.is_paused());
        assert_eq!(ring.buffered_while_paused(), 0);

        // Push 5 new messages while paused — live ring wraps completely, frozen snapshot stays intact!
        for i in 3..=7 {
            ring.push(make_msg(i, "a", 10));
        }

        assert_eq!(ring.buffered_while_paused(), 5);
        let frozen_ids: Vec<u64> = ring.visible_tail(10).into_iter().map(|m| m.id).collect();
        assert_eq!(frozen_ids, vec![1, 2]);

        // Resume switches immediately to latest live state
        ring.set_paused(false);
        assert!(!ring.is_paused());
        assert_eq!(ring.buffered_while_paused(), 0);
        let live_ids: Vec<u64> = ring.visible_tail(10).into_iter().map(|m| m.id).collect();
        assert_eq!(live_ids, vec![5, 6, 7]);
    }
}
