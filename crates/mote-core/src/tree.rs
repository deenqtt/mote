use crate::diff::{compute_diff, extract_numeric_fields, make_text_preview, DEFAULT_PREVIEW_MAX_CHARS};
use crate::filter::TopicFilter;
use crate::types::{
    MessageRecord, PayloadEncoding, SparklineSeries, TopicInspectorData, TopicNodeSnapshot,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};

/// Default hard cap on unique topic nodes per broker connection.
pub const DEFAULT_MAX_NODES: usize = 10_000;
/// Default maximum direct child segments per parent before routing into `<overflow>`.
pub const DEFAULT_MAX_SIBLINGS: usize = 2_000;
/// Default per-node inline payload byte cap (64 KB) so TopicTree never leaks RAM past budget.
pub const DEFAULT_MAX_INLINE_PAYLOAD_BYTES: usize = 64 * 1024;
/// Default unified inline payload byte budget across the entire TopicTree (32 MB).
pub const DEFAULT_MAX_TOTAL_INLINE_BYTES: usize = 32 * 1024 * 1024;
/// Maximum points stored per sparkline series.
pub const SPARKLINE_CAPACITY: usize = 60;
/// Maximum numeric JSON leaf fields tracked per topic node.
pub const MAX_SPARKLINE_FIELDS_PER_NODE: usize = 8;
/// Synthetic segment name for sibling-fanout / cap overflow buckets.
pub const OVERFLOW_SEGMENT: &str = "<overflow>";

const EMA_ALPHA: f32 = 0.3;
const RATE_WINDOW_MS: i64 = 1_000;
const RATE_DECAY_IDLE_MS: i64 = 5_000;
const MAX_TREE_HEX_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, Default)]
struct RateTracker {
    window_start_ms: i64,
    window_count: u32,
    ema_rate: f32,
    last_live_ts_ms: i64,
}

impl RateTracker {
    fn record(&mut self, ts_ms: i64) {
        if self.window_start_ms == 0 {
            self.window_start_ms = ts_ms;
            self.window_count = 1;
            self.last_live_ts_ms = ts_ms;
            return;
        }

        let elapsed = ts_ms.saturating_sub(self.window_start_ms);
        if elapsed >= RATE_WINDOW_MS {
            let inst = self.window_count as f32 / (elapsed as f32 / 1000.0);
            self.ema_rate = if self.ema_rate == 0.0 {
                inst
            } else {
                EMA_ALPHA * inst + (1.0 - EMA_ALPHA) * self.ema_rate
            };
            self.window_start_ms = ts_ms;
            self.window_count = 1;
        } else {
            self.window_count = self.window_count.saturating_add(1);
        }
        self.last_live_ts_ms = self.last_live_ts_ms.max(ts_ms);
    }

    fn current_rate(&self, now_ms: i64) -> f32 {
        if self.last_live_ts_ms == 0 {
            return 0.0;
        }
        let idle = now_ms.saturating_sub(self.last_live_ts_ms);
        if idle > RATE_DECAY_IDLE_MS {
            return 0.0;
        }
        if self.ema_rate > 0.0 {
            if idle > RATE_WINDOW_MS {
                let decay = 1.0 - (idle as f32 / RATE_DECAY_IDLE_MS as f32);
                (self.ema_rate * decay.max(0.0)).max(0.0)
            } else {
                self.ema_rate
            }
        } else {
            let elapsed_ms = now_ms.saturating_sub(self.window_start_ms).max(250);
            self.window_count as f32 / (elapsed_ms as f32 / 1000.0)
        }
    }
}

#[derive(Debug)]
struct TopicNode {
    id: usize,
    parent: Option<usize>,
    segment: String,
    full_topic: String,
    is_overflow: bool,
    children: HashMap<String, usize>,
    overflow_child: Option<usize>,
    overflow_unique_count: u64,
    message_count: u64,
    rate: RateTracker,
    last_ts_ms: i64,
    last_access_seq: u64,
    retain: bool,
    qos: u8,
    encoding: PayloadEncoding,
    preview: String,
    latest: Option<MessageRecord>,
    previous: Option<MessageRecord>,
    inline_bytes: usize,
    sparklines: BTreeMap<String, VecDeque<f64>>,
    alive: bool,
}

impl TopicNode {
    fn new(
        id: usize,
        parent: Option<usize>,
        segment: String,
        full_topic: String,
        is_overflow: bool,
        access_seq: u64,
    ) -> Self {
        Self {
            id,
            parent,
            segment,
            full_topic,
            is_overflow,
            children: HashMap::new(),
            overflow_child: None,
            overflow_unique_count: 0,
            message_count: 0,
            rate: RateTracker::default(),
            last_ts_ms: 0,
            last_access_seq: access_seq,
            retain: false,
            qos: 0,
            encoding: PayloadEncoding::Utf8,
            preview: String::new(),
            latest: None,
            previous: None,
            inline_bytes: 0,
            sparklines: BTreeMap::new(),
            alive: true,
        }
    }

    fn is_leaf(&self) -> bool {
        self.children.is_empty() && self.overflow_child.is_none()
    }
}

/// Bounded hierarchical MQTT TopicTree with:
/// - 10,000-node global cap + stale non-retained LRU leaf eviction
/// - 2,000-sibling per-parent fanout `<overflow>` bucket
/// - Unified inline payload byte cap (`<= 64 KB` per node + global budget)
/// - Retained-burst isolation (retained messages do NOT inflate live `msg/s` or sparklines)
/// - 60-point numeric sparkline ring per numeric JSON leaf field
#[derive(Debug)]
pub struct TopicTree {
    max_nodes: usize,
    max_siblings: usize,
    max_inline_payload_bytes: usize,
    max_total_inline_bytes: usize,
    nodes: Vec<TopicNode>,
    free_slots: Vec<usize>,
    topic_index: HashMap<String, usize>,
    /// Min-heap of `(last_access_seq, node_id)` for O(log N) stale non-retained LRU leaf eviction.
    eviction_heap: BinaryHeap<Reverse<(u64, usize)>>,
    access_seq: u64,
    live_node_count: usize,
    total_inline_bytes: usize,
    total_messages: u64,
    global_rate: RateTracker,
    last_ts_ms: i64,
    capped: bool,
}

impl Default for TopicTree {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_NODES, DEFAULT_MAX_SIBLINGS)
    }
}

impl TopicTree {
    pub fn new(max_nodes: usize, max_siblings: usize) -> Self {
        Self::with_limits(
            max_nodes,
            max_siblings,
            DEFAULT_MAX_INLINE_PAYLOAD_BYTES,
            DEFAULT_MAX_TOTAL_INLINE_BYTES,
        )
    }

    pub fn with_limits(
        max_nodes: usize,
        max_siblings: usize,
        max_inline_payload_bytes: usize,
        max_total_inline_bytes: usize,
    ) -> Self {
        let root = TopicNode::new(0, None, String::new(), String::new(), false, 0);
        Self {
            max_nodes: max_nodes.max(1),
            max_siblings: max_siblings.max(1),
            max_inline_payload_bytes: max_inline_payload_bytes.max(128),
            max_total_inline_bytes: max_total_inline_bytes.max(1024),
            nodes: vec![root],
            free_slots: Vec::new(),
            topic_index: HashMap::new(),
            eviction_heap: BinaryHeap::new(),
            access_seq: 0,
            live_node_count: 0,
            total_inline_bytes: 0,
            total_messages: 0,
            global_rate: RateTracker::default(),
            last_ts_ms: 0,
            capped: false,
        }
    }

    /// Ingest a message into the topic tree.
    ///
    /// Messages with `record.retain == true` are isolated from live `msg/s` EMA rates and
    /// sparklines so initial retained bursts on `#` do not pollute live metrics.
    pub fn ingest(&mut self, record: &MessageRecord) {
        let count_for_metrics = !record.retain;
        self.ingest_with_options(record, count_for_metrics);
    }

    /// Ingest a message with explicit control over whether it contributes to live `msg/s` and sparklines.
    pub fn ingest_with_options(&mut self, record: &MessageRecord, count_for_metrics: bool) {
        self.total_messages = self.total_messages.saturating_add(1);
        self.last_ts_ms = self.last_ts_ms.max(record.ts_ms);
        if count_for_metrics {
            self.global_rate.record(record.ts_ms);
        }

        self.access_seq = self.access_seq.saturating_add(1);
        let seq = self.access_seq;

        let target_id = if let Some(&existing_id) = self.topic_index.get(&record.topic) {
            if self.nodes[existing_id].alive {
                existing_id
            } else {
                self.resolve_or_insert_path(&record.topic, seq)
            }
        } else {
            self.resolve_or_insert_path(&record.topic, seq)
        };

        self.update_node(target_id, record, count_for_metrics, seq);
        self.enforce_total_inline_budget(target_id);
    }

    fn resolve_or_insert_path(&mut self, full_topic: &str, seq: u64) -> usize {
        let segments: Vec<&str> = full_topic.split('/').collect();
        let mut current_id = 0usize; // root
        let mut built_topic = String::with_capacity(full_topic.len());

        for (idx, &seg) in segments.iter().enumerate() {
            if idx > 0 {
                built_topic.push('/');
            }
            built_topic.push_str(seg);

            if let Some(&child_id) = self.nodes[current_id].children.get(seg) {
                self.nodes[child_id].last_access_seq = seq;
                current_id = child_id;
                continue;
            }

            // 1. Per-parent sibling fanout guard
            if self.nodes[current_id].children.len() >= self.max_siblings {
                self.capped = true;
                return self.get_or_create_overflow(current_id, seq);
            }

            // 2. Global node cap guard with stale non-retained LRU eviction
            if self.live_node_count >= self.max_nodes && !self.evict_one_stale_leaf(current_id) {
                self.capped = true;
                return self.get_or_create_overflow(current_id, seq);
            }

            let new_id = self.alloc_node(
                Some(current_id),
                seg.to_string(),
                built_topic.clone(),
                false,
                seq,
            );
            self.nodes[current_id]
                .children
                .insert(seg.to_string(), new_id);
            self.topic_index.insert(built_topic.clone(), new_id);
            current_id = new_id;
        }

        current_id
    }

    fn get_or_create_overflow(&mut self, parent_id: usize, seq: u64) -> usize {
        if let Some(ov_id) = self.nodes[parent_id].overflow_child {
            self.nodes[ov_id].overflow_unique_count =
                self.nodes[ov_id].overflow_unique_count.saturating_add(1);
            self.nodes[ov_id].last_access_seq = seq;
            return ov_id;
        }

        let parent_topic = self.nodes[parent_id].full_topic.clone();
        let ov_topic = if parent_topic.is_empty() {
            OVERFLOW_SEGMENT.to_string()
        } else {
            format!("{parent_topic}/{OVERFLOW_SEGMENT}")
        };

        let ov_id = self.alloc_node(
            Some(parent_id),
            OVERFLOW_SEGMENT.to_string(),
            ov_topic,
            true,
            seq,
        );
        self.nodes[ov_id].overflow_unique_count = 1;
        self.nodes[parent_id].overflow_child = Some(ov_id);
        ov_id
    }

    fn alloc_node(
        &mut self,
        parent: Option<usize>,
        segment: String,
        full_topic: String,
        is_overflow: bool,
        seq: u64,
    ) -> usize {
        self.live_node_count += 1;
        if let Some(slot) = self.free_slots.pop() {
            self.nodes[slot] = TopicNode::new(slot, parent, segment, full_topic, is_overflow, seq);
            slot
        } else {
            let id = self.nodes.len();
            self.nodes
                .push(TopicNode::new(id, parent, segment, full_topic, is_overflow, seq));
            id
        }
    }

    /// Evict the least-recently-used stale non-retained leaf node that is not an ancestor of `protected_id`.
    fn evict_one_stale_leaf(&mut self, protected_id: usize) -> bool {
        let mut requeue = Vec::new();
        let mut evicted = false;

        while let Some(Reverse((recorded_seq, node_id))) = self.eviction_heap.pop() {
            if node_id == 0 || node_id >= self.nodes.len() {
                continue;
            }
            let node = &self.nodes[node_id];
            if !node.alive || node.retain || node.is_overflow || !node.is_leaf() {
                continue;
            }
            if node.last_access_seq != recorded_seq {
                // Outdated heap entry; push fresh timestamp and keep searching.
                self.eviction_heap
                    .push(Reverse((node.last_access_seq, node_id)));
                continue;
            }
            if self.is_ancestor_or_same(node_id, protected_id) {
                requeue.push(Reverse((recorded_seq, node_id)));
                continue;
            }

            self.remove_leaf_and_prune_empty(node_id, protected_id);
            evicted = true;
            break;
        }

        for item in requeue {
            self.eviction_heap.push(item);
        }

        evicted
    }

    fn is_ancestor_or_same(&self, candidate: usize, mut descendant: usize) -> bool {
        while descendant != 0 {
            if descendant == candidate {
                return true;
            }
            match self.nodes[descendant].parent {
                Some(p) => descendant = p,
                None => break,
            }
        }
        candidate == 0
    }

    fn remove_leaf_and_prune_empty(&mut self, mut node_id: usize, protected_id: usize) {
        while node_id != 0 && node_id != protected_id {
            let (parent_id, seg, full_topic, bytes_freed, is_overflow) = {
                let n = &self.nodes[node_id];
                if !n.alive || !n.is_leaf() {
                    break;
                }
                (
                    n.parent,
                    n.segment.clone(),
                    n.full_topic.clone(),
                    n.inline_bytes,
                    n.is_overflow,
                )
            };

            self.total_inline_bytes = self.total_inline_bytes.saturating_sub(bytes_freed);
            if !is_overflow {
                self.topic_index.remove(&full_topic);
            }

            if let Some(pid) = parent_id {
                if is_overflow {
                    if self.nodes[pid].overflow_child == Some(node_id) {
                        self.nodes[pid].overflow_child = None;
                    }
                } else {
                    self.nodes[pid].children.remove(&seg);
                }
            }

            {
                let n = &mut self.nodes[node_id];
                n.alive = false;
                n.latest = None;
                n.previous = None;
                n.sparklines.clear();
                n.inline_bytes = 0;
            }
            self.free_slots.push(node_id);
            self.live_node_count = self.live_node_count.saturating_sub(1);

            // Prune now-empty intermediate parent only if it holds no messages of its own
            if let Some(pid) = parent_id {
                if pid != 0
                    && pid != protected_id
                    && self.nodes[pid].alive
                    && self.nodes[pid].is_leaf()
                    && self.nodes[pid].message_count == 0
                {
                    node_id = pid;
                    continue;
                }
            }
            break;
        }
    }

    fn update_node(
        &mut self,
        node_id: usize,
        record: &MessageRecord,
        count_for_metrics: bool,
        seq: u64,
    ) {
        let bounded = bound_record_for_tree(record, self.max_inline_payload_bytes);
        let preview = if record.encoding == PayloadEncoding::Binary {
            format!("[binary {} B]", record.size_bytes)
        } else {
            make_text_preview(&bounded.payload_text, DEFAULT_PREVIEW_MAX_CHARS)
        };

        let extracted_nums = if count_for_metrics && !self.nodes[node_id].is_overflow {
            extract_numeric_fields(&bounded.payload_text, bounded.encoding)
        } else {
            Vec::new()
        };

        let old_bytes = self.nodes[node_id].inline_bytes;
        let max_inline = self.max_inline_payload_bytes;

        {
            let node = &mut self.nodes[node_id];
            node.message_count = node.message_count.saturating_add(1);
            node.last_ts_ms = node.last_ts_ms.max(record.ts_ms);
            node.last_access_seq = seq;
            node.retain = record.retain;
            node.qos = record.qos;
            node.encoding = record.encoding;
            node.preview = preview;

            if count_for_metrics {
                node.rate.record(record.ts_ms);
            }

            // Rotate latest -> previous, keeping combined inline payload within per-node cap
            let prev = node.latest.take();
            let next_weight = record_inline_bytes(&bounded);
            node.previous = prev.filter(|p| {
                record_inline_bytes(p).saturating_add(next_weight) <= max_inline.saturating_mul(2)
            });
            node.latest = Some(bounded);

            node.inline_bytes = node.latest.as_ref().map_or(0, record_inline_bytes)
                + node.previous.as_ref().map_or(0, record_inline_bytes);

            // Append sparkline samples (live traffic only)
            for (field, val) in extracted_nums {
                if !node.sparklines.contains_key(&field)
                    && node.sparklines.len() >= MAX_SPARKLINE_FIELDS_PER_NODE
                {
                    continue;
                }
                let ring = node
                    .sparklines
                    .entry(field)
                    .or_insert_with(|| VecDeque::with_capacity(SPARKLINE_CAPACITY));
                if ring.len() >= SPARKLINE_CAPACITY {
                    ring.pop_front();
                }
                ring.push_back(val);
            }
        }

        let new_bytes = self.nodes[node_id].inline_bytes;
        self.total_inline_bytes = self
            .total_inline_bytes
            .saturating_sub(old_bytes)
            .saturating_add(new_bytes);

        if !self.nodes[node_id].retain
            && !self.nodes[node_id].is_overflow
            && self.nodes[node_id].is_leaf()
        {
            self.eviction_heap.push(Reverse((seq, node_id)));
        }
    }

    fn enforce_total_inline_budget(&mut self, protected_id: usize) {
        if self.total_inline_bytes <= self.max_total_inline_bytes {
            return;
        }

        // First pass: drop `previous` snapshots from oldest nodes to reclaim RAM without losing `latest`.
        let mut candidates: Vec<(u64, usize)> = self
            .nodes
            .iter()
            .filter(|n| n.alive && n.id != 0 && n.id != protected_id && n.previous.is_some())
            .map(|n| (n.last_access_seq, n.id))
            .collect();
        candidates.sort_unstable_by_key(|&(seq, _)| seq);

        for (_, nid) in candidates {
            if self.total_inline_bytes <= self.max_total_inline_bytes {
                return;
            }
            if let Some(prev) = self.nodes[nid].previous.take() {
                let freed = record_inline_bytes(&prev);
                self.nodes[nid].inline_bytes = self.nodes[nid].inline_bytes.saturating_sub(freed);
                self.total_inline_bytes = self.total_inline_bytes.saturating_sub(freed);
            }
        }

        // Second pass: if still over budget, drop `latest` payload bodies on oldest nodes (keeping preview/metadata).
        if self.total_inline_bytes > self.max_total_inline_bytes {
            let mut latest_candidates: Vec<(u64, usize)> = self
                .nodes
                .iter()
                .filter(|n| n.alive && n.id != 0 && n.id != protected_id && n.inline_bytes > 0)
                .map(|n| (n.last_access_seq, n.id))
                .collect();
            latest_candidates.sort_unstable_by_key(|&(seq, _)| seq);

            for (_, nid) in latest_candidates {
                if self.total_inline_bytes <= self.max_total_inline_bytes {
                    break;
                }
                let freed = self.nodes[nid].inline_bytes;
                self.nodes[nid].latest = None;
                self.nodes[nid].previous = None;
                self.nodes[nid].inline_bytes = 0;
                self.total_inline_bytes = self.total_inline_bytes.saturating_sub(freed);
            }
        }
    }

    /// Build a hierarchical tree snapshot (optionally filtered).
    pub fn snapshot(&self, filter: Option<&TopicFilter>) -> Vec<TopicNodeSnapshot> {
        let now_ms = self.last_ts_ms.max(chrono::Utc::now().timestamp_millis());
        self.build_children_snapshots(0, filter, now_ms)
    }

    fn build_children_snapshots(
        &self,
        parent_id: usize,
        filter: Option<&TopicFilter>,
        now_ms: i64,
    ) -> Vec<TopicNodeSnapshot> {
        let parent = &self.nodes[parent_id];
        let mut child_ids: Vec<(&str, usize)> = parent
            .children
            .iter()
            .map(|(k, &v)| (k.as_str(), v))
            .collect();
        child_ids.sort_unstable_by(|a, b| a.0.cmp(b.0));

        let mut out = Vec::new();
        for (_, cid) in child_ids {
            if let Some(snap) = self.build_node_snapshot(cid, filter, now_ms) {
                out.push(snap);
            }
        }

        if let Some(ov_id) = parent.overflow_child {
            if let Some(snap) = self.build_node_snapshot(ov_id, filter, now_ms) {
                out.push(snap);
            }
        }

        out
    }

    fn build_node_snapshot(
        &self,
        node_id: usize,
        filter: Option<&TopicFilter>,
        now_ms: i64,
    ) -> Option<TopicNodeSnapshot> {
        let node = &self.nodes[node_id];
        if !node.alive {
            return None;
        }

        let children = self.build_children_snapshots(node_id, filter, now_ms);
        let segment = if node.is_overflow {
            format!("<overflow (+{} topics)>", node.overflow_unique_count)
        } else {
            node.segment.clone()
        };

        let snap = TopicNodeSnapshot {
            segment,
            full_topic: node.full_topic.clone(),
            message_count: node.message_count,
            msg_per_sec: node.rate.current_rate(now_ms),
            last_ts_ms: node.last_ts_ms,
            retain: node.retain,
            qos: node.qos,
            encoding: node.encoding,
            preview: node.preview.clone(),
            is_overflow: node.is_overflow,
            children,
        };

        if let Some(f) = filter {
            if !f.is_all() && snap.children.is_empty() {
                let payload_ref = node
                    .latest
                    .as_ref()
                    .map_or(snap.preview.as_str(), |r| r.payload_text.as_str());
                if !f.matches_topic_and_payload(&snap.full_topic, payload_ref) {
                    return None;
                }
            }
        }

        Some(snap)
    }

    /// Build full inspector data (latest, previous, structured JSON diff, sparklines) for a topic.
    pub fn inspect(&self, full_topic: &str) -> Option<TopicInspectorData> {
        let &node_id = self.topic_index.get(full_topic)?;
        let node = &self.nodes[node_id];
        if !node.alive {
            return None;
        }

        let diff = match (&node.previous, &node.latest) {
            (Some(prev), Some(next)) => compute_diff(prev, next),
            _ => Vec::new(),
        };

        let sparklines: Vec<SparklineSeries> = node
            .sparklines
            .iter()
            .filter_map(|(field, ring)| {
                if ring.is_empty() {
                    return None;
                }
                let points: Vec<f64> = ring.iter().copied().collect();
                let mut min = f64::INFINITY;
                let mut max = f64::NEG_INFINITY;
                let mut sum = 0.0;
                for &p in &points {
                    if p < min {
                        min = p;
                    }
                    if p > max {
                        max = p;
                    }
                    sum += p;
                }
                let latest = *points.last().unwrap_or(&0.0);
                let avg = sum / points.len() as f64;
                Some(SparklineSeries {
                    field: field.clone(),
                    points,
                    min,
                    max,
                    avg,
                    latest,
                })
            })
            .collect();

        Some(TopicInspectorData {
            topic: node.full_topic.clone(),
            latest: node.latest.clone(),
            previous: node.previous.clone(),
            diff,
            sparklines,
            history_count: node.message_count as usize,
        })
    }

    /// List all known retained topics matching `prefix` (exact or subtree).
    pub fn retained_topics_under(&self, prefix: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .nodes
            .iter()
            .filter(|n| {
                n.alive
                    && !n.is_overflow
                    && n.retain
                    && (n.full_topic == prefix
                        || n.full_topic
                            .strip_prefix(prefix)
                            .is_some_and(|rest| rest.starts_with('/')))
            })
            .map(|n| n.full_topic.clone())
            .collect();
        out.sort();
        out
    }

    /// Prune stale non-retained leaf nodes older than `cutoff_ts_ms`. Returns number of removed nodes.
    pub fn prune_stale(&mut self, cutoff_ts_ms: i64) -> usize {
        let stale_ids: Vec<usize> = self
            .nodes
            .iter()
            .filter(|n| {
                n.alive
                    && n.id != 0
                    && !n.retain
                    && !n.is_overflow
                    && n.is_leaf()
                    && n.last_ts_ms > 0
                    && n.last_ts_ms < cutoff_ts_ms
            })
            .map(|n| n.id)
            .collect();

        let before = self.live_node_count;
        for id in stale_ids {
            self.remove_leaf_and_prune_empty(id, 0);
        }
        if self.live_node_count < self.max_nodes {
            self.capped = false;
        }
        before.saturating_sub(self.live_node_count)
    }

    pub fn node_count(&self) -> usize {
        self.live_node_count
    }

    pub fn is_capped(&self) -> bool {
        self.capped
    }

    pub fn inline_bytes(&self) -> usize {
        self.total_inline_bytes
    }

    pub fn total_messages(&self) -> u64 {
        self.total_messages
    }

    pub fn global_msg_per_sec(&self, now_ms: i64) -> f32 {
        self.global_rate.current_rate(now_ms)
    }

    pub fn clear(&mut self) {
        let root = TopicNode::new(0, None, String::new(), String::new(), false, 0);
        self.nodes.clear();
        self.nodes.push(root);
        self.free_slots.clear();
        self.topic_index.clear();
        self.eviction_heap.clear();
        self.access_seq = 0;
        self.live_node_count = 0;
        self.total_inline_bytes = 0;
        self.total_messages = 0;
        self.global_rate = RateTracker::default();
        self.last_ts_ms = 0;
        self.capped = false;
    }
}

fn bound_record_for_tree(record: &MessageRecord, max_inline_bytes: usize) -> MessageRecord {
    let mut bounded = record.clone();

    if bounded.payload_text.len() > max_inline_bytes {
        let mut end = max_inline_bytes;
        while end > 0 && !bounded.payload_text.is_char_boundary(end) {
            end -= 1;
        }
        bounded.payload_text.truncate(end);
    }

    if let Some(hex) = &mut bounded.payload_hex {
        let hex_cap = max_inline_bytes.min(MAX_TREE_HEX_BYTES);
        if hex.len() > hex_cap {
            let mut end = hex_cap;
            while end > 0 && !hex.is_char_boundary(end) {
                end -= 1;
            }
            hex.truncate(end);
        }
    }

    bounded
}

fn record_inline_bytes(record: &MessageRecord) -> usize {
    record.payload_text.len() + record.payload_hex.as_ref().map_or(0, |h| h.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::build_message_record;

    fn msg(id: u64, topic: &str, ts_ms: i64, retain: bool, payload: &[u8]) -> MessageRecord {
        build_message_record(id, "b1", topic, ts_ms, 0, retain, false, payload, None)
    }

    #[test]
    fn sibling_fanout_routes_excess_to_overflow_bucket() {
        let mut tree = TopicTree::new(10_000, 5);
        for i in 0..20 {
            let topic = format!("telemetry/uuid-{i:04}");
            tree.ingest(&msg(i as u64, &topic, 1_700_000_000_000 + i as i64, false, b"1"));
        }

        // 1 parent ("telemetry") + 5 direct children + 1 <overflow> bucket = 7 nodes
        assert_eq!(tree.node_count(), 7);
        let snap = tree.snapshot(None);
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].children.len(), 6);
        let overflow = snap[0].children.last().unwrap();
        assert!(overflow.is_overflow);
        assert!(overflow.segment.contains("+15 topics"));
    }

    #[test]
    fn global_cap_evicts_stale_non_retained_leaves_before_capping() {
        let mut tree = TopicTree::new(10, 100);
        // Fill 10 unique single-segment non-retained topics
        for i in 0..10 {
            let topic = format!("t{i}");
            tree.ingest(&msg(i as u64, &topic, 1_700_000_000_000 + i as i64, false, b"1"));
        }
        assert_eq!(tree.node_count(), 10);
        assert!(!tree.is_capped());

        // Inserting an 11th topic evicts the oldest stale leaf (`t0`) so critical topics are never starved!
        tree.ingest(&msg(11, "alarm", 1_700_000_000_050, false, b"fire"));
        assert_eq!(tree.node_count(), 10);
        assert!(!tree.is_capped());
        assert!(tree.inspect("alarm").is_some());
        assert!(tree.inspect("t0").is_none());
    }

    #[test]
    fn global_cap_triggers_when_all_nodes_are_retained() {
        let mut tree = TopicTree::new(5, 100);
        for i in 0..5 {
            let topic = format!("r{i}");
            tree.ingest(&msg(i as u64, &topic, 1_700_000_000_000 + i as i64, true, b"kept"));
        }
        assert_eq!(tree.node_count(), 5);
        assert!(!tree.is_capped());

        // 6th topic cannot evict retained nodes -> routes to <overflow> and flags capped
        tree.ingest(&msg(6, "r5", 1_700_000_000_010, false, b"extra"));
        assert!(tree.is_capped());
        assert!(tree.inspect("r0").is_some());
    }

    #[test]
    fn retained_messages_do_not_inflate_rate_or_sparklines() {
        let mut tree = TopicTree::default();
        let base_ts = 1_700_000_000_000i64;
        for i in 0..500 {
            let m = msg(i, "rack/01/temp", base_ts + i as i64, true, br#"{"temp": 99.9}"#);
            tree.ingest(&m);
        }

        assert_eq!(tree.global_msg_per_sec(base_ts + 500), 0.0);
        let insp = tree.inspect("rack/01/temp").unwrap();
        assert!(insp.sparklines.is_empty());
        assert_eq!(insp.history_count, 500);

        // Now send live messages -> sparkline and rate populate cleanly
        for i in 1..=65 {
            let payload = format!(r#"{{"temp": {}}}"#, 20.0 + i as f64);
            let m = msg(
                1000 + i,
                "rack/01/temp",
                base_ts + 1000 + (i as i64 * 50),
                false,
                payload.as_bytes(),
            );
            tree.ingest(&m);
        }

        assert!(tree.global_msg_per_sec(base_ts + 4250) > 0.0);
        let insp2 = tree.inspect("rack/01/temp").unwrap();
        assert_eq!(insp2.sparklines.len(), 1);
        assert_eq!(insp2.sparklines[0].field, "temp");
        assert_eq!(insp2.sparklines[0].points.len(), SPARKLINE_CAPACITY);
        assert!((insp2.sparklines[0].latest - 85.0).abs() < 1e-9);
    }

    #[test]
    fn enforces_unified_inline_payload_byte_budget() {
        // Per-node cap 2 KB, total tree cap 6 KB
        let mut tree = TopicTree::with_limits(100, 100, 2048, 6144);
        let big_payload = vec![b'A'; 100_000]; // 100 KB raw payload

        for i in 0..20 {
            let topic = format!("blob/{i}");
            let m = msg(i as u64, &topic, 1_700_000_000_000 + i as i64, false, &big_payload);
            tree.ingest(&m);
        }

        // Total inline bytes across the entire tree MUST stay strictly within 6 KB budget!
        assert!(
            tree.inline_bytes() <= 6144,
            "inline_bytes {} exceeded 6144",
            tree.inline_bytes()
        );
    }

    #[test]
    fn uuid_storm_across_prefixes_stays_bounded_without_starving_critical_topics() {
        let mut tree = TopicTree::new(500, 200);
        let base_ts = 1_700_000_000_000i64;
        // 50 prefixes x 50 random UUID leaves = 2,500 unique topics > 500 cap
        for prefix in 0..50 {
            for leaf in 0..50 {
                let topic = format!("pfx{prefix:02}/uuid-{leaf:04}");
                tree.ingest(&msg(
                    (prefix * 50 + leaf) as u64,
                    &topic,
                    base_ts + (prefix * 50 + leaf) as i64,
                    false,
                    br#"{"v":1}"#,
                ));
            }
        }

        assert!(tree.node_count() <= 500);
        // Critical newly-appearing topic must still be admitted cleanly via LRU eviction
        tree.ingest(&msg(99_999, "cnc/mill-02/alarm", base_ts + 50_000, false, br#"{"code":404}"#));
        assert!(tree.node_count() <= 500);
        let alarm = tree.inspect("cnc/mill-02/alarm").expect("critical topic admitted");
        assert_eq!(alarm.history_count, 1);
    }

    #[test]
    fn filtered_snapshot_and_inspector_diff_work_together() {
        let mut tree = TopicTree::default();
        let base_ts = 1_700_000_000_000i64;
        tree.ingest(&msg(1, "rack/01/env", base_ts, false, br#"{"temp": 22.0, "ok": true}"#));
        tree.ingest(&msg(2, "rack/01/env", base_ts + 500, false, br#"{"temp": 45.5, "ok": true}"#));
        tree.ingest(&msg(3, "rack/02/env", base_ts + 600, false, br#"{"temp": 21.0, "ok": true}"#));

        let filter = TopicFilter::parse("$.temp > 40").unwrap();
        let snap = tree.snapshot(Some(&filter));
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].segment, "rack");
        assert_eq!(snap[0].children.len(), 1);
        assert_eq!(snap[0].children[0].segment, "01");

        let insp = tree.inspect("rack/01/env").unwrap();
        assert!(insp.previous.is_some());
        assert!(insp.latest.is_some());
        let temp_diff = insp.diff.iter().find(|d| d.path == "$.temp").unwrap();
        assert_eq!(temp_diff.kind, "changed");
        assert!((temp_diff.numeric_delta.unwrap() - 23.5).abs() < 1e-9);
    }
}
