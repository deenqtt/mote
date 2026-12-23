use std::fs;
use std::path::{Path, PathBuf};

use chrono::Utc;
use mote_core::types::{HistoryPage, HistoryQuery, MessageRecord, MqttV5Meta, PayloadEncoding};
use rusqlite::types::Value;
use rusqlite::{params, params_from_iter, Connection, TransactionBehavior};

use crate::StorageError;

/// Payloads larger than 1,024 bytes are compressed with zstd before insertion.
pub const COMPRESSION_THRESHOLD_BYTES: usize = 1_024;

/// Maximum SQLite WAL size cap (16 MB).
pub const WAL_SIZE_LIMIT_BYTES: i64 = 16_777_216;

const ZSTD_LEVEL: i32 = 1;

/// Results reported by [`HistoryDb::prune_and_vacuum`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PruneStats {
    pub deleted_by_age: usize,
    pub deleted_by_count: usize,
}

/// Opt-in per-broker SQLite message history store with WAL mode, incremental
/// auto-vacuum, composite indexing, and automatic zstd payload compression.
pub struct HistoryDb {
    conn: Connection,
    path: Option<PathBuf>,
}

impl std::fmt::Debug for HistoryDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoryDb")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl HistoryDb {
    /// Opens or creates a SQLite history database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let existed = parent.exists();
                fs::create_dir_all(parent)?;
                #[cfg(unix)]
                if !existed {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
                }
            }
        }
        let conn = Connection::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }
        init_database(&conn)?;
        Ok(Self {
            conn,
            path: Some(path.to_path_buf()),
        })
    }

    /// Opens an ephemeral in-memory SQLite database (useful for tests).
    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        init_database(&conn)?;
        Ok(Self { conn, path: None })
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Inserts a batch of [`MessageRecord`]s inside a single immediate transaction.
    /// Payloads larger than 1,024 bytes are transparently compressed with `zstd`.
    pub fn insert_batch(&mut self, records: &[MessageRecord]) -> Result<usize, StorageError> {
        if records.is_empty() {
            return Ok(0);
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO messages (
                    msg_id, broker_id, topic, ts_ms, qos, retain, outgoing,
                    size_bytes, encoding, compressed, payload, payload_hex, v5_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            )?;

            for rec in records {
                let raw = rec.payload_text.as_bytes();
                let (compressed_flag, stored_bytes): (u8, Vec<u8>) =
                    if raw.len() > COMPRESSION_THRESHOLD_BYTES {
                        let encoded = zstd::encode_all(raw, ZSTD_LEVEL)
                            .map_err(|e| StorageError::Compression(e.to_string()))?;
                        (1, encoded)
                    } else {
                        (0, raw.to_vec())
                    };

                let v5_json = match &rec.v5 {
                    Some(meta) => Some(serde_json::to_string(meta)?),
                    None => None,
                };

                stmt.execute(params![
                    rec.id as i64,
                    rec.broker_id,
                    rec.topic,
                    rec.ts_ms,
                    rec.qos as i64,
                    i64::from(rec.retain),
                    i64::from(rec.outgoing),
                    rec.size_bytes as i64,
                    encoding_to_int(rec.encoding),
                    compressed_flag as i64,
                    stored_bytes,
                    rec.payload_hex,
                    v5_json,
                ])?;
            }
        }
        tx.commit()?;
        Ok(records.len())
    }

    /// Queries the most recent messages for a specific `(broker_id, topic)`, newest first.
    pub fn query_topic_history(
        &self,
        broker_id: &str,
        topic: &str,
        limit: usize,
    ) -> Result<Vec<MessageRecord>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut stmt = self.conn.prepare_cached(
            "SELECT msg_id, broker_id, topic, ts_ms, qos, retain, outgoing,
                    size_bytes, encoding, compressed, payload, payload_hex, v5_json
             FROM messages
             WHERE broker_id = ?1 AND topic = ?2
             ORDER BY ts_ms DESC, id DESC
             LIMIT ?3",
        )?;

        let rows = stmt.query_map(params![broker_id, topic, limit as i64], decode_row)?;
        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    /// Queries the most recent messages across all topics for `broker_id`, newest first.
    pub fn query_recent(
        &self,
        broker_id: &str,
        limit: usize,
    ) -> Result<Vec<MessageRecord>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut stmt = self.conn.prepare_cached(
            "SELECT msg_id, broker_id, topic, ts_ms, qos, retain, outgoing,
                    size_bytes, encoding, compressed, payload, payload_hex, v5_json
             FROM messages
             WHERE broker_id = ?1
             ORDER BY ts_ms DESC, id DESC
             LIMIT ?2",
        )?;

        let rows = stmt.query_map(params![broker_id, limit as i64], decode_row)?;
        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    /// Prunes rows older than `max_age_days` (when > 0) and trims total rows to
    /// `max_rows` (when > 0), then reclaims freed pages with `PRAGMA incremental_vacuum(200)`.
    pub fn prune_and_vacuum(
        &mut self,
        max_rows: usize,
        max_age_days: u32,
    ) -> Result<PruneStats, StorageError> {
        let mut stats = PruneStats::default();

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        if max_age_days > 0 {
            let cutoff_ms = Utc::now().timestamp_millis() - (i64::from(max_age_days) * 86_400_000);
            stats.deleted_by_age =
                tx.execute("DELETE FROM messages WHERE ts_ms < ?1", params![cutoff_ms])?;
        }

        if max_rows > 0 {
            stats.deleted_by_count = tx.execute(
                "DELETE FROM messages
                 WHERE id IN (
                     SELECT id FROM messages
                     ORDER BY ts_ms DESC, id DESC
                     LIMIT -1 OFFSET ?1
                 )",
                params![max_rows as i64],
            )?;
        }

        tx.commit()?;

        // Drain EVERY row from `PRAGMA incremental_vacuum;` (SQLite frees 1 page
        // per stepped row) then truncate the WAL file so disk space actually shrinks.
        {
            let mut stmt = self.conn.prepare("PRAGMA incremental_vacuum;")?;
            let mut rows = stmt.query([])?;
            while rows.next()?.is_some() {}
        }
        {
            let mut stmt = self.conn.prepare("PRAGMA wal_checkpoint(TRUNCATE);")?;
            let mut rows = stmt.query([])?;
            while rows.next()?.is_some() {}
        }

        Ok(stats)
    }

    /// Counts stored messages (optionally filtered by `broker_id`).
    pub fn count_messages(&self, broker_id: Option<&str>) -> Result<u64, StorageError> {
        let count: i64 = match broker_id {
            Some(bid) => self.conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE broker_id = ?1",
                params![bid],
                |r| r.get(0),
            )?,
            None => self
                .conn
                .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?,
        };
        Ok(count.max(0) as u64)
    }

    pub fn pragma_journal_mode(&self) -> Result<String, StorageError> {
        let mode: String = self
            .conn
            .query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
        Ok(mode)
    }

    pub fn pragma_auto_vacuum(&self) -> Result<i64, StorageError> {
        let val: i64 = self
            .conn
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))?;
        Ok(val)
    }

    pub fn pragma_journal_size_limit(&self) -> Result<i64, StorageError> {
        let val: i64 = self
            .conn
            .query_row("PRAGMA journal_size_limit;", [], |r| r.get(0))?;
        Ok(val)
    }

    pub fn list_indexes(&self) -> Result<Vec<String>, StorageError> {
        let mut stmt = self.conn.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'messages' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Searches history with optional topic/QoS/time/payload filters and pagination.
    ///
    /// Without `payload_contains` the page is served by indexed SQL `COUNT(*)` +
    /// `LIMIT/OFFSET`. With it, rows are filtered by SQL first, then streamed and
    /// decoded one at a time (zstd payloads included) so memory stays bounded to a page.
    pub fn search_history(&self, query: &HistoryQuery) -> Result<HistoryPage, StorageError> {
        let limit = clamp_history_limit(query.limit);
        self.search_internal(query, limit, query.offset)
    }

    /// Exports matching rows (at most [`EXPORT_MAX_ROWS`], starting at `query.offset`,
    /// newest first) as newline-delimited JSON. When `mask_sensitive` is set, values of
    /// sensitive keys (passwords, tokens, secrets, ...) are replaced with `"••••"`,
    /// including inside JSON payload text.
    pub fn export_jsonl(
        &self,
        query: &HistoryQuery,
        mask_sensitive: bool,
    ) -> Result<String, StorageError> {
        let page = self.search_internal(query, EXPORT_MAX_ROWS, query.offset)?;
        let mut out = String::new();
        for rec in &page.rows {
            let mut value = serde_json::to_value(rec)?;
            if mask_sensitive {
                mask_sensitive_value(&mut value);
                if let Some(text) = rec_payload_text_mut(&mut value) {
                    if let Ok(mut inner) = serde_json::from_str::<serde_json::Value>(text) {
                        if inner.is_object() || inner.is_array() {
                            mask_sensitive_value(&mut inner);
                            *text = serde_json::to_string(&inner)?;
                        }
                    }
                }
            }
            out.push_str(&serde_json::to_string(&value)?);
            out.push('\n');
        }
        Ok(out)
    }

    fn search_internal(
        &self,
        query: &HistoryQuery,
        limit: usize,
        offset: usize,
    ) -> Result<HistoryPage, StorageError> {
        let mut where_sql = String::from("broker_id = ?");
        let mut args: Vec<Value> = vec![Value::Text(query.broker_id.clone())];
        if let Some(topic) = query.topic_contains.as_deref().filter(|t| !t.is_empty()) {
            where_sql.push_str(" AND topic LIKE ? ESCAPE '\\'");
            args.push(Value::Text(format!("%{}%", escape_like(topic))));
        }
        if let Some(qos) = query.qos {
            where_sql.push_str(" AND qos = ?");
            args.push(Value::Integer(i64::from(qos)));
        }
        if let Some(from) = query.from_ts_ms {
            where_sql.push_str(" AND ts_ms >= ?");
            args.push(Value::Integer(from));
        }
        if let Some(to) = query.to_ts_ms {
            where_sql.push_str(" AND ts_ms <= ?");
            args.push(Value::Integer(to));
        }

        let needle = query
            .payload_contains
            .as_deref()
            .filter(|n| !n.is_empty())
            .map(str::to_lowercase);

        let select_cols = "msg_id, broker_id, topic, ts_ms, qos, retain, outgoing,
                    size_bytes, encoding, compressed, payload, payload_hex, v5_json";

        let (rows, total): (Vec<MessageRecord>, u64) = match needle {
            None => {
                let total: i64 = self.conn.query_row(
                    &format!("SELECT COUNT(*) FROM messages WHERE {where_sql}"),
                    params_from_iter(args.iter()),
                    |r| r.get(0),
                )?;
                let mut page_args = args.clone();
                page_args.push(Value::Integer(limit as i64));
                page_args.push(Value::Integer(offset as i64));
                let mut stmt = self.conn.prepare(&format!(
                    "SELECT {select_cols} FROM messages WHERE {where_sql}
                     ORDER BY ts_ms DESC, id DESC LIMIT ? OFFSET ?"
                ))?;
                let mapped = stmt.query_map(params_from_iter(page_args.iter()), decode_row)?;
                let mut rows = Vec::new();
                for row in mapped {
                    rows.push(row?);
                }
                (rows, total.max(0) as u64)
            }
            Some(needle) => {
                let mut stmt = self.conn.prepare(&format!(
                    "SELECT {select_cols} FROM messages WHERE {where_sql}
                     ORDER BY ts_ms DESC, id DESC"
                ))?;
                let mut cursor = stmt.query(params_from_iter(args.iter()))?;
                let mut rows = Vec::new();
                let mut matched: u64 = 0;
                while let Some(row) = cursor.next()? {
                    let rec = decode_row(row)?;
                    if !rec.payload_text.to_lowercase().contains(&needle) {
                        continue;
                    }
                    let idx = matched as usize;
                    if idx >= offset && rows.len() < limit {
                        rows.push(rec);
                    }
                    matched += 1;
                }
                (rows, matched)
            }
        };

        let has_more = (offset as u64).saturating_add(rows.len() as u64) < total;
        Ok(HistoryPage {
            rows,
            total_matched: total,
            has_more,
        })
    }
}

/// Maximum rows returned by [`HistoryDb::export_jsonl`].
pub const EXPORT_MAX_ROWS: usize = 5_000;
const MAX_PAGE_LIMIT: usize = 500;
const DEFAULT_PAGE_LIMIT: usize = 50;
const MASK: &str = "••••";

fn clamp_history_limit(limit: usize) -> usize {
    if limit == 0 {
        DEFAULT_PAGE_LIMIT
    } else {
        limit.min(MAX_PAGE_LIMIT)
    }
}

fn escape_like(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn is_sensitive_key(key: &str) -> bool {
    let k = key.to_lowercase().replace(['-', ' '], "_");
    k == "auth"
        || [
            "password",
            "passwd",
            "secret",
            "token",
            "api_key",
            "apikey",
            "authorization",
            "credential",
            "private_key",
        ]
        .iter()
        .any(|needle| k.contains(needle))
}

fn mask_sensitive_value(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_sensitive_key(k) {
                    *v = serde_json::Value::String(MASK.to_string());
                } else {
                    mask_sensitive_value(v);
                }
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(mask_sensitive_value),
        _ => {}
    }
}

fn rec_payload_text_mut(value: &mut serde_json::Value) -> Option<&mut String> {
    match value.get_mut("payloadText")? {
        serde_json::Value::String(s) => Some(s),
        _ => None,
    }
}

fn init_database(conn: &Connection) -> Result<(), StorageError> {
    // CRITICAL QA ORDERING: PRAGMA auto_vacuum = INCREMENTAL MUST run BEFORE CREATE TABLE
    // so SQLite allocates the pointer-map pages from page 1 onward.
    conn.execute_batch(
        "PRAGMA auto_vacuum = INCREMENTAL;
         PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA journal_size_limit = 16777216;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -8000;
         PRAGMA mmap_size = 0;
         PRAGMA busy_timeout = 3000;

         CREATE TABLE IF NOT EXISTS messages (
             id          INTEGER PRIMARY KEY AUTOINCREMENT,
             msg_id      INTEGER NOT NULL,
             broker_id   TEXT    NOT NULL,
             topic       TEXT    NOT NULL,
             ts_ms       INTEGER NOT NULL,
             qos         INTEGER NOT NULL,
             retain      INTEGER NOT NULL,
             outgoing    INTEGER NOT NULL,
             size_bytes  INTEGER NOT NULL,
             encoding    INTEGER NOT NULL,
             compressed  TINYINT NOT NULL DEFAULT 0,
             payload     BLOB    NOT NULL,
             payload_hex TEXT,
             v5_json     TEXT
         );

         CREATE INDEX IF NOT EXISTS idx_messages_conn_topic_ts
             ON messages (broker_id, topic, ts_ms DESC);

         CREATE INDEX IF NOT EXISTS idx_messages_conn_ts
             ON messages (broker_id, ts_ms DESC);",
    )?;
    Ok(())
}

fn decode_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRecord> {
    let msg_id: i64 = row.get(0)?;
    let broker_id: String = row.get(1)?;
    let topic: String = row.get(2)?;
    let ts_ms: i64 = row.get(3)?;
    let qos: i64 = row.get(4)?;
    let retain: i64 = row.get(5)?;
    let outgoing: i64 = row.get(6)?;
    let size_bytes: i64 = row.get(7)?;
    let encoding_int: i64 = row.get(8)?;
    let compressed: i64 = row.get(9)?;
    let payload_blob: Vec<u8> = row.get(10)?;
    let payload_hex: Option<String> = row.get(11)?;
    let v5_json: Option<String> = row.get(12)?;

    let raw_bytes = if compressed != 0 {
        zstd::decode_all(payload_blob.as_slice()).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(10, rusqlite::types::Type::Blob, Box::new(e))
        })?
    } else {
        payload_blob
    };

    let payload_text = String::from_utf8(raw_bytes).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(10, rusqlite::types::Type::Blob, Box::new(e))
    })?;

    let v5: Option<MqttV5Meta> = match v5_json {
        Some(raw) => Some(serde_json::from_str(&raw).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(12, rusqlite::types::Type::Text, Box::new(e))
        })?),
        None => None,
    };

    Ok(MessageRecord {
        id: msg_id.max(0) as u64,
        broker_id,
        topic,
        ts_ms,
        qos: qos.clamp(0, 2) as u8,
        retain: retain != 0,
        outgoing: outgoing != 0,
        size_bytes: size_bytes.max(0) as usize,
        encoding: int_to_encoding(encoding_int),
        payload_text,
        payload_hex,
        v5,
    })
}

fn encoding_to_int(enc: PayloadEncoding) -> i64 {
    match enc {
        PayloadEncoding::Utf8 => 0,
        PayloadEncoding::Json => 1,
        PayloadEncoding::Binary => 2,
    }
}

fn int_to_encoding(val: i64) -> PayloadEncoding {
    match val {
        1 => PayloadEncoding::Json,
        2 => PayloadEncoding::Binary,
        _ => PayloadEncoding::Utf8,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    struct TempDbFile(PathBuf);

    impl TempDbFile {
        fn new(label: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("mote-hist-{label}-{}", Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            Self(dir.join("history.sqlite"))
        }
    }

    impl Drop for TempDbFile {
        fn drop(&mut self) {
            if let Some(parent) = self.0.parent() {
                let _ = fs::remove_dir_all(parent);
            }
        }
    }

    fn make_record(
        id: u64,
        broker_id: &str,
        topic: &str,
        ts_ms: i64,
        payload: String,
    ) -> MessageRecord {
        let size_bytes = payload.len();
        MessageRecord {
            id,
            broker_id: broker_id.to_string(),
            topic: topic.to_string(),
            ts_ms,
            qos: 1,
            retain: false,
            outgoing: false,
            size_bytes,
            encoding: PayloadEncoding::Json,
            payload_text: payload,
            payload_hex: None,
            v5: Some(MqttV5Meta {
                content_type: Some("application/json".to_string()),
                response_topic: None,
                message_expiry_interval: Some(300),
                correlation_data_hex: None,
                user_properties: vec![("sensor".to_string(), "rack-01".to_string())],
            }),
        }
    }

    #[test]
    fn pragmas_composite_indexes_and_zstd_roundtrip() {
        let tmp = TempDbFile::new("wal-zstd");
        let mut db = HistoryDb::open(&tmp.0).unwrap();

        // auto_vacuum == 2 means INCREMENTAL (only works when set before CREATE TABLE)
        assert_eq!(db.pragma_auto_vacuum().unwrap(), 2);
        assert_eq!(db.pragma_journal_mode().unwrap().to_lowercase(), "wal");
        assert_eq!(
            db.pragma_journal_size_limit().unwrap(),
            WAL_SIZE_LIMIT_BYTES
        );

        let indexes = db.list_indexes().unwrap();
        assert!(indexes.contains(&"idx_messages_conn_topic_ts".to_string()));
        assert!(indexes.contains(&"idx_messages_conn_ts".to_string()));

        let now = Utc::now().timestamp_millis();
        let small_payload = r#"{"temp":24.5}"#.to_string();
        let large_payload = format!(r#"{{"telemetry":"{}"}}"#, "A".repeat(4_096));
        assert!(large_payload.len() > COMPRESSION_THRESHOLD_BYTES);

        let batch = vec![
            make_record(
                1,
                "broker-a",
                "smartrack/rack-01/temp",
                now - 2_000,
                small_payload.clone(),
            ),
            make_record(
                2,
                "broker-a",
                "smartrack/rack-01/temp",
                now - 1_000,
                large_payload.clone(),
            ),
            make_record(
                3,
                "broker-a",
                "smartrack/rack-01/power",
                now,
                r#"{"w":420}"#.to_string(),
            ),
        ];

        assert_eq!(db.insert_batch(&batch).unwrap(), 3);
        assert_eq!(db.count_messages(Some("broker-a")).unwrap(), 3);

        // Verify compressed flag in SQLite directly
        let compressed_flags: Vec<(i64, i64, usize)> = {
            let mut stmt = db
                .conn
                .prepare("SELECT msg_id, compressed, length(payload) FROM messages ORDER BY msg_id")
                .unwrap();
            stmt.query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? as usize))
            })
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
        };
        assert_eq!(compressed_flags[0].1, 0); // small payload uncompressed
        assert_eq!(compressed_flags[1].1, 1); // large payload zstd-compressed
        assert!(compressed_flags[1].2 < large_payload.len() / 5);

        // Verify newest-first topic query & full zstd decompression roundtrip
        let topic_hist = db
            .query_topic_history("broker-a", "smartrack/rack-01/temp", 10)
            .unwrap();
        assert_eq!(topic_hist.len(), 2);
        assert_eq!(topic_hist[0].id, 2);
        assert_eq!(topic_hist[0].payload_text, large_payload);
        assert_eq!(
            topic_hist[0].v5.as_ref().unwrap().content_type.as_deref(),
            Some("application/json")
        );
        assert_eq!(topic_hist[1].id, 1);
        assert_eq!(topic_hist[1].payload_text, small_payload);

        // Verify query_recent across all topics
        let recent = db.query_recent("broker-a", 2).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].topic, "smartrack/rack-01/power");
        assert_eq!(recent[1].topic, "smartrack/rack-01/temp");
    }

    #[test]
    fn prune_and_vacuum_enforces_age_and_row_caps() {
        let tmp = TempDbFile::new("prune");
        let mut db = HistoryDb::open(&tmp.0).unwrap();

        let now = Utc::now().timestamp_millis();
        let ten_days_ago = now - 10 * 86_400_000;

        let mut records = Vec::new();
        // 5 old messages (10 days old)
        for i in 1..=5 {
            records.push(make_record(
                i,
                "b1",
                "cnc/status",
                ten_days_ago + (i as i64 * 1000),
                format!(r#"{{"old":{i}}}"#),
            ));
        }
        // 10 fresh messages
        for i in 6..=15 {
            records.push(make_record(
                i,
                "b1",
                "cnc/status",
                now - ((15 - i) as i64 * 1000),
                format!(r#"{{"fresh":{i},"pad":"{}"}}"#, "X".repeat(2048)),
            ));
        }

        db.insert_batch(&records).unwrap();
        assert_eq!(db.count_messages(None).unwrap(), 15);

        // Prune >7 days old AND keep at most 4 newest rows
        let stats = db.prune_and_vacuum(4, 7).unwrap();
        assert_eq!(stats.deleted_by_age, 5);
        assert_eq!(stats.deleted_by_count, 6);
        assert_eq!(db.count_messages(None).unwrap(), 4);

        let remaining = db.query_recent("b1", 10).unwrap();
        let ids: Vec<u64> = remaining.into_iter().map(|r| r.id).collect();
        assert_eq!(ids, vec![15, 14, 13, 12]);
    }

    #[test]
    fn prune_and_vacuum_reclaims_wal_disk_bytes() {
        let dir = std::env::temp_dir().join(format!("mote-reclaim-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("reclaim.sqlite");
        let wal_path = dir.join("reclaim.sqlite-wal");
        let mut db = HistoryDb::open(&db_path).unwrap();

        let now = Utc::now().timestamp_millis();
        // Use varied pseudo-random payload bytes so zstd still writes substantial disk pages
        let records: Vec<MessageRecord> = (1..=2000u64)
            .map(|i| {
                let noise: String = (0..600)
                    .map(|j| {
                        let c = ((i.wrapping_mul(31) ^ (j as u64).wrapping_mul(17)) % 62) as u8;
                        (b'0' + (c % 10)) as char
                    })
                    .collect();
                make_record(i, "b1", "rack/tele", now - (2000 - i) as i64, noise)
            })
            .collect();
        db.insert_batch(&records).unwrap();

        let total_size = || {
            let main = std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
            let wal = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
            main + wal
        };
        let before = total_size();
        assert!(
            before > 500_000,
            "expected >500 KB before prune, got {before}"
        );

        db.prune_and_vacuum(50, 7).unwrap();
        let after = total_size();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            after < before / 3,
            "expected >66% disk reclamation after prune_and_vacuum: before={before}, after={after}"
        );
    }

    #[test]
    fn multi_broker_isolation_and_binary_hex_roundtrip() {
        let mut db = HistoryDb::open_in_memory().unwrap();
        assert_eq!(db.insert_batch(&[]).unwrap(), 0);

        let now = Utc::now().timestamp_millis();
        let bin_rec = MessageRecord {
            id: 42,
            broker_id: "b-bin".to_string(),
            topic: "plc/frame".to_string(),
            ts_ms: now,
            qos: 0,
            retain: true,
            outgoing: true,
            size_bytes: 4,
            encoding: PayloadEncoding::Binary,
            payload_text: "deadbeef".to_string(),
            payload_hex: Some("de ad be ef".to_string()),
            v5: None,
        };
        let other_rec = make_record(
            99,
            "b-other",
            "plc/frame",
            now,
            r#"{"ok":true}"#.to_string(),
        );

        db.insert_batch(&[bin_rec, other_rec]).unwrap();

        let hist = db.query_topic_history("b-bin", "plc/frame", 10).unwrap();
        assert_eq!(hist.len(), 1);
        assert_eq!(hist[0].encoding, PayloadEncoding::Binary);
        assert!(hist[0].retain);
        assert!(hist[0].outgoing);
        assert_eq!(hist[0].payload_hex.as_deref(), Some("de ad be ef"));
        assert_eq!(db.query_recent("b-bin", 0).unwrap().len(), 0);
    }

    fn make_with(id: u64, topic: &str, ts: i64, qos: u8, payload: String) -> MessageRecord {
        let mut r = make_record(id, "b1", topic, ts, payload);
        r.qos = qos;
        r
    }

    #[test]
    fn search_history_paginates_and_filters_by_topic_qos_time_and_zstd_payload() {
        let mut db = HistoryDb::open_in_memory().unwrap();
        let big = format!(
            r#"{{"blob":"{}","needle":"NeedleHere"}}"#,
            "x".repeat(4_000)
        );
        let mut recs = Vec::new();
        for i in 0..10u64 {
            recs.push(make_with(
                i,
                "plant/temp_1",
                1_000 + i as i64,
                (i % 3) as u8,
                format!(r#"{{"v":{i}}}"#),
            ));
        }
        recs.push(make_with(20, "plant/humidity", 2_000, 1, big));
        recs.push(make_with(
            21,
            "plant/x",
            2_001,
            1,
            r#"{"v":"other"}"#.into(),
        ));
        recs.push(make_record(
            30,
            "other-broker",
            "plant/temp_1",
            1_000,
            "{}".into(),
        ));
        db.insert_batch(&recs).unwrap();

        let q = HistoryQuery {
            broker_id: "b1".into(),
            limit: 4,
            ..Default::default()
        };
        let p1 = db.search_history(&q).unwrap();
        assert_eq!(p1.total_matched, 12);
        assert_eq!(p1.rows.len(), 4);
        assert!(p1.has_more);
        assert_eq!(p1.rows[0].id, 21);
        let p3 = db
            .search_history(&HistoryQuery {
                offset: 8,
                ..q.clone()
            })
            .unwrap();
        assert_eq!(p3.rows.len(), 4);
        assert!(!p3.has_more);

        // topic filter with LIKE wildcard escaping: `_` must be literal
        let t = db
            .search_history(&HistoryQuery {
                topic_contains: Some("temp_1".into()),
                ..q.clone()
            })
            .unwrap();
        assert_eq!(t.total_matched, 10);
        let t = db
            .search_history(&HistoryQuery {
                topic_contains: Some("temp%".into()),
                ..q.clone()
            })
            .unwrap();
        assert_eq!(t.total_matched, 0);

        // qos + time range
        let f = db
            .search_history(&HistoryQuery {
                topic_contains: Some("temp".into()),
                qos: Some(0),
                from_ts_ms: Some(1_001),
                to_ts_ms: Some(1_009),
                ..q.clone()
            })
            .unwrap();
        assert_eq!(f.total_matched, 3); // i = 3, 6, 9
        assert!(f.rows.iter().all(|r| r.qos == 0));

        // zstd payload, case-insensitive substring
        let z = db
            .search_history(&HistoryQuery {
                payload_contains: Some("needlehere".into()),
                ..q.clone()
            })
            .unwrap();
        assert_eq!(z.total_matched, 1);
        assert_eq!(z.rows[0].id, 20);
        assert!(z.rows[0].payload_text.len() > COMPRESSION_THRESHOLD_BYTES);
        assert!(!z.has_more);

        // payload filter pagination
        let pp = db
            .search_history(&HistoryQuery {
                payload_contains: Some("\"v\"".into()),
                limit: 5,
                offset: 5,
                ..q.clone()
            })
            .unwrap();
        assert_eq!(pp.total_matched, 11);
        assert_eq!(pp.rows.len(), 5);
        assert!(pp.has_more);

        // limit clamping: 0 -> default 50, huge -> 500
        assert_eq!(clamp_history_limit(0), 50);
        assert_eq!(clamp_history_limit(10_000), 500);
    }

    #[test]
    fn export_jsonl_supports_privacy_masking() {
        let mut db = HistoryDb::open_in_memory().unwrap();
        db.insert_batch(&[
            make_with(
                1,
                "dev/login",
                10,
                0,
                r#"{"user":"bob","password":"hunter2","nested":{"api_key":"k-123","ok":1}}"#.into(),
            ),
            make_with(2, "dev/plain", 11, 0, "not json".into()),
        ])
        .unwrap();
        let q = HistoryQuery {
            broker_id: "b1".into(),
            ..Default::default()
        };

        let raw = db.export_jsonl(&q, false).unwrap();
        assert_eq!(raw.lines().count(), 2);
        assert!(raw.contains("hunter2"));
        for line in raw.lines() {
            serde_json::from_str::<serde_json::Value>(line).unwrap();
        }

        let masked = db.export_jsonl(&q, true).unwrap();
        assert_eq!(masked.lines().count(), 2);
        assert!(!masked.contains("hunter2"));
        assert!(!masked.contains("k-123"));
        assert!(masked.contains("••••"));
        assert!(masked.contains("bob"));
        assert!(masked.contains("not json"));
        let first: serde_json::Value =
            serde_json::from_str(masked.lines().last().unwrap()).unwrap();
        let payload: serde_json::Value =
            serde_json::from_str(first["payloadText"].as_str().unwrap()).unwrap();
        assert_eq!(payload["password"], "••••");
        assert_eq!(payload["nested"]["api_key"], "••••");
        assert_eq!(payload["nested"]["ok"], 1);
    }

    #[test]
    fn open_corrupt_database_returns_error_without_panic() {
        let tmp = TempDbFile::new("corrupt");
        fs::write(&tmp.0, vec![0xA5u8; 4096]).unwrap();
        let res = HistoryDb::open(&tmp.0);
        assert!(matches!(res, Err(StorageError::Sqlite(_))), "got {res:?}");
    }
}
