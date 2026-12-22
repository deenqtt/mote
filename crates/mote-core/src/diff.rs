use crate::types::{DiffEntry, MessageRecord, MqttV5Meta, PayloadEncoding};
use base64::Engine as _;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Default maximum bytes rendered in a formatted hex dump preview.
pub const DEFAULT_HEX_DUMP_MAX_BYTES: usize = 4096;
/// Maximum characters kept in a single-line tree preview.
pub const DEFAULT_PREVIEW_MAX_CHARS: usize = 120;
/// Maximum numeric leaf fields extracted per payload for sparklines.
pub const MAX_EXTRACTED_NUMERIC_FIELDS: usize = 16;

#[derive(Debug, Clone)]
pub struct SniffedPayload {
    pub encoding: PayloadEncoding,
    pub payload_text: String,
    pub payload_hex: Option<String>,
    pub preview: String,
}

/// Inspect raw payload bytes and classify into JSON, UTF-8 text, or Binary.
///
/// Binary detection guards against short Protobuf/CBOR/UTF-16/compressed payloads
/// that accidentally pass UTF-8 validation by checking NUL bytes, control-byte ratio,
/// and common compression magic headers.
pub fn sniff_payload(bytes: &[u8]) -> SniffedPayload {
    if bytes.is_empty() {
        return SniffedPayload {
            encoding: PayloadEncoding::Utf8,
            payload_text: String::new(),
            payload_hex: None,
            preview: String::new(),
        };
    }

    if is_likely_binary(bytes) {
        let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
        let hex_dump = format_hex_dump(bytes, DEFAULT_HEX_DUMP_MAX_BYTES);
        let preview = format_binary_preview(bytes);
        return SniffedPayload {
            encoding: PayloadEncoding::Binary,
            payload_text: b64,
            payload_hex: Some(hex_dump),
            preview,
        };
    }

    // Safe: `is_likely_binary` already verified valid UTF-8.
    let text = std::str::from_utf8(bytes).unwrap_or_default();
    let trimmed = text.trim();
    let is_json = (trimmed.starts_with('{') || trimmed.starts_with('['))
        && serde_json::from_str::<Value>(trimmed).is_ok();

    let encoding = if is_json {
        PayloadEncoding::Json
    } else {
        PayloadEncoding::Utf8
    };

    let preview = make_text_preview(trimmed, DEFAULT_PREVIEW_MAX_CHARS);

    SniffedPayload {
        encoding,
        payload_text: text.to_string(),
        payload_hex: None,
        preview,
    }
}

/// Returns true if bytes should be treated as binary rather than UTF-8 text/JSON.
pub fn is_likely_binary(bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return false;
    }

    // Common compressed / binary magic headers (gzip, zstd, zlib)
    if bytes.len() >= 2 {
        if bytes[0] == 0x1f && bytes[1] == 0x8b {
            return true; // gzip
        }
        if bytes.len() >= 4
            && bytes[0] == 0x28
            && bytes[1] == 0xb5
            && bytes[2] == 0x2f
            && bytes[3] == 0xfd
        {
            return true; // zstd
        }
        if bytes[0] == 0x78 && matches!(bytes[1], 0x01 | 0x5e | 0x9c | 0xda) {
            return true; // zlib
        }
    }

    // Must be valid UTF-8
    if std::str::from_utf8(bytes).is_err() {
        return true;
    }

    // Any NUL byte or >5% non-whitespace ASCII control bytes => binary
    let mut control_count = 0usize;
    for &b in bytes {
        if b == 0x00 {
            return true;
        }
        if (b < 0x20 && !matches!(b, b'\t' | b'\n' | b'\r')) || b == 0x7f {
            control_count += 1;
        }
    }

    control_count * 20 > bytes.len()
}

/// Format bytes as a classic 16-byte-per-row hex + ASCII dump.
pub fn format_hex_dump(bytes: &[u8], max_bytes: usize) -> String {
    if bytes.is_empty() {
        return String::new();
    }

    let shown = bytes.len().min(max_bytes);
    let mut out = String::with_capacity((shown / 16 + 1) * 78);

    for (chunk_idx, chunk) in bytes[..shown].chunks(16).enumerate() {
        if chunk_idx > 0 {
            out.push('\n');
        }
        let offset = chunk_idx * 16;
        out.push_str(&format!("{offset:08x}: "));

        for i in 0..16 {
            if i == 8 {
                out.push(' ');
            }
            if let Some(&b) = chunk.get(i) {
                out.push_str(&format!("{b:02x} "));
            } else {
                out.push_str("   ");
            }
        }

        out.push_str(" |");
        for &b in chunk {
            let ch = if (0x20..=0x7e).contains(&b) {
                b as char
            } else {
                '.'
            };
            out.push(ch);
        }
        out.push('|');
    }

    if bytes.len() > shown {
        out.push_str(&format!("\n... (+{} bytes truncated)", bytes.len() - shown));
    }

    out
}

fn format_binary_preview(bytes: &[u8]) -> String {
    let sample_len = bytes.len().min(16);
    let hex_sample: Vec<String> = bytes[..sample_len]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if bytes.len() > sample_len {
        format!("[binary {} B] {} ...", bytes.len(), hex_sample.join(" "))
    } else {
        format!("[binary {} B] {}", bytes.len(), hex_sample.join(" "))
    }
}

/// Produce a clean, single-line UTF-8 preview capped at `max_chars` characters.
pub fn make_text_preview(text: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(max_chars.min(text.len()) + 4);
    let mut prev_ws = false;
    let mut count = 0usize;

    for ch in text.chars() {
        if ch.is_whitespace() {
            if !prev_ws && !out.is_empty() {
                out.push(' ');
                count += 1;
            }
            prev_ws = true;
        } else {
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
        if count >= max_chars {
            out.push_str("...");
            break;
        }
    }

    out.trim_end().to_string()
}

/// Construct a `MessageRecord` directly from raw MQTT payload bytes.
#[allow(clippy::too_many_arguments)]
pub fn build_message_record(
    id: u64,
    broker_id: impl Into<String>,
    topic: impl Into<String>,
    ts_ms: i64,
    qos: u8,
    retain: bool,
    outgoing: bool,
    payload: &[u8],
    v5: Option<MqttV5Meta>,
) -> MessageRecord {
    let sniffed = sniff_payload(payload);
    MessageRecord {
        id,
        broker_id: broker_id.into(),
        topic: topic.into(),
        ts_ms,
        qos,
        retain,
        outgoing,
        size_bytes: payload.len(),
        encoding: sniffed.encoding,
        payload_text: sniffed.payload_text,
        payload_hex: sniffed.payload_hex,
        v5,
    }
}

/// Compute a structured diff between two `MessageRecord`s.
pub fn compute_diff(prev: &MessageRecord, next: &MessageRecord) -> Vec<DiffEntry> {
    if prev.encoding == PayloadEncoding::Json && next.encoding == PayloadEncoding::Json {
        return compute_json_diff(&prev.payload_text, &next.payload_text);
    }

    if prev.payload_text == next.payload_text && prev.encoding == next.encoding {
        return vec![DiffEntry {
            path: "$".to_string(),
            kind: "unchanged".to_string(),
            prev_val: Some(prev.payload_text.clone()),
            next_val: Some(next.payload_text.clone()),
            numeric_delta: None,
        }];
    }

    let numeric_delta = if prev.encoding != PayloadEncoding::Binary
        && next.encoding != PayloadEncoding::Binary
    {
        match (
            prev.payload_text.trim().parse::<f64>(),
            next.payload_text.trim().parse::<f64>(),
        ) {
            (Ok(a), Ok(b)) if a.is_finite() && b.is_finite() => Some(b - a),
            _ => None,
        }
    } else {
        None
    };

    vec![DiffEntry {
        path: "$".to_string(),
        kind: "changed".to_string(),
        prev_val: Some(prev.payload_text.clone()),
        next_val: Some(next.payload_text.clone()),
        numeric_delta,
    }]
}

/// Compute a structured leaf-level diff between two JSON strings.
///
/// Falls back to a single root `"$"` entry if either string is not valid JSON.
pub fn compute_json_diff(prev_json: &str, next_json: &str) -> Vec<DiffEntry> {
    let (Ok(prev_val), Ok(next_val)) = (
        serde_json::from_str::<Value>(prev_json),
        serde_json::from_str::<Value>(next_json),
    ) else {
        let kind = if prev_json == next_json {
            "unchanged"
        } else {
            "changed"
        };
        return vec![DiffEntry {
            path: "$".to_string(),
            kind: kind.to_string(),
            prev_val: Some(prev_json.to_string()),
            next_val: Some(next_json.to_string()),
            numeric_delta: None,
        }];
    };

    let mut prev_map = BTreeMap::new();
    let mut next_map = BTreeMap::new();
    flatten_json("$", &prev_val, &mut prev_map, 0);
    flatten_json("$", &next_val, &mut next_map, 0);

    let mut all_paths = BTreeSet::new();
    all_paths.extend(prev_map.keys().cloned());
    all_paths.extend(next_map.keys().cloned());

    let mut entries = Vec::with_capacity(all_paths.len());
    for path in all_paths {
        match (prev_map.get(&path), next_map.get(&path)) {
            (None, Some(n)) => {
                entries.push(DiffEntry {
                    path,
                    kind: "added".to_string(),
                    prev_val: None,
                    next_val: Some(format_json_leaf(n)),
                    numeric_delta: None,
                });
            }
            (Some(p), None) => {
                entries.push(DiffEntry {
                    path,
                    kind: "removed".to_string(),
                    prev_val: Some(format_json_leaf(p)),
                    next_val: None,
                    numeric_delta: None,
                });
            }
            (Some(p), Some(n)) => {
                if p == n {
                    entries.push(DiffEntry {
                        path,
                        kind: "unchanged".to_string(),
                        prev_val: Some(format_json_leaf(p)),
                        next_val: Some(format_json_leaf(n)),
                        numeric_delta: None,
                    });
                } else {
                    let numeric_delta = match (p.as_f64(), n.as_f64()) {
                        (Some(a), Some(b)) if a.is_finite() && b.is_finite() => Some(b - a),
                        _ => None,
                    };
                    entries.push(DiffEntry {
                        path,
                        kind: "changed".to_string(),
                        prev_val: Some(format_json_leaf(p)),
                        next_val: Some(format_json_leaf(n)),
                        numeric_delta,
                    });
                }
            }
            (None, None) => {}
        }
    }

    entries
}

fn flatten_json<'a>(
    prefix: &str,
    value: &'a Value,
    out: &mut BTreeMap<String, &'a Value>,
    depth: usize,
) {
    const MAX_DEPTH: usize = 8;
    if depth >= MAX_DEPTH {
        out.insert(prefix.to_string(), value);
        return;
    }

    match value {
        Value::Object(map) if !map.is_empty() => {
            for (k, v) in map {
                let child_path = format!("{prefix}.{k}");
                flatten_json(&child_path, v, out, depth + 1);
            }
        }
        Value::Array(arr) if !arr.is_empty() => {
            for (idx, v) in arr.iter().enumerate() {
                let child_path = format!("{prefix}[{idx}]");
                flatten_json(&child_path, v, out, depth + 1);
            }
        }
        _ => {
            out.insert(prefix.to_string(), value);
        }
    }
}

fn format_json_leaf(v: &Value) -> String {
    match v {
        Value::String(s) => format!("\"{s}\""),
        _ => v.to_string(),
    }
}

/// Extract numeric leaf fields from a payload for live sparkline tracking.
///
/// - For `PayloadEncoding::Json`: walks nested objects (up to depth 3) and returns up to
///   `MAX_EXTRACTED_NUMERIC_FIELDS` `(field_name, f64)` pairs in deterministic order.
/// - For `PayloadEncoding::Utf8`: parses bare numeric payloads as `("value", f64)`.
/// - For `PayloadEncoding::Binary`: returns empty.
pub fn extract_numeric_fields(
    payload_text: &str,
    encoding: PayloadEncoding,
) -> Vec<(String, f64)> {
    match encoding {
        PayloadEncoding::Binary => Vec::new(),
        PayloadEncoding::Utf8 => {
            if let Ok(v) = payload_text.trim().parse::<f64>() {
                if v.is_finite() {
                    return vec![("value".to_string(), v)];
                }
            }
            Vec::new()
        }
        PayloadEncoding::Json => {
            let Ok(value) = serde_json::from_str::<Value>(payload_text) else {
                return Vec::new();
            };
            let mut out = BTreeMap::new();
            collect_numeric_leaves("", &value, &mut out, 0);
            out.into_iter().take(MAX_EXTRACTED_NUMERIC_FIELDS).collect()
        }
    }
}

fn collect_numeric_leaves(
    prefix: &str,
    value: &Value,
    out: &mut BTreeMap<String, f64>,
    depth: usize,
) {
    const MAX_SPARKLINE_DEPTH: usize = 3;
    if out.len() >= MAX_EXTRACTED_NUMERIC_FIELDS || depth > MAX_SPARKLINE_DEPTH {
        return;
    }

    match value {
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    let key = if prefix.is_empty() {
                        "value".to_string()
                    } else {
                        prefix.to_string()
                    };
                    out.insert(key, f);
                }
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                if out.len() >= MAX_EXTRACTED_NUMERIC_FIELDS {
                    break;
                }
                let next_prefix = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                collect_numeric_leaves(&next_prefix, v, out, depth + 1);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sniffs_json_utf8_and_binary_payloads() {
        let json = sniff_payload(br#"{"temp": 24.5, "ok": true}"#);
        assert_eq!(json.encoding, PayloadEncoding::Json);
        assert!(json.payload_hex.is_none());
        assert!(json.preview.contains("\"temp\""));

        let text = sniff_payload(b"24.6");
        assert_eq!(text.encoding, PayloadEncoding::Utf8);
        assert_eq!(text.payload_text, "24.6");

        // Invalid UTF-8 => Binary
        let bad_utf8 = sniff_payload(&[0xff, 0xfe, 0x00, 0x41]);
        assert_eq!(bad_utf8.encoding, PayloadEncoding::Binary);
        assert!(bad_utf8.payload_hex.as_ref().unwrap().contains("ff fe 00 41"));
        assert!(bad_utf8.preview.starts_with("[binary 4 B]"));

        // Valid UTF-8 containing NUL (e.g. protobuf/UTF-16) => Binary
        let nul_bytes = sniff_payload(b"abc\x00def");
        assert_eq!(nul_bytes.encoding, PayloadEncoding::Binary);

        // Gzip magic => Binary
        let gzip = sniff_payload(&[0x1f, 0x8b, 0x08, 0x00, 0x11, 0x22]);
        assert_eq!(gzip.encoding, PayloadEncoding::Binary);

        // High control-byte density => Binary
        let ctrl = sniff_payload(&[0x01, 0x02, 0x03, b'a', b'b']);
        assert_eq!(ctrl.encoding, PayloadEncoding::Binary);
    }

    #[test]
    fn hex_dump_formats_rows_and_truncates() {
        let data: Vec<u8> = (0..40u8).collect();
        let dump = format_hex_dump(&data, 32);
        assert!(dump.contains("00000000: 00 01 02 03"));
        assert!(dump.contains("00000010: 10 11 12 13"));
        assert!(dump.contains("(+8 bytes truncated)"));
    }

    #[test]
    fn computes_structured_json_diff_with_numeric_delta() {
        let prev = r#"{"temp": 20.0, "status": "ok", "old": 1, "nested": {"rpm": 1200}}"#;
        let next = r#"{"temp": 23.5, "status": "ok", "added": true, "nested": {"rpm": 1500}}"#;

        let diff = compute_json_diff(prev, next);
        let by_path: BTreeMap<_, _> = diff.into_iter().map(|d| (d.path.clone(), d)).collect();

        assert_eq!(by_path["$.temp"].kind, "changed");
        assert!((by_path["$.temp"].numeric_delta.unwrap() - 3.5).abs() < 1e-9);
        assert_eq!(by_path["$.status"].kind, "unchanged");
        assert_eq!(by_path["$.old"].kind, "removed");
        assert_eq!(by_path["$.added"].kind, "added");
        assert_eq!(by_path["$.nested.rpm"].kind, "changed");
        assert!((by_path["$.nested.rpm"].numeric_delta.unwrap() - 300.0).abs() < 1e-9);
    }

    #[test]
    fn extracts_numeric_fields_from_json_and_bare_number() {
        let fields = extract_numeric_fields(
            r#"{"temp": 42.1, "label": "rack-a", "power": {"watts": 1850}}"#,
            PayloadEncoding::Json,
        );
        assert_eq!(
            fields,
            vec![
                ("power.watts".to_string(), 1850.0),
                ("temp".to_string(), 42.1),
            ]
        );

        let bare = extract_numeric_fields("  -12.5 ", PayloadEncoding::Utf8);
        assert_eq!(bare, vec![("value".to_string(), -12.5)]);

        let bin = extract_numeric_fields("AQID", PayloadEncoding::Binary);
        assert!(bin.is_empty());
    }
}
