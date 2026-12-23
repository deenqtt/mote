use crate::{MoteError, Result};
use chrono::{SecondsFormat, Utc};
use rand::Rng as _;
use regex::Regex;
use std::sync::OnceLock;
use uuid::Uuid;

/// Hard cap on expanded template size to prevent accidental amplification.
pub const MAX_EXPANDED_TEMPLATE_BYTES: usize = 1024 * 1024;

fn macro_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\{\{\s*([a-zA-Z0-9_]+(?:\([^)]*\))?)\s*\}\}").expect("valid macro regex")
    })
}

/// Returns `true` if `template` contains at least one supported `{{...}}` macro.
pub fn has_macros(template: &str) -> bool {
    macro_regex().is_match(template)
}

/// Expand supported template macros and advance `*seq` by 1 if `{{seq}}` appeared.
///
/// Supported macros:
/// - `{{now}}` / `{{iso_now}}` — RFC 3339 UTC timestamp with millisecond precision
/// - `{{timestamp}}` — Unix epoch milliseconds
/// - `{{uuid}}` — random UUID v4
/// - `{{rand(min,max)}}` — random integer (or 2-decimal float when bounds have `.`) in `[min, max]`
/// - `{{seq}}` — current sequence counter value
pub fn expand(template: &str, seq: &mut u64) -> String {
    let mut used_seq = false;
    let out = expand_inner(template, *seq, &mut used_seq);
    if used_seq {
        *seq = seq.saturating_add(1);
    }
    out
}

/// Non-mutating dry-run macro preview (safe to call on every keystroke without incrementing `seq`).
pub fn preview(template: &str, seq: u64) -> String {
    let mut used_seq = false;
    expand_inner(template, seq, &mut used_seq)
}

fn expand_inner(template: &str, seq: u64, used_seq: &mut bool) -> String {
    let now = Utc::now();
    let iso_now = now.to_rfc3339_opts(SecondsFormat::Millis, true);
    let ts_ms = now.timestamp_millis().to_string();

    let result = macro_regex().replace_all(template, |caps: &regex::Captures<'_>| {
        let expr = caps.get(1).map_or("", |m| m.as_str()).trim();
        match expr {
            "now" | "iso_now" => iso_now.clone(),
            "timestamp" => ts_ms.clone(),
            "uuid" => Uuid::new_v4().to_string(),
            "seq" => {
                *used_seq = true;
                seq.to_string()
            }
            other => {
                if let Some(val) = eval_rand_macro(other) {
                    val
                } else {
                    // Leave unrecognized {{...}} untouched
                    caps.get(0).map_or("", |m| m.as_str()).to_string()
                }
            }
        }
    });

    if result.len() > MAX_EXPANDED_TEMPLATE_BYTES {
        let mut end = MAX_EXPANDED_TEMPLATE_BYTES;
        while end > 0 && !result.is_char_boundary(end) {
            end -= 1;
        }
        result[..end].to_string()
    } else {
        result.into_owned()
    }
}

fn eval_rand_macro(expr: &str) -> Option<String> {
    let inner = expr.strip_prefix("rand(")?.strip_suffix(')')?;
    let (a_raw, b_raw) = inner.split_once(',')?;
    let a_str = a_raw.trim();
    let b_str = b_raw.trim();

    let mut rng = rand::rng();

    if a_str.contains('.') || b_str.contains('.') {
        let a: f64 = a_str.parse().ok()?;
        let b: f64 = b_str.parse().ok()?;
        if !a.is_finite() || !b.is_finite() {
            return None;
        }
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        let val = if (hi - lo).abs() < f64::EPSILON {
            lo
        } else {
            rng.random_range(lo..=hi)
        };
        Some(format!("{val:.2}"))
    } else {
        let a: i64 = a_str.parse().ok()?;
        let b: i64 = b_str.parse().ok()?;
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        let val = rng.random_range(lo..=hi);
        Some(val.to_string())
    }
}

/// Format a JSON payload even when it contains unquoted `{{...}}` numeric macros.
///
/// Substitutes unquoted macros with deterministic sentinel numbers before pretty-printing
/// and restores the exact original macro tokens afterward.
pub fn format_json_with_macros(template: &str) -> Result<String> {
    let mut placeholders: Vec<(String, String)> = Vec::new();
    let mut counter = 900_000_000_000i64;

    let sanitized = macro_regex().replace_all(template, |caps: &regex::Captures<'_>| {
        let full = caps.get(0).map_or("", |m| m.as_str()).to_string();
        let match_start = caps.get(0).map_or(0, |m| m.start());
        let in_quotes = template[..match_start]
            .chars()
            .filter(|&c| c == '"')
            .count()
            % 2
            == 1;
        if in_quotes {
            // Inside a JSON string literal: already valid JSON
            full
        } else {
            counter += 1;
            let token = counter.to_string();
            placeholders.push((token.clone(), full));
            token
        }
    });

    let value: serde_json::Value =
        serde_json::from_str(&sanitized).map_err(|e| MoteError::InvalidFilter {
            expr: "json".to_string(),
            reason: e.to_string(),
        })?;
    let mut pretty = serde_json::to_string_pretty(&value).map_err(|e| MoteError::InvalidFilter {
        expr: "json".to_string(),
        reason: e.to_string(),
    })?;

    for (token, original) in placeholders {
        pretty = pretty.replacen(&token, &original, 1);
    }

    Ok(pretty)
}

/// Parse a flexible hex string into raw bytes.
///
/// Accepts whitespace, commas, colons, hyphens, and optional `0x`/`0X` prefixes:
/// e.g. `"48 65 6c 6c 6f"`, `"48656c6c6f"`, `"0x48, 0x65, 0x6C"`.
pub fn parse_hex_payload(input: &str) -> Result<Vec<u8>> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut hex_digits = String::with_capacity(trimmed.len());
    for token in trimmed.split(|c: char| c.is_whitespace() || matches!(c, ',' | ':' | '-')) {
        if token.is_empty() {
            continue;
        }
        let cleaned = token
            .strip_prefix("0x")
            .or_else(|| token.strip_prefix("0X"))
            .unwrap_or(token);
        if cleaned.is_empty() {
            return Err(MoteError::InvalidHexPayload(format!(
                "empty hex token '{token}'"
            )));
        }
        for ch in cleaned.chars() {
            if !ch.is_ascii_hexdigit() {
                return Err(MoteError::InvalidHexPayload(format!(
                    "unexpected character '{ch}' in hex payload"
                )));
            }
            hex_digits.push(ch);
        }
    }

    if !hex_digits.len().is_multiple_of(2) {
        return Err(MoteError::InvalidHexPayload(format!(
            "odd number of hex digits ({})",
            hex_digits.len()
        )));
    }

    let mut out = Vec::with_capacity(hex_digits.len() / 2);
    let (pairs, _) = hex_digits.as_bytes().as_chunks::<2>();
    for pair in pairs {
        let s = std::str::from_utf8(pair).expect("ascii hex");
        let val = u8::from_str_radix(s, 16)
            .map_err(|e| MoteError::InvalidHexPayload(e.to_string()))?;
        out.push(val);
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_all_macros_and_increments_seq_once() {
        let mut seq = 7u64;
        let tpl = r#"{"ts": {{timestamp}}, "now": "{{now}}", "iso": "{{iso_now}}", "id": "{{uuid}}", "r": {{rand(10, 20)}}, "s1": {{seq}}, "s2": {{seq}}}"#;

        let out = expand(tpl, &mut seq);
        assert_eq!(seq, 8);

        let val: serde_json::Value = serde_json::from_str(&out).expect("valid expanded JSON");
        assert!(val["ts"].as_i64().unwrap() > 1_700_000_000_000);
        assert!(val["now"].as_str().unwrap().ends_with('Z'));
        assert_eq!(val["now"], val["iso"]);
        assert!(Uuid::parse_str(val["id"].as_str().unwrap()).is_ok());
        let r = val["r"].as_i64().unwrap();
        assert!((10..=20).contains(&r));
        assert_eq!(val["s1"].as_u64().unwrap(), 7);
        assert_eq!(val["s2"].as_u64().unwrap(), 7);
    }

    #[test]
    fn preview_does_not_mutate_seq() {
        let seq = 42u64;
        let p1 = preview("seq={{seq}}", seq);
        let p2 = preview("seq={{seq}}", seq);
        assert_eq!(p1, "seq=42");
        assert_eq!(p2, "seq=42");
    }

    #[test]
    fn formats_json_preserving_macros() {
        let tpl = r#"{"seq":{{seq}},"temp":{{rand(20,30)}},"ts":"{{iso_now}}"}"#;
        let formatted = format_json_with_macros(tpl).unwrap();
        assert!(formatted.contains("{{seq}}"));
        assert!(formatted.contains("{{rand(20,30)}}"));
        assert!(formatted.contains("{{iso_now}}"));
        assert!(formatted.contains('\n'));
    }

    #[test]
    fn parses_flexible_hex_payloads() {
        assert_eq!(parse_hex_payload("48 65 6c 6c 6f").unwrap(), b"Hello");
        assert_eq!(parse_hex_payload("0xDE, 0xAD, 0xBE, 0xEF").unwrap(), vec![0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(parse_hex_payload("00:ff:10").unwrap(), vec![0x00, 0xff, 0x10]);
        assert_eq!(parse_hex_payload("").unwrap(), Vec::<u8>::new());
        assert!(parse_hex_payload("abc").is_err());
        assert!(parse_hex_payload("zz").is_err());
    }
}
