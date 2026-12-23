use crate::types::{MessageRecord, TopicNodeSnapshot};
use crate::{MoteError, Result};
use regex::{Regex, RegexBuilder};
use serde_json::Value;

/// Compiled topic/payload filter supporting:
/// 1. Plain case-insensitive substring on topic or payload preview
/// 2. MQTT wildcards (`+` and `#`)
/// 3. Regex (`/pattern/` or `/pattern/i`)
/// 4. JSONPath predicates (`$.temp > 40`, `$.status == "error"`, `$.door_closed == false`, `$.power_w <= 2000`)
#[derive(Debug, Clone)]
pub struct TopicFilter {
    raw: String,
    kind: FilterKind,
}

#[derive(Debug, Clone)]
enum FilterKind {
    All,
    Substring(String),
    MqttWildcard(String),
    Regex(Regex),
    JsonPath(JsonPathPredicate),
}

#[derive(Debug, Clone)]
struct JsonPathPredicate {
    segments: Vec<PathStep>,
    op: CompareOp,
    rhs: CompareValue,
}

#[derive(Debug, Clone)]
enum PathStep {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompareOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Exists,
}

#[derive(Debug, Clone)]
enum CompareValue {
    Number(f64),
    Bool(bool),
    Str(String),
    Null,
}

impl Default for TopicFilter {
    fn default() -> Self {
        Self::all()
    }
}

impl TopicFilter {
    /// Match-all filter.
    pub fn all() -> Self {
        Self {
            raw: String::new(),
            kind: FilterKind::All,
        }
    }

    /// Raw filter string as supplied by the user.
    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Returns true if this filter matches every message/topic unconditionally.
    pub fn is_all(&self) -> bool {
        matches!(self.kind, FilterKind::All)
    }

    /// Parse a user filter query into a compiled `TopicFilter`.
    pub fn parse(query: &str) -> Result<Self> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Self::all());
        }

        // 1. Regex literal: `/pattern/` or `/pattern/i`
        if let Some(re) = try_parse_regex(trimmed)? {
            return Ok(Self {
                raw: trimmed.to_string(),
                kind: FilterKind::Regex(re),
            });
        }

        // 2. JSONPath predicate: `$.field op value` or `$.field`
        if trimmed.starts_with("$.") {
            let pred = parse_jsonpath_predicate(trimmed)?;
            return Ok(Self {
                raw: trimmed.to_string(),
                kind: FilterKind::JsonPath(pred),
            });
        }

        // 3. MQTT wildcard (`+` or `#` in valid wildcard positions)
        if looks_like_mqtt_wildcard(trimmed) {
            return Ok(Self {
                raw: trimmed.to_string(),
                kind: FilterKind::MqttWildcard(trimmed.to_string()),
            });
        }

        // 4. Plain case-insensitive substring
        Ok(Self {
            raw: trimmed.to_string(),
            kind: FilterKind::Substring(trimmed.to_lowercase()),
        })
    }

    /// Test whether a `MessageRecord` satisfies this filter.
    pub fn matches_message(&self, msg: &MessageRecord) -> bool {
        self.matches_topic_and_payload(&msg.topic, &msg.payload_text)
    }

    /// Test whether a `TopicNodeSnapshot` satisfies this filter.
    pub fn matches_node(&self, node: &TopicNodeSnapshot) -> bool {
        self.matches_topic_and_payload(&node.full_topic, &node.preview)
    }

    /// Test whether a `(topic, payload)` pair satisfies this filter.
    pub fn matches_topic_and_payload(&self, topic: &str, payload: &str) -> bool {
        match &self.kind {
            FilterKind::All => true,
            FilterKind::Substring(needle) => {
                topic.to_lowercase().contains(needle) || payload.to_lowercase().contains(needle)
            }
            FilterKind::MqttWildcard(pattern) => mqtt_topic_matches_spec(pattern, topic),
            FilterKind::Regex(re) => re.is_match(topic) || re.is_match(payload),
            FilterKind::JsonPath(pred) => eval_jsonpath(pred, payload),
        }
    }
}

fn try_parse_regex(s: &str) -> Result<Option<Regex>> {
    if !s.starts_with('/') || s.len() < 2 {
        return Ok(None);
    }

    let (pattern, case_insensitive) = if let Some(inner) = s.strip_prefix('/').and_then(|r| r.strip_suffix("/i")) {
        (inner, true)
    } else if let Some(inner) = s.strip_prefix('/').and_then(|r| r.strip_suffix('/')) {
        (inner, false)
    } else {
        return Ok(None);
    };

    let re = RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .size_limit(1 << 20)
        .build()
        .map_err(|e| MoteError::InvalidFilter {
            expr: s.to_string(),
            reason: e.to_string(),
        })?;
    Ok(Some(re))
}

fn looks_like_mqtt_wildcard(s: &str) -> bool {
    if !s.contains('+') && !s.contains('#') {
        return false;
    }
    let parts: Vec<&str> = s.split('/').collect();
    for (idx, part) in parts.iter().enumerate() {
        if part.contains('#') && (*part != "#" || idx + 1 != parts.len()) {
            return false;
        }
        if part.contains('+') && *part != "+" {
            return false;
        }
    }
    true
}

/// MQTT wildcard topic matcher supporting `+` (single-level) and `#` (multi-level suffix).
///
/// Per MQTT §4.7.2, a filter whose first level is a wildcard (`#` or `+`) never matches a topic
/// whose first level starts with `$` (e.g. `$SYS/broker/load`); an explicit `$SYS/#` does.
pub fn mqtt_topic_matches(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }
    if filter == "#" {
        return true;
    }
    if filter.is_empty() || topic.is_empty() {
        return filter == topic;
    }

    let f_levels: Vec<&str> = filter.split('/').collect();
    let t_levels: Vec<&str> = topic.split('/').collect();

    let mut fi = 0usize;
    let mut ti = 0usize;

    while fi < f_levels.len() {
        let f = f_levels[fi];
        if f == "#" {
            return fi + 1 == f_levels.len();
        }
        if ti >= t_levels.len() {
            return false;
        }
        if f != "+" && f != t_levels[ti] {
            return false;
        }
        fi += 1;
        ti += 1;
    }

    if ti == t_levels.len() {
        return true;
    }

    // Handle trailing "/#" matching parent topic without trailing slash (e.g., "a/b/#" matches "a/b")
    false
}

/// MQTT spec-compliant check including the `a/#` matches `a` rule.
pub fn mqtt_topic_matches_spec(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }
    if mqtt_topic_matches(filter, topic) {
        return true;
    }
    if let Some(prefix) = filter.strip_suffix("/#") {
        return mqtt_topic_matches(prefix, topic);
    }
    false
}

fn parse_jsonpath_predicate(expr: &str) -> Result<JsonPathPredicate> {
    let ops = [
        ("==", CompareOp::Eq),
        ("!=", CompareOp::Ne),
        (">=", CompareOp::Ge),
        ("<=", CompareOp::Le),
        (">", CompareOp::Gt),
        ("<", CompareOp::Lt),
    ];

    for (sym, op) in ops {
        if let Some((lhs, rhs)) = split_outside_quotes(expr, sym) {
            let segments = parse_path_steps(lhs.trim(), expr)?;
            let rhs_val = parse_compare_value(rhs.trim())?;
            return Ok(JsonPathPredicate {
                segments,
                op,
                rhs: rhs_val,
            });
        }
    }

    // Bare existence predicate: e.g. `$.alarm`
    let segments = parse_path_steps(expr.trim(), expr)?;
    Ok(JsonPathPredicate {
        segments,
        op: CompareOp::Exists,
        rhs: CompareValue::Null,
    })
}

fn split_outside_quotes<'a>(s: &'a str, op: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let op_bytes = op.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;

    while i + op_bytes.len() <= bytes.len() {
        let b = bytes[i];
        if b == b'"' && !in_single {
            in_double = !in_double;
        } else if b == b'\'' && !in_double {
            in_single = !in_single;
        } else if !in_single && !in_double && &bytes[i..i + op_bytes.len()] == op_bytes {
            // Avoid matching `>` inside `>=` or `<` inside `<=`
            if op_bytes.len() == 1
                && (bytes.get(i + 1) == Some(&b'=') || (i > 0 && bytes[i - 1] == b'!'))
            {
                i += 1;
                continue;
            }
            return Some((&s[..i], &s[i + op_bytes.len()..]));
        }
        i += 1;
    }

    None
}

fn parse_path_steps(lhs: &str, full_expr: &str) -> Result<Vec<PathStep>> {
    let rest = lhs
        .strip_prefix("$.")
        .ok_or_else(|| MoteError::InvalidFilter {
            expr: full_expr.to_string(),
            reason: "JSONPath must start with '$.'".to_string(),
        })?;
    if rest.is_empty() {
        return Err(MoteError::InvalidFilter {
            expr: full_expr.to_string(),
            reason: "empty JSONPath field".to_string(),
        });
    }

    let mut steps = Vec::new();
    for raw_part in rest.split('.') {
        if raw_part.is_empty() {
            return Err(MoteError::InvalidFilter {
                expr: full_expr.to_string(),
                reason: "empty path segment".to_string(),
            });
        }
        let mut cursor = raw_part;
        while let Some(bracket_pos) = cursor.find('[') {
            let key = &cursor[..bracket_pos];
            if !key.is_empty() {
                steps.push(PathStep::Key(key.to_string()));
            }
            let after = &cursor[bracket_pos + 1..];
            let close_pos = after.find(']').ok_or_else(|| MoteError::InvalidFilter {
                expr: full_expr.to_string(),
                reason: "unclosed '[' in JSONPath".to_string(),
            })?;
            let idx_str = &after[..close_pos];
            let idx = idx_str.parse::<usize>().map_err(|_| MoteError::InvalidFilter {
                expr: full_expr.to_string(),
                reason: format!("invalid array index '{idx_str}'"),
            })?;
            steps.push(PathStep::Index(idx));
            cursor = &after[close_pos + 1..];
        }
        if !cursor.is_empty() {
            steps.push(PathStep::Key(cursor.to_string()));
        }
    }

    if steps.is_empty() {
        return Err(MoteError::InvalidFilter {
            expr: full_expr.to_string(),
            reason: "no JSONPath segments found".to_string(),
        });
    }

    Ok(steps)
}

fn parse_compare_value(rhs: &str) -> Result<CompareValue> {
    if rhs.is_empty() {
        return Err(MoteError::InvalidFilter {
            expr: rhs.to_string(),
            reason: "missing comparison value".to_string(),
        });
    }
    if (rhs.starts_with('"') && rhs.ends_with('"') && rhs.len() >= 2)
        || (rhs.starts_with('\'') && rhs.ends_with('\'') && rhs.len() >= 2)
    {
        return Ok(CompareValue::Str(rhs[1..rhs.len() - 1].to_string()));
    }
    if rhs.eq_ignore_ascii_case("true") {
        return Ok(CompareValue::Bool(true));
    }
    if rhs.eq_ignore_ascii_case("false") {
        return Ok(CompareValue::Bool(false));
    }
    if rhs.eq_ignore_ascii_case("null") {
        return Ok(CompareValue::Null);
    }
    if let Ok(n) = rhs.parse::<f64>() {
        if n.is_finite() {
            return Ok(CompareValue::Number(n));
        }
    }
    Ok(CompareValue::Str(rhs.to_string()))
}

fn eval_jsonpath(pred: &JsonPathPredicate, payload: &str) -> bool {
    let trimmed = payload.trim();
    if !trimmed.starts_with('{') && !trimmed.starts_with('[') {
        return false;
    }
    let Ok(root) = serde_json::from_str::<Value>(trimmed) else {
        return false;
    };

    let mut cur = &root;
    for step in &pred.segments {
        match step {
            PathStep::Key(k) => {
                let Some(next) = cur.as_object().and_then(|m| m.get(k)) else {
                    return false;
                };
                cur = next;
            }
            PathStep::Index(i) => {
                let Some(next) = cur.as_array().and_then(|a| a.get(*i)) else {
                    return false;
                };
                cur = next;
            }
        }
    }

    if pred.op == CompareOp::Exists {
        return !cur.is_null();
    }

    match (&pred.rhs, cur) {
        (CompareValue::Number(rhs), Value::Number(lhs)) => {
            let Some(l) = lhs.as_f64() else {
                return false;
            };
            match pred.op {
                CompareOp::Eq => (l - rhs).abs() < 1e-9,
                CompareOp::Ne => (l - rhs).abs() >= 1e-9,
                CompareOp::Gt => l > *rhs,
                CompareOp::Ge => l >= *rhs,
                CompareOp::Lt => l < *rhs,
                CompareOp::Le => l <= *rhs,
                CompareOp::Exists => true,
            }
        }
        (CompareValue::Bool(rhs), Value::Bool(lhs)) => match pred.op {
            CompareOp::Eq => lhs == rhs,
            CompareOp::Ne => lhs != rhs,
            _ => false,
        },
        (CompareValue::Str(rhs), Value::String(lhs)) => match pred.op {
            CompareOp::Eq => lhs == rhs,
            CompareOp::Ne => lhs != rhs,
            CompareOp::Gt => lhs.as_str() > rhs.as_str(),
            CompareOp::Ge => lhs.as_str() >= rhs.as_str(),
            CompareOp::Lt => lhs.as_str() < rhs.as_str(),
            CompareOp::Le => lhs.as_str() <= rhs.as_str(),
            CompareOp::Exists => true,
        },
        (CompareValue::Null, Value::Null) => matches!(pred.op, CompareOp::Eq),
        (CompareValue::Null, _) => matches!(pred.op, CompareOp::Ne),
        _ => matches!(pred.op, CompareOp::Ne),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substring_matches_topic_or_payload_case_insensitive() {
        let f = TopicFilter::parse("TEMP").unwrap();
        assert!(f.matches_topic_and_payload("rack/01/temperature", "{}"));
        assert!(f.matches_topic_and_payload("rack/01/state", r#"{"temp": 42}"#));
        assert!(!f.matches_topic_and_payload("rack/01/power", r#"{"watts": 100}"#));
    }

    #[test]
    fn mqtt_wildcards_work() {
        let plus = TopicFilter::parse("factory/+/status").unwrap();
        assert!(plus.matches_topic_and_payload("factory/cnc1/status", ""));
        assert!(!plus.matches_topic_and_payload("factory/cnc1/sub/status", ""));

        let hash = TopicFilter::parse("factory/rack/#").unwrap();
        assert!(hash.matches_topic_and_payload("factory/rack", ""));
        assert!(hash.matches_topic_and_payload("factory/rack/a/b/c", ""));
        assert!(!hash.matches_topic_and_payload("factory/other/a", ""));

        assert!(mqtt_topic_matches_spec("a/b/#", "a/b"));
        assert!(mqtt_topic_matches_spec("a/b/#", "a/b/c/d"));
    }

    #[test]
    fn dollar_topics_follow_mqtt_4_7_2() {
        assert!(!mqtt_topic_matches("#", "$SYS/broker/load"));
        assert!(!mqtt_topic_matches_spec("#", "$SYS/broker/load"));
        assert!(!mqtt_topic_matches("+/broker/load", "$SYS/broker/load"));
        assert!(!mqtt_topic_matches_spec("+/#", "$SYS/broker/load"));
        assert!(mqtt_topic_matches("$SYS/#", "$SYS/broker/load"));
        assert!(mqtt_topic_matches_spec("$SYS/#", "$SYS/broker/load"));
        assert!(mqtt_topic_matches_spec("$SYS/#", "$SYS"));
        assert!(mqtt_topic_matches("$SYS/+/load", "$SYS/broker/load"));
        assert!(mqtt_topic_matches("#", "sys/broker/load"));
        // `$` only matters at the first level.
        assert!(mqtt_topic_matches("a/+", "a/$b"));
        assert!(mqtt_topic_matches_spec("a/#", "a/$b/c"));

        let f = TopicFilter::parse("#").unwrap();
        assert!(!f.matches_topic_and_payload("$SYS/broker/load", ""));
        assert!(f.matches_topic_and_payload("factory/a", ""));
        let plus = TopicFilter::parse("+/broker/load").unwrap();
        assert!(!plus.matches_topic_and_payload("$SYS/broker/load", ""));
        let sys = TopicFilter::parse("$SYS/#").unwrap();
        assert!(sys.matches_topic_and_payload("$SYS/broker/load", ""));
    }

    #[test]
    fn empty_levels_and_special_chars_match_literally() {
        assert!(mqtt_topic_matches("a//b", "a//b"));
        assert!(!mqtt_topic_matches("a//b", "a/b"));
        assert!(mqtt_topic_matches("a/+/b", "a//b"));
        assert!(mqtt_topic_matches("a/#", "a//b"));
        assert!(mqtt_topic_matches("/+", "/x"));
        assert!(!mqtt_topic_matches("+", "/x"));
        assert!(mqtt_topic_matches("sensor/温度/+", "sensor/温度/1"));
        assert!(mqtt_topic_matches("a b/+", "a b/c d"));
        assert!(mqtt_topic_matches("a/$b", "a/$b"));
        assert!(!mqtt_topic_matches("a/+", "a/b/c"));
        assert!(mqtt_topic_matches_spec("a//#", "a/"));
    }

    #[test]
    fn regex_matches_case_sensitive_and_insensitive() {
        let ci = TopicFilter::parse("/rack-[0-9]+/i").unwrap();
        assert!(ci.matches_topic_and_payload("RACK-04/temp", ""));
        assert!(!ci.matches_topic_and_payload("sensor-04/temp", ""));

        let cs = TopicFilter::parse("/ERROR/").unwrap();
        assert!(cs.matches_topic_and_payload("log", r#"{"level":"ERROR"}"#));
        assert!(!cs.matches_topic_and_payload("log", r#"{"level":"error"}"#));

        assert!(TopicFilter::parse("/[unclosed/").is_err());
    }

    #[test]
    fn jsonpath_predicates_match_numbers_strings_booleans_and_nested() {
        let f1 = TopicFilter::parse("$.temp > 40").unwrap();
        assert!(f1.matches_topic_and_payload("t", r#"{"temp": 41.2}"#));
        assert!(!f1.matches_topic_and_payload("t", r#"{"temp": 40.0}"#));

        let f2 = TopicFilter::parse(r#"$.status == "error""#).unwrap();
        assert!(f2.matches_topic_and_payload("t", r#"{"status": "error"}"#));
        assert!(!f2.matches_topic_and_payload("t", r#"{"status": "ok"}"#));

        let f3 = TopicFilter::parse("$.door_closed == false").unwrap();
        assert!(f3.matches_topic_and_payload("t", r#"{"door_closed": false}"#));
        assert!(!f3.matches_topic_and_payload("t", r#"{"door_closed": true}"#));

        let f4 = TopicFilter::parse("$.power_w <= 2000").unwrap();
        assert!(f4.matches_topic_and_payload("t", r#"{"power_w": 2000}"#));
        assert!(f4.matches_topic_and_payload("t", r#"{"power_w": 1500.5}"#));
        assert!(!f4.matches_topic_and_payload("t", r#"{"power_w": 2000.1}"#));

        let f5 = TopicFilter::parse("$.sensors[0].ok != false").unwrap();
        assert!(f5.matches_topic_and_payload("t", r#"{"sensors": [{"ok": true}]}"#));
        assert!(!f5.matches_topic_and_payload("t", r#"{"sensors": [{"ok": false}]}"#));
    }
}
