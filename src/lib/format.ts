import type {
  BrokerStats,
  DiffEntry,
  MessageRecord,
  PayloadEncoding,
  TopicNodeSnapshot
} from './types';

export const SENSITIVE_KEYS = new Set([
  'password',
  'passwd',
  'pass',
  'token',
  'access_token',
  'refresh_token',
  'secret',
  'client_secret',
  'api_key',
  'apikey',
  'authorization',
  'auth',
  'cookie',
  'private_key',
  'username',
  'user',
  'last_badge',
  'operator'
]);

export function escapeHtml(str: string): string {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export function byteLength(str: string): number {
  return new TextEncoder().encode(str || '').length;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

export function formatClock(tsMs: number): string {
  const d = new Date(tsMs);
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  const ss = String(d.getSeconds()).padStart(2, '0');
  return `${hh}:${mm}:${ss}`;
}

export function formatRelativeTime(tsMs: number, nowMs: number = Date.now()): string {
  const diffSec = Math.max(0, Math.floor((nowMs - tsMs) / 1000));
  if (diffSec < 2) return 'just now';
  if (diffSec < 60) return `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  return `${diffDay}d ago`;
}

export function tryParseJson(str: string): { ok: boolean; value: unknown } {
  if (typeof str !== 'string' || !str.trim()) {
    return { ok: false, value: null };
  }
  try {
    const val: unknown = JSON.parse(str);
    if (typeof val === 'object' && val !== null) {
      return { ok: true, value: val };
    }
    return { ok: false, value: val };
  } catch {
    return { ok: false, value: null };
  }
}

export function maskHost(host: string, port: number, privacy: boolean): string {
  if (privacy) return '•••.•••.•••.•••:••••';
  return `${host}:${port}`;
}

export function maskSensitiveValue(value: unknown, privacy: boolean): unknown {
  if (!privacy || value === null || typeof value !== 'object') {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => maskSensitiveValue(item, privacy));
  }
  const src = value as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(src)) {
    const lower = key.toLowerCase();
    if (
      SENSITIVE_KEYS.has(lower) ||
      lower.includes('password') ||
      lower.includes('secret') ||
      lower.includes('token')
    ) {
      out[key] = '••••••••';
    } else {
      out[key] = maskSensitiveValue(src[key], privacy);
    }
  }
  return out;
}

export function maskPayloadText(text: string, privacy: boolean): string {
  if (!privacy) return text;
  const parsed = tryParseJson(text);
  if (parsed.ok) {
    return JSON.stringify(maskSensitiveValue(parsed.value, true));
  }
  // Mask IPv4 addresses in plain text previews when Privacy Mode is on
  return text.replace(/\b(?:\d{1,3}\.){3}\d{1,3}\b/g, '•••.•••.•••.•••');
}

export interface HighlightedLine {
  lineNo: number;
  html: string;
}

export function highlightJsonLines(jsonStr: string, privacy = false): HighlightedLine[] | null {
  const parsed = tryParseJson(jsonStr);
  if (!parsed.ok) return null;
  const masked = maskSensitiveValue(parsed.value, privacy);
  const pretty = JSON.stringify(masked, null, 2);
  return pretty.split('\n').map((line, idx) => {
    const html = escapeHtml(line).replace(
      /(&quot;(?:\\u[a-fA-F0-9]{4}|\\[^u]|[^\\&]|&(?!quot;))*&quot;(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g,
      (match) => {
        if (match.startsWith('&quot;')) {
          if (match.endsWith(':')) {
            return `<span class="syn-key">${match.slice(0, -1)}</span><span class="syn-punct">:</span>`;
          }
          return `<span class="syn-str">${match}</span>`;
        }
        if (match === 'true' || match === 'false') {
          return `<span class="syn-bool">${match}</span>`;
        }
        if (match === 'null') {
          return `<span class="syn-null">${match}</span>`;
        }
        return `<span class="syn-num">${match}</span>`;
      }
    );
    return { lineNo: idx + 1, html };
  });
}

export function highlightJsonHtml(jsonStr: string, privacy = false): string {
  const lines = highlightJsonLines(jsonStr, privacy);
  if (!lines) return escapeHtml(jsonStr);
  return lines
    .map(
      (l) =>
        `<div class="code-line"><span class="code-ln">${l.lineNo}</span><span>${l.html}</span></div>`
    )
    .join('');
}

export interface HexDumpRow {
  offset: string;
  hex: string;
  ascii: string;
}

export function bytesToHex(bytes: Uint8Array | number[]): string {
  const arr = Array.from(bytes);
  return arr.map((b) => b.toString(16).padStart(2, '0')).join(' ');
}

export function parseHexString(str: string): Uint8Array | null {
  const cleaned = str.replace(/[^0-9a-fA-F]/g, '');
  if (cleaned.length === 0 || cleaned.length % 2 !== 0) return null;
  const bytes = new Uint8Array(cleaned.length / 2);
  for (let i = 0; i < cleaned.length; i += 2) {
    bytes[i / 2] = parseInt(cleaned.slice(i, i + 2), 16);
  }
  return bytes;
}

export function base64ToBytes(b64: string): Uint8Array {
  if (!b64) return new Uint8Array(0);
  try {
    const bin = atob(b64);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      out[i] = bin.charCodeAt(i);
    }
    return out;
  } catch {
    return new TextEncoder().encode(b64);
  }
}

export function bytesToBase64(bytes: Uint8Array | number[]): string {
  const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  let bin = '';
  for (let i = 0; i < arr.length; i++) {
    bin += String.fromCharCode(arr[i]);
  }
  return btoa(bin);
}

export function payloadToBytes(payloadText: string, encoding: PayloadEncoding): Uint8Array {
  if (encoding === 'binary') {
    return base64ToBytes(payloadText);
  }
  return new TextEncoder().encode(payloadText || '');
}

export function formatHexDump(input: Uint8Array | string, encoding: PayloadEncoding = 'utf8'): HexDumpRow[] {
  const bytes = typeof input === 'string' ? payloadToBytes(input, encoding) : input;
  const rows: HexDumpRow[] = [];
  for (let off = 0; off < bytes.length; off += 16) {
    const slice = bytes.subarray(off, off + 16);
    const hex = Array.from(slice)
      .map((b) => b.toString(16).padStart(2, '0'))
      .join(' ')
      .padEnd(47, ' ');
    let ascii = '';
    for (let i = 0; i < slice.length; i++) {
      const b = slice[i];
      ascii += b >= 32 && b <= 126 ? String.fromCharCode(b) : '.';
    }
    rows.push({
      offset: off.toString(16).padStart(4, '0'),
      hex,
      ascii
    });
  }
  return rows;
}

export function formatHexDumpText(input: Uint8Array | string, encoding: PayloadEncoding = 'utf8'): string {
  return formatHexDump(input, encoding)
    .map((r) => `${r.offset}  ${r.hex}  |${r.ascii}|`)
    .join('\n');
}

/* ============================================================
   CLIENT-SIDE INSTANT FILTER
   Supports:
   - Substring (topic or payload preview)
   - MQTT wildcards (+ and #)
   - Regex (/pattern/ or /pattern/i)
   - JSONPath predicate ($.field == value, !=, >, >=, <, <=)
   ============================================================ */

export function mqttWildcardMatch(topic: string, pattern: string): boolean {
  const p = (pattern || '').trim();
  if (!p) return true;
  const tSegs = topic.split('/');
  const pSegs = p.split('/');
  // MQTT 5.0 §4.7.2: a topic starting with '$' is NOT matched by a filter starting
  // with a wildcard ('#' or '+'). Only an explicit '$SYS/#'-style prefix matches it.
  if (tSegs[0].startsWith('$') && (pSegs[0] === '#' || pSegs[0] === '+')) return false;
  for (let i = 0; i < pSegs.length; i++) {
    if (pSegs[i] === '#') return true;
    if (i >= tSegs.length) return false;
    if (pSegs[i] !== '+' && pSegs[i] !== tSegs[i]) return false;
  }
  return tSegs.length === pSegs.length;
}

function resolveJsonPath(obj: unknown, path: string): unknown {
  const clean = path.replace(/^\$\.?/, '');
  if (!clean) return obj;
  const segments = clean.split('.');
  let current: unknown = obj;
  for (const seg of segments) {
    if (current === null || current === undefined || typeof current !== 'object') {
      return undefined;
    }
    current = (current as Record<string, unknown>)[seg];
  }
  return current;
}

function parseFilterLiteral(raw: string): unknown {
  const s = raw.trim();
  if ((s.startsWith('"') && s.endsWith('"')) || (s.startsWith("'") && s.endsWith("'"))) {
    return s.slice(1, -1);
  }
  if (s === 'true') return true;
  if (s === 'false') return false;
  if (s === 'null') return null;
  const num = Number(s);
  if (!Number.isNaN(num) && s !== '') return num;
  return s;
}

export function evaluateJsonPathFilter(payloadText: string, query: string): boolean {
  const m = query.trim().match(/^(\$\.[a-zA-Z0-9_.\-]+)\s*(==|!=|>=|<=|>|<)\s*(.+)$/);
  if (!m) return false;
  const parsed = tryParseJson(payloadText);
  if (!parsed.ok) return false;

  const actual = resolveJsonPath(parsed.value, m[1]);
  if (actual === undefined) return false;

  const op = m[2];
  const expected = parseFilterLiteral(m[3]);

  if (op === '==') return actual === expected || String(actual) === String(expected);
  if (op === '!=') return actual !== expected && String(actual) !== String(expected);

  if (typeof actual === 'number' && typeof expected === 'number') {
    if (op === '>') return actual > expected;
    if (op === '>=') return actual >= expected;
    if (op === '<') return actual < expected;
    if (op === '<=') return actual <= expected;
  }
  return false;
}

export function matchesFilter(topic: string, payloadText: string, query: string): boolean {
  const q = (query || '').trim();
  if (!q) return true;

  // 1. JSONPath predicate: $.temp_c > 40 or $.status == "error"
  if (q.startsWith('$.')) {
    return evaluateJsonPathFilter(payloadText, q);
  }

  // 2. Regex: /pattern/ or /pattern/i
  if (q.startsWith('/') && q.length >= 2) {
    const lastSlash = q.lastIndexOf('/');
    if (lastSlash > 0) {
      const pattern = q.slice(1, lastSlash);
      const flags = q.slice(lastSlash + 1);
      if (/^[gimsuy]*$/.test(flags)) {
        try {
          const rx = new RegExp(pattern, flags);
          return rx.test(topic) || rx.test(payloadText);
        } catch {
          return false;
        }
      }
    }
  }

  // 3. MQTT Wildcards (+ or #)
  if (q.includes('+') || q.includes('#')) {
    return mqttWildcardMatch(topic.toLowerCase(), q.toLowerCase());
  }

  // 4. Plain substring match on topic or payload preview
  const lower = q.toLowerCase();
  return topic.toLowerCase().includes(lower) || payloadText.toLowerCase().includes(lower);
}

export function filterTopicTree(
  nodes: TopicNodeSnapshot[],
  query: string
): TopicNodeSnapshot[] {
  const q = (query || '').trim();
  if (!q) return nodes;

  const out: TopicNodeSnapshot[] = [];
  for (const node of nodes) {
    const filteredChildren = filterTopicTree(node.children, q);
    const isLeafMatch =
      node.messageCount > 0 && matchesFilter(node.fullTopic, node.preview, q);
    if (isLeafMatch || filteredChildren.length > 0) {
      out.push({
        ...node,
        children: filteredChildren
      });
    }
  }
  return out;
}

export function flattenLeafTopics(nodes: TopicNodeSnapshot[]): TopicNodeSnapshot[] {
  const leaves: TopicNodeSnapshot[] = [];
  const walk = (list: TopicNodeSnapshot[]) => {
    for (const n of list) {
      if (n.messageCount > 0 && !n.isOverflow) {
        leaves.push(n);
      }
      if (n.children.length > 0) {
        walk(n.children);
      }
    }
  };
  walk(nodes);
  return leaves;
}

export function collectFolderPaths(nodes: TopicNodeSnapshot[]): string[] {
  const paths: string[] = [];
  const walk = (list: TopicNodeSnapshot[]) => {
    for (const n of list) {
      if (n.children.length > 0) {
        paths.push(n.fullTopic);
        walk(n.children);
      }
    }
  };
  walk(nodes);
  return paths;
}

/* ============================================================
   NON-MUTATING TEMPLATE MACRO PREVIEW & JSON FORMATTER
   Supports: {{now}}, {{timestamp}}, {{iso_now}}, {{uuid}},
             {{rand(a,b)}}, {{seq}}
   ============================================================ */

export interface MacroPreviewOptions {
  nowMs?: number;
  uuidFn?: () => string;
  randFn?: () => number;
}

function defaultUuid4(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
  });
}

/**
 * Pure, non-mutating macro expansion preview.
 * Does NOT mutate any external sequence counter — caller decides when to increment `seq`.
 */
export function previewMacros(
  template: string,
  seq: number,
  opts: MacroPreviewOptions = {}
): { text: string; nextSeq: number; hasMacros: boolean } {
  const nowMs = opts.nowMs ?? Date.now();
  const iso = new Date(nowMs).toISOString();
  const uuidFn = opts.uuidFn ?? defaultUuid4;
  const randFn = opts.randFn ?? Math.random;

  let localSeq = seq;
  let hasMacros = false;

  const text = template.replace(
    /\{\{\s*(now|timestamp|iso_now|iso_time|uuid|seq|rand\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\))\s*\}\}/g,
    (_, token: string, loStr?: string, hiStr?: string) => {
      hasMacros = true;
      if (token === 'now' || token === 'timestamp') return String(nowMs);
      if (token === 'iso_now' || token === 'iso_time') return iso;
      if (token === 'uuid') return uuidFn();
      if (token === 'seq') return String(localSeq++);
      if (loStr !== undefined && hiStr !== undefined) {
        const lo = Number(loStr);
        const hi = Number(hiStr);
        const val = lo + randFn() * (hi - lo);
        return String(Number(val.toFixed(1)));
      }
      return _;
    }
  );

  return { text, nextSeq: localSeq, hasMacros };
}

export function formatJsonPreservingMacros(raw: string): { ok: boolean; formatted: string } {
  const tokens: string[] = [];
  const safe = raw.replace(/\{\{[^}]+\}\}/g, (m) => {
    const idx = tokens.length;
    tokens.push(m);
    return `987654321${idx}`;
  });
  const parsed = tryParseJson(safe);
  if (!parsed.ok) {
    return { ok: false, formatted: raw };
  }
  let pretty = JSON.stringify(parsed.value, null, 2);
  tokens.forEach((tok, idx) => {
    pretty = pretty.replace(`987654321${idx}`, tok);
  });
  return { ok: true, formatted: pretty };
}

export function computeJsonDiff(
  prevText: string,
  nextText: string,
  privacy = false
): DiffEntry[] {
  const a = tryParseJson(prevText);
  const b = tryParseJson(nextText);
  if (!a.ok || !b.ok || Array.isArray(a.value) || Array.isArray(b.value)) {
    if (prevText === nextText) return [];
    return [
      {
        path: '$',
        kind: 'changed',
        prevVal: maskPayloadText(prevText, privacy),
        nextVal: maskPayloadText(nextText, privacy),
        numericDelta: null
      }
    ];
  }

  const objA = maskSensitiveValue(a.value, privacy) as Record<string, unknown>;
  const objB = maskSensitiveValue(b.value, privacy) as Record<string, unknown>;
  const keys = Array.from(new Set([...Object.keys(objA), ...Object.keys(objB)]));

  return keys.map((key) => {
    const hasA = Object.prototype.hasOwnProperty.call(objA, key);
    const hasB = Object.prototype.hasOwnProperty.call(objB, key);
    const valA = hasA ? objA[key] : undefined;
    const valB = hasB ? objB[key] : undefined;

    let kind: DiffEntry['kind'] = 'unchanged';
    if (!hasA && hasB) kind = 'added';
    else if (hasA && !hasB) kind = 'removed';
    else if (JSON.stringify(valA) !== JSON.stringify(valB)) kind = 'changed';

    let numericDelta: number | null = null;
    if (kind === 'changed' && typeof valA === 'number' && typeof valB === 'number') {
      numericDelta = Number((valB - valA).toFixed(3));
    }

    return {
      path: key,
      kind,
      prevVal: hasA ? JSON.stringify(valA) : null,
      nextVal: hasB ? JSON.stringify(valB) : null,
      numericDelta
    };
  });
}

export function extractQuietMetric(node: TopicNodeSnapshot): string {
  if (node.isOverflow) return 'overflow';
  if (node.msgPerSec >= 0.2) {
    return `${node.msgPerSec.toFixed(1)}/s`;
  }
  if (node.encoding === 'binary') {
    return 'bin';
  }
  const p = tryParseJson(node.preview);
  if (p.ok && !Array.isArray(p.value) && p.value !== null) {
    const o = p.value as Record<string, unknown>;
    if (typeof o.temp_c === 'number') return `${o.temp_c}°C`;
    if (typeof o.power_w === 'number') return `${o.power_w}W`;
    if (typeof o.rpm === 'number') return `${o.rpm}`;
    if (typeof o.humidity_pct === 'number') return `${o.humidity_pct}%`;
    if (typeof o.pressure_bar === 'number') return `${o.pressure_bar}b`;
    if (typeof o.cpu_pct === 'number') return `${o.cpu_pct}%`;
    if (typeof o.contact === 'string') return o.contact;
    if (typeof o.mode === 'string') return o.mode;
  }
  return `${node.messageCount}`;
}

export function getMessageCopyText(msg: MessageRecord): string {
  if (msg.encoding === 'binary') {
    return bytesToHex(base64ToBytes(msg.payloadText));
  }
  return msg.payloadText;
}


/* ============================================================
   FILTER VALIDATION (surface invalid regex / JSONPath cleanly)
   ============================================================ */

/** Returns a concise human error for a malformed filter query, or null when valid. */
export function validateFilterQuery(query: string): string | null {
  const q = (query || '').trim();
  if (!q) return null;
  if (q.startsWith('$.')) {
    return /^(\$\.[a-zA-Z0-9_.\-]+)\s*(==|!=|>=|<=|>|<)\s*(.+)$/.test(q)
      ? null
      : 'Invalid JSONPath — expected $.field <op> value (==, !=, >, >=, <, <=)';
  }
  if (q.startsWith('/') && q.length >= 2) {
    const lastSlash = q.lastIndexOf('/');
    if (lastSlash > 0) {
      const flags = q.slice(lastSlash + 1);
      if (/^[gimsuy]*$/.test(flags)) {
        try {
          new RegExp(q.slice(1, lastSlash), flags);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          return `Invalid regex — ${msg.replace(/^Invalid regular expression:\s*/i, '')}`;
        }
      }
    }
  }
  return null;
}

/* ============================================================
   HONEST BACKEND HEALTH (evicted / dropped / storage / keyring)
   ============================================================ */

export interface HealthNote {
  kind: 'evicted' | 'dropped' | 'history' | 'keyring';
  tone: 'muted' | 'warn';
  short: string;
  detail: string;
}

export function describeBackendHealth(stats: BrokerStats | null | undefined): HealthNote[] {
  if (!stats) return [];
  const notes: HealthNote[] = [];
  const evicted = stats.evictedCount ?? 0;
  if (evicted > 0) {
    notes.push({
      kind: 'evicted',
      tone: 'muted',
      short: `Ring evicted ${evicted.toLocaleString('en-US')}`,
      detail: `Ring evicted ${evicted.toLocaleString('en-US')} (oldest rotated, not MQTT loss)`
    });
  }
  const dropped = stats.droppedInbound ?? 0;
  if (dropped > 0) {
    notes.push({
      kind: 'dropped',
      tone: 'warn',
      short: `Dropped ${dropped.toLocaleString('en-US')}`,
      detail: `Dropped ${dropped.toLocaleString('en-US')} (backpressure)`
    });
  }
  const histDropped = stats.historyDropped ?? 0;
  if (stats.historyError || histDropped > 0) {
    const parts: string[] = [];
    if (stats.historyError) parts.push(stats.historyError);
    if (histDropped > 0) parts.push(`${histDropped.toLocaleString('en-US')} not persisted`);
    notes.push({
      kind: 'history',
      tone: 'warn',
      short: 'History storage error',
      detail: `SQLite history: ${parts.join(' · ')}`
    });
  }
  if (stats.keyringEphemeral === true) {
    notes.push({
      kind: 'keyring',
      tone: 'muted',
      short: 'Session-only secrets',
      detail: 'Session-only secrets (OS keyring unavailable)'
    });
  }
  return notes;
}

/* ============================================================
   HISTORY BROWSER HELPERS
   ============================================================ */

export type HistoryRange = '1h' | '24h' | '7d' | 'all';

export function historyRangeFromTs(range: HistoryRange, nowMs: number = Date.now()): number | null {
  switch (range) {
    case '1h':
      return nowMs - 3_600_000;
    case '24h':
      return nowMs - 86_400_000;
    case '7d':
      return nowMs - 7 * 86_400_000;
    default:
      return null;
  }
}

export function formatHistoryWindow(offset: number, rowCount: number, total: number): string {
  if (total <= 0 || rowCount <= 0) return 'No matching messages';
  const start = offset + 1;
  const end = offset + rowCount;
  return `Showing ${start.toLocaleString('en-US')}–${end.toLocaleString('en-US')} of ${total.toLocaleString('en-US')}`;
}

export function formatDateTime(tsMs: number): string {
  const d = new Date(tsMs);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

/** One JSONL line per message. With `maskSensitive`, secrets/IPs/binary are redacted. */
export function messageToJsonlLine(msg: MessageRecord, maskSensitive: boolean): string {
  const rec: MessageRecord = maskSensitive
    ? {
        ...msg,
        payloadText:
          msg.encoding === 'binary' ? '' : maskPayloadText(msg.payloadText, true),
        payloadHex: null
      }
    : msg;
  return JSON.stringify(rec);
}

export function buildHistoryJsonl(rows: MessageRecord[], maskSensitive: boolean): string {
  return rows.map((r) => messageToJsonlLine(r, maskSensitive)).join('\n');
}

/** Bounded, honest reason line for the inline connection status bar. */
export function conciseStatusDetail(detail: string | null | undefined, max = 110): string {
  const t = (detail || '').replace(/\s+/g, ' ').trim();
  if (t.length <= max) return t;
  return `${t.slice(0, max - 1)}…`;
}
