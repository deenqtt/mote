import { describe, it, expect } from 'vitest';
import {
  escapeHtml,
  highlightJsonHtml,
  formatHexDump,
  formatHexDumpText,
  formatRelativeTime,
  matchesFilter,
  mqttWildcardMatch,
  maskHost,
  maskSensitiveValue,
  maskPayloadText,
  previewMacros,
  formatJsonPreservingMacros,
  computeJsonDiff,
  bytesToBase64,
  parseHexString,
  validateFilterQuery,
  describeBackendHealth,
  historyRangeFromTs,
  formatHistoryWindow,
  formatDateTime,
  messageToJsonlLine,
  buildHistoryJsonl,
  conciseStatusDetail
} from './format';
import type { BrokerStats, MessageRecord } from './types';

describe('format.ts — escaping & JSON syntax highlighting', () => {
  it('escapes HTML special characters safely', () => {
    expect(escapeHtml(`<img src="x" onerror='alert(1)'> &`)).toBe(
      '&lt;img src=&quot;x&quot; onerror=&#39;alert(1)&#39;&gt; &amp;'
    );
  });

  it('highlights valid JSON with syntax classes and masks sensitive keys in privacy mode', () => {
    const raw = JSON.stringify({
      temp_c: 42.5,
      status: 'nominal',
      password: 'super-secret-value',
      operator: 'deden',
      ok: true,
      alert: null
    });

    const normalHtml = highlightJsonHtml(raw, false);
    expect(normalHtml).toContain('syn-key');
    expect(normalHtml).toContain('syn-num');
    expect(normalHtml).toContain('syn-str');
    expect(normalHtml).toContain('syn-bool');
    expect(normalHtml).toContain('syn-null');
    expect(normalHtml).toContain('super-secret-value');

    const privateHtml = highlightJsonHtml(raw, true);
    expect(privateHtml).not.toContain('super-secret-value');
    expect(privateHtml).not.toContain('deden');
    expect(privateHtml).toContain('••••••••');
    expect(privateHtml).toContain('42.5');
  });
});

describe('format.ts — hex dump & binary parsing', () => {
  it('formats binary bytes into offset/hex/ascii rows cleanly', () => {
    const bytes = new Uint8Array([0xaa, 0x55, 0x48, 0x69, 0x00, 0x7f, 0x21]);
    const rows = formatHexDump(bytes);
    expect(rows).toHaveLength(1);
    expect(rows[0].offset).toBe('0000');
    expect(rows[0].hex.startsWith('aa 55 48 69 00 7f 21')).toBe(true);
    expect(rows[0].ascii).toBe('.UHi..!');

    const text = formatHexDumpText(bytesToBase64(bytes), 'binary');
    expect(text).toContain('0000  aa 55 48 69 00 7f 21');
    expect(text).toContain('|.UHi..!|');
  });

  it('formats multi-row (>16 bytes) hex dumps with proper 16-byte offsets', () => {
    const bytes = new Uint8Array(20);
    for (let i = 0; i < 20; i++) bytes[i] = 0x41 + i;
    const rows = formatHexDump(bytes);
    expect(rows).toHaveLength(2);
    expect(rows[0].offset).toBe('0000');
    expect(rows[0].ascii).toBe('ABCDEFGHIJKLMNOP');
    expect(rows[1].offset).toBe('0010');
    expect(rows[1].ascii).toBe('QRST');
  });

  it('parses valid hex strings and rejects odd-length strings', () => {
    const parsed = parseHexString('AA 55 01 ff');
    expect(parsed).toEqual(new Uint8Array([0xaa, 0x55, 0x01, 0xff]));
    expect(parseHexString('ABC')).toBeNull();
    expect(parseHexString('')).toBeNull();
  });
});

describe('format.ts — relative timestamps', () => {
  it('formats just now, seconds, minutes, hours, and days', () => {
    const now = 1_700_000_000_000;
    expect(formatRelativeTime(now - 500, now)).toBe('just now');
    expect(formatRelativeTime(now - 15_000, now)).toBe('15s ago');
    expect(formatRelativeTime(now - 180_000, now)).toBe('3m ago');
    expect(formatRelativeTime(now - 7_200_000, now)).toBe('2h ago');
    expect(formatRelativeTime(now - 172_800_000, now)).toBe('2d ago');
  });
});

describe('format.ts — instant filter (substring, wildcard, regex, JSONPath)', () => {
  it('supports MQTT + and # wildcards', () => {
    expect(mqttWildcardMatch('smartrack/rack-01/temp', 'smartrack/+/temp')).toBe(true);
    expect(mqttWildcardMatch('smartrack/rack-01/power', 'smartrack/+/temp')).toBe(false);
    expect(mqttWildcardMatch('smartrack/rack-01/sub/temp', 'smartrack/#')).toBe(true);
    expect(matchesFilter('smartrack/rack-01/temp', '{}', 'smartrack/+/temp')).toBe(true);
    expect(matchesFilter('cnc/mill-02/spindle', '{}', 'smartrack/#')).toBe(false);
  });

  it('supports plain substring on topic and payload', () => {
    expect(matchesFilter('smartrack/rack-01/temp', '{"status":"warm"}', 'rack-01')).toBe(true);
    expect(matchesFilter('smartrack/rack-01/temp', '{"status":"warm"}', 'warm')).toBe(true);
    expect(matchesFilter('smartrack/rack-01/temp', '{"status":"warm"}', 'cold')).toBe(false);
  });

  it('supports /regex/ and /regex/i filters safely', () => {
    expect(matchesFilter('smartrack/rack-01/temp', '{}', '/rack-\\d+/')).toBe(true);
    expect(matchesFilter('smartrack/RACK-02/temp', '{}', '/rack-\\d+/i')).toBe(true);
    expect(matchesFilter('smartrack/RACK-02/temp', '{}', '/rack-\\d+/')).toBe(false);
    // Invalid regex must fail safely without throwing
    expect(matchesFilter('smartrack/rack-01/temp', '{}', '/[unclosed/')).toBe(false);
  });

  it('supports JSONPath numeric, string, boolean, and nested predicates', () => {
    const payload = JSON.stringify({
      temp_c: 44.2,
      status: 'warm',
      door_closed: false,
      nested: { power_w: 1850 }
    });

    expect(matchesFilter('t', payload, '$.temp_c > 40')).toBe(true);
    expect(matchesFilter('t', payload, '$.temp_c < 40')).toBe(false);
    expect(matchesFilter('t', payload, '$.temp_c >= 44.2')).toBe(true);
    expect(matchesFilter('t', payload, '$.temp_c <= 44.2')).toBe(true);
    expect(matchesFilter('t', payload, '$.status == "warm"')).toBe(true);
    expect(matchesFilter('t', payload, '$.status != "nominal"')).toBe(true);
    expect(matchesFilter('t', payload, '$.door_closed == false')).toBe(true);
    expect(matchesFilter('t', payload, '$.nested.power_w > 1800')).toBe(true);
    expect(matchesFilter('t', 'not-json', '$.temp_c > 40')).toBe(false);
  });
});

describe('format.ts — Privacy Mode masking', () => {
  it('masks broker host:port and sensitive JSON fields recursively', () => {
    expect(maskHost('10.8.1.84', 8883, false)).toBe('10.8.1.84:8883');
    expect(maskHost('10.8.1.84', 8883, true)).toBe('•••.•••.•••.•••:••••');

    const obj = {
      host: 'ok',
      auth_token: 'abc',
      nested: { last_badge: 'GSPE-0419', temp_c: 26.4 }
    };
    const masked = maskSensitiveValue(obj, true) as Record<string, unknown>;
    expect(masked.auth_token).toBe('••••••••');
    expect((masked.nested as Record<string, unknown>).last_badge).toBe('••••••••');
    expect((masked.nested as Record<string, unknown>).temp_c).toBe(26.4);

    expect(maskPayloadText('connected to 10.8.1.84 ok', true)).toBe(
      'connected to •••.•••.•••.••• ok'
    );
  });
});

describe('format.ts — non-mutating template macro preview & JSON formatter', () => {
  it('expands all supported macros without mutating caller sequence state', () => {
    const tpl =
      '{"now":{{now}},"ts":{{timestamp}},"iso":"{{iso_now}}","id":"{{uuid}}","r":{{rand(10,20)}},"s1":{{seq}},"s2":{{seq}}}';
    const seq = 7;

    const first = previewMacros(tpl, seq, {
      nowMs: 1_700_000_000_000,
      uuidFn: () => '00000000-0000-4000-8000-000000000001',
      randFn: () => 0.5
    });
    const second = previewMacros(tpl, seq, {
      nowMs: 1_700_000_000_000,
      uuidFn: () => '00000000-0000-4000-8000-000000000001',
      randFn: () => 0.5
    });

    expect(first.hasMacros).toBe(true);
    expect(first.nextSeq).toBe(9);
    expect(first.text).toBe(second.text);
    const parsed = JSON.parse(first.text) as Record<string, unknown>;
    expect(parsed.now).toBe(1_700_000_000_000);
    expect(parsed.ts).toBe(1_700_000_000_000);
    expect(parsed.iso).toBe('2023-11-14T22:13:20.000Z');
    expect(parsed.id).toBe('00000000-0000-4000-8000-000000000001');
    expect(parsed.r).toBe(15);
    expect(parsed.s1).toBe(7);
    expect(parsed.s2).toBe(8);
  });

  it('formats JSON while preserving template macro tokens intact', () => {
    const raw = '{"temp":{{rand(20,30)}},"ts":"{{iso_now}}","seq":{{seq}}}';
    const res = formatJsonPreservingMacros(raw);
    expect(res.ok).toBe(true);
    expect(res.formatted).toContain('"temp": {{rand(20,30)}}');
    expect(res.formatted).toContain('"ts": "{{iso_now}}"');
    expect(res.formatted).toContain('"seq": {{seq}}');
  });

  it('computes structured JSON diff with numeric deltas', () => {
    const prev = JSON.stringify({ temp_c: 26.4, power_w: 1819, mode: 'idle' });
    const next = JSON.stringify({ temp_c: 26.8, power_w: 1842.5, mode: 'run', fan: 2400 });
    const diff = computeJsonDiff(prev, next);
    const temp = diff.find((d) => d.path === 'temp_c');
    const power = diff.find((d) => d.path === 'power_w');
    const fan = diff.find((d) => d.path === 'fan');
    expect(temp?.kind).toBe('changed');
    expect(temp?.numericDelta).toBe(0.4);
    expect(power?.numericDelta).toBe(23.5);
    expect(fan?.kind).toBe('added');
  });
});

describe('format.ts — MQTT 5.0 §4.7.2 $SYS wildcard rules', () => {
  it('does NOT match $SYS/... topics against leading # or + wildcards', () => {
    expect(mqttWildcardMatch('$SYS/broker/clients/connected', '#')).toBe(false);
    expect(mqttWildcardMatch('$SYS/broker/version', '+/broker/version')).toBe(false);
    expect(mqttWildcardMatch('$SYS/broker/version', '+/#')).toBe(false);
    expect(mqttWildcardMatch('$SYS', '+')).toBe(false);
    expect(matchesFilter('$SYS/broker/load/messages/received/1min', '{}', '#')).toBe(false);
    expect(matchesFilter('$SYS/broker/clients', '{}', '+/broker/clients')).toBe(false);
  });

  it('DOES match $SYS/... when the pattern explicitly starts with $SYS', () => {
    expect(mqttWildcardMatch('$SYS/broker/clients/connected', '$SYS/#')).toBe(true);
    expect(mqttWildcardMatch('$SYS/broker/version', '$SYS/+/version')).toBe(true);
    expect(mqttWildcardMatch('$SYS/broker/version', '$SYS/broker/+')).toBe(true);
    expect(matchesFilter('$SYS/broker/uptime', '{}', '$SYS/#')).toBe(true);
  });

  it('still matches non-$ topics against # and +', () => {
    expect(mqttWildcardMatch('sensors/rack-1/temp', '#')).toBe(true);
    expect(mqttWildcardMatch('sensors/rack-1/temp', '+/rack-1/+')).toBe(true);
  });
});

describe('format.ts — filter validation & backend health helpers', () => {
  it('validates regex and JSONPath queries without throwing', () => {
    expect(validateFilterQuery('')).toBeNull();
    expect(validateFilterQuery('smartrack/+/temp')).toBeNull();
    expect(validateFilterQuery('/rack-\\d+/i')).toBeNull();
    expect(validateFilterQuery('$.temp_c >= 40')).toBeNull();

    expect(validateFilterQuery('/[unclosed/')).toMatch(/Invalid regex/i);
    expect(validateFilterQuery('$.temp_c')).toMatch(/Invalid JSONPath/i);
    expect(validateFilterQuery('$.temp_c ~= 40')).toMatch(/Invalid JSONPath/i);
  });

  it('describes overflow, drops, SQLite errors, and ephemeral keyring honestly', () => {
    const base: BrokerStats = {
      brokerId: 'b1',
      status: 'connected',
      statusDetail: null,
      topicCount: 10,
      totalMessages: 500,
      msgPerSec: 12.5,
      paused: false,
      bufferedWhilePaused: 0,
      treeCapped: false,
      ringBytes: 4096
    };
    expect(describeBackendHealth(base)).toEqual([]);

    const notes = describeBackendHealth({
      ...base,
      evictedCount: 1200,
      droppedInbound: 42,
      historyDropped: 7,
      historyError: 'disk I/O error',
      keyringEphemeral: true
    });
    expect(notes.map((n) => n.kind)).toEqual(['evicted', 'dropped', 'history', 'keyring']);
    expect(notes[0].detail).toContain('not MQTT loss');
    expect(notes[1].detail).toContain('backpressure');
    expect(notes[2].detail).toContain('disk I/O error');
    expect(notes[3].detail).toContain('Session-only secrets');
  });

  it('truncates long status details cleanly and collapses whitespace', () => {
    expect(conciseStatusDetail('  TLS   handshake failed  ')).toBe('TLS handshake failed');
    const long = 'connection refused '.repeat(12);
    const out = conciseStatusDetail(long, 40);
    expect(out.length).toBe(40);
    expect(out.endsWith('…')).toBe(true);
  });
});

describe('format.ts — History browser helpers & JSONL masking', () => {
  it('computes range timestamps, pagination window labels, and formatted timestamps', () => {
    const now = Date.UTC(2026, 11, 23, 12, 0, 0);
    expect(historyRangeFromTs('1h', now)).toBe(now - 3_600_000);
    expect(historyRangeFromTs('24h', now)).toBe(now - 86_400_000);
    expect(historyRangeFromTs('7d', now)).toBe(now - 7 * 86_400_000);
    expect(historyRangeFromTs('all', now)).toBeNull();

    expect(formatHistoryWindow(0, 0, 0)).toBe('No matching messages');
    expect(formatHistoryWindow(0, 50, 142)).toBe('Showing 1–50 of 142');
    expect(formatHistoryWindow(100, 42, 142)).toBe('Showing 101–142 of 142');

    expect(formatDateTime(now)).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/);
  });

  it('exports JSONL and respects privacy masking for JSON, text, and binary payloads', () => {
    const jsonMsg: MessageRecord = {
      id: 1,
      brokerId: 'b1',
      topic: 'smartrack/auth',
      tsMs: 1_700_000_000_000,
      qos: 1,
      retain: false,
      outgoing: false,
      sizeBytes: 42,
      encoding: 'json',
      payloadText: JSON.stringify({ temp_c: 26.5, api_key: 'sk-live-secret' }),
      payloadHex: null,
      v5: null
    };
    const binMsg: MessageRecord = {
      ...jsonMsg,
      id: 2,
      encoding: 'binary',
      payloadText: 'qFU=',
      payloadHex: 'aa 55'
    };

    const unmasked = messageToJsonlLine(jsonMsg, false);
    expect(unmasked).toContain('sk-live-secret');

    const maskedJsonl = buildHistoryJsonl([jsonMsg, binMsg], true);
    const lines = maskedJsonl.split('\n');
    expect(lines).toHaveLength(2);
    expect(lines[0]).not.toContain('sk-live-secret');
    expect(lines[0]).toContain('••••••••');
    expect(lines[0]).toContain('26.5');
    const parsedBin = JSON.parse(lines[1]) as MessageRecord;
    expect(parsedBin.payloadText).toBe('');
    expect(parsedBin.payloadHex).toBeNull();
  });
});
