import { Channel, invoke } from '@tauri-apps/api/core';
import type {
  AppSettings,
  BrokerConfig,
  ConnectionStatus,
  HistoryPage,
  HistoryQuery,
  MessageRecord,
  PayloadEncoding,
  PublishPreset,
  PublishRequest,
  SparklineSeries,
  SubscriptionSpec,
  TopicInspectorData,
  TopicNodeSnapshot,
  UiFrame
} from './types';
import {
  byteLength,
  bytesToBase64,
  bytesToHex,
  computeJsonDiff,
  matchesFilter,
  mqttWildcardMatch,
  buildHistoryJsonl,
  parseHexString,
  previewMacros,
  tryParseJson,
  validateFilterQuery
} from './format';

export function isTauriRuntime(): boolean {
  return (
    typeof window !== 'undefined' &&
    '__TAURI_INTERNALS__' in window &&
    Boolean((window as unknown as Record<string, unknown>).__TAURI_INTERNALS__)
  );
}

/* ============================================================
   DEMO FALLBACK ENGINE (Active ONLY outside Tauri runtime)
   ============================================================ */

interface DemoTopicEntry {
  topic: string;
  history: MessageRecord[];
  liveTimestamps: number[];
  retain: boolean;
  lastTsMs: number;
  qos: number;
  encoding: PayloadEncoding;
}

interface DemoBrokerState {
  config: BrokerConfig;
  status: ConnectionStatus;
  statusDetail: string | null;
  paused: boolean;
  bufferedWhilePaused: number;
  buffered: MessageRecord[];
  selectedTopic: string | null;
  topics: Map<string, DemoTopicEntry>;
  stream: MessageRecord[];
  totalMessages: number;
  ringBytes: number;
  filterQuery: string;
}

class DemoEngine {
  private brokers = new Map<string, DemoBrokerState>();
  private presets: PublishPreset[] = [];
  private settings: AppSettings = {
    theme: 'dark',
    privacyMode: false,
    activeBrokerId: 'smartrack',
    ringMaxMessages: 2000,
    ringMaxBytes: 32 * 1024 * 1024,
    extra: {}
  };
  private listeners = new Map<string, Set<(frame: UiFrame) => void>>();
  private timer: ReturnType<typeof setInterval> | null = null;
  private msgId = 1000;
  private pubSeq = 1;
  private simTick = 0;

  private sim = {
    rack1Temp: 26.8,
    rack1Power: 1842.5,
    rack2Temp: 24.4,
    spindleRpm: 11850,
    spindleTemp: 48.2,
    humidity: 54.4,
    pressure: 6.41,
    espTemp: 31.2
  };

  constructor() {
    this.seed();
  }

  private drift(val: number, lo: number, hi: number, step: number): number {
    return Number(Math.max(lo, Math.min(hi, val + (Math.random() - 0.48) * step)).toFixed(2));
  }

  private seed() {
    const initialBrokers: BrokerConfig[] = [
      {
        id: 'smartrack',
        name: 'SmartRack Prod',
        scheme: 'mqtts',
        host: '10.8.1.84',
        port: 8883,
        wsPath: null,
        clientId: 'mote-smartrack-01',
        username: 'deden-iot',
        secretRef: 'mote/smartrack',
        mqttVersion: '5.0',
        keepAliveSecs: 60,
        cleanSession: true,
        env: 'prod',
        readOnly: false,
        allowInsecureTls: false,
        persistHistory: false,
        subscriptions: [
          {
            id: 'sub-sr-1',
            topic: 'smartrack/#',
            qos: 1,
            noLocal: false,
            retainAsPublished: false,
            retainHandling: 0,
            enabled: true
          }
        ]
      },
      {
        id: 'tekno',
        name: 'Tekno CNC',
        scheme: 'mqtt',
        host: '10.8.1.28',
        port: 1883,
        wsPath: null,
        clientId: 'mote-tekno-01',
        username: 'cnc-bridge',
        secretRef: 'mote/tekno',
        mqttVersion: '3.1.1',
        keepAliveSecs: 60,
        cleanSession: true,
        env: 'staging',
        readOnly: false,
        allowInsecureTls: false,
        persistHistory: false,
        subscriptions: [
          {
            id: 'sub-tk-1',
            topic: 'cnc/#',
            qos: 0,
            noLocal: false,
            retainAsPublished: false,
            retainHandling: 0,
            enabled: true
          },
          {
            id: 'sub-tk-2',
            topic: 'factory/#',
            qos: 0,
            noLocal: false,
            retainAsPublished: false,
            retainHandling: 0,
            enabled: true
          }
        ]
      },
      {
        id: 'local',
        name: 'Local Mosquitto',
        scheme: 'mqtt',
        host: '127.0.0.1',
        port: 1883,
        wsPath: null,
        clientId: 'mote-local-dev',
        username: null,
        secretRef: null,
        mqttVersion: '5.0',
        keepAliveSecs: 60,
        cleanSession: true,
        env: 'dev',
        readOnly: false,
        allowInsecureTls: false,
        persistHistory: false,
        subscriptions: [
          {
            id: 'sub-lm-1',
            topic: 'dev/#',
            qos: 0,
            noLocal: false,
            retainAsPublished: false,
            retainHandling: 0,
            enabled: true
          }
        ]
      }
    ];

    for (const cfg of initialBrokers) {
      this.brokers.set(cfg.id, {
        config: cfg,
        status: cfg.id === 'local' ? 'reconnecting' : 'connected',
        statusDetail: cfg.id === 'local' ? 'Waiting for local broker' : null,
        paused: false,
        bufferedWhilePaused: 0,
        buffered: [],
        selectedTopic: cfg.id === 'smartrack' ? 'smartrack/rack-01/telemetry' : null,
        topics: new Map(),
        stream: [],
        totalMessages: 0,
        ringBytes: 0,
        filterQuery: ''
      });
    }

    this.presets = [
      {
        id: 'p-sensors',
        brokerId: 'smartrack',
        name: 'Rack-01 Read Sensors',
        topic: 'smartrack/rack-01/command',
        qos: 1,
        retain: false,
        hexMode: false,
        payload: JSON.stringify(
          {
            cmd: 'read_sensors',
            req_id: '{{uuid}}',
            sent_at: '{{iso_now}}',
            force_refresh: true
          },
          null,
          2
        )
      },
      {
        id: 'p-fan',
        brokerId: 'smartrack',
        name: 'Rack-01 Fan Duty (75%)',
        topic: 'smartrack/rack-01/command',
        qos: 1,
        retain: false,
        hexMode: false,
        payload: JSON.stringify(
          {
            cmd: 'set_fan_duty',
            duty_pct: 75,
            ts: '{{timestamp}}',
            req_id: '{{uuid}}'
          },
          null,
          2
        )
      },
      {
        id: 'p-cnc',
        brokerId: 'tekno',
        name: 'Tekno CNC — Feed Hold',
        topic: 'cnc/machine-02/command',
        qos: 2,
        retain: false,
        hexMode: false,
        payload: JSON.stringify(
          {
            action: 'feed_hold',
            operator: 'deden',
            issued_at: '{{iso_now}}',
            seq: '{{seq}}'
          },
          null,
          2
        )
      }
    ];

    const now = Date.now();
    for (let i = 20; i >= 1; i--) {
      const ts = now - i * 1400;
      this.ingest('smartrack', this.makeSimMsg('smartrack', 'telemetry', ts), true);
      this.ingest('smartrack', this.makeSimMsg('smartrack', 'power', ts + 250), true);
      if (i % 2 === 0) {
        this.ingest('smartrack', this.makeSimMsg('smartrack', 'r2_temp', ts + 500), true);
      }
      this.ingest('tekno', this.makeSimMsg('tekno', 'spindle', ts), true);
      this.ingest('tekno', this.makeSimMsg('tekno', 'humidity', ts + 400), true);
      if (i % 4 === 0) {
        this.ingest('local', this.makeSimMsg('local', 'esp', ts), true);
      }
    }

    this.ingest('smartrack', this.makeSimMsg('smartrack', 'door', now - 14_000), true, true);
    this.ingest('smartrack', this.makeSimMsg('smartrack', 'raw', now - 2500), true);
    this.ingest('tekno', this.makeSimMsg('tekno', 'state', now - 12_000), true, true);

    const tk = this.brokers.get('tekno');
    if (tk) tk.selectedTopic = 'cnc/machine-02/spindle';
    const lm = this.brokers.get('local');
    if (lm) lm.selectedTopic = 'dev/esp32-01/telemetry';
  }

  private makeSimMsg(brokerId: string, kind: string, tsMs = Date.now()): MessageRecord {
    const id = ++this.msgId;
    if (brokerId === 'smartrack') {
      if (kind === 'telemetry') {
        this.sim.rack1Temp = this.drift(this.sim.rack1Temp, 23.5, 34.0, 0.7);
        this.sim.rack1Power = this.drift(this.sim.rack1Power, 1650, 2050, 48);
        const voltage = Number((229.4 + (Math.random() - 0.5) * 1.4).toFixed(1));
        const payload = JSON.stringify({
          device_id: 'sr-rack-01-main',
          ts: new Date(tsMs).toISOString(),
          temp_c: this.sim.rack1Temp,
          humidity_pct: Number((47.5 + Math.random() * 2.2).toFixed(1)),
          power_w: Number(this.sim.rack1Power.toFixed(1)),
          voltage_v: voltage,
          current_a: Number((this.sim.rack1Power / voltage).toFixed(2)),
          load_pct: Number(((this.sim.rack1Power / 2875) * 100).toFixed(1)),
          fan_rpm: Math.round(2380 + (this.sim.rack1Temp - 24) * 65),
          door_closed: true,
          alert: null
        });
        return {
          id,
          brokerId,
          topic: 'smartrack/rack-01/telemetry',
          tsMs,
          qos: 1,
          retain: true,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: {
            contentType: 'application/json',
            responseTopic: null,
            messageExpiryInterval: 300,
            correlationDataHex: null,
            userProperties: [['sensor', 'bme280-r1']]
          }
        };
      }
      if (kind === 'power') {
        this.sim.rack1Power = this.drift(this.sim.rack1Power, 1620, 2120, 62);
        const v = Number((229.6 + (Math.random() - 0.5) * 1.8).toFixed(1));
        const payload = JSON.stringify({
          power_w: Math.round(this.sim.rack1Power),
          voltage_v: v,
          current_a: Number((this.sim.rack1Power / v).toFixed(2)),
          pf: Number((0.94 + Math.random() * 0.04).toFixed(2))
        });
        return {
          id,
          brokerId,
          topic: 'smartrack/rack-01/power',
          tsMs,
          qos: 0,
          retain: false,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        };
      }
      if (kind === 'r2_temp') {
        this.sim.rack2Temp = this.drift(this.sim.rack2Temp, 21.5, 29.0, 0.5);
        const payload = JSON.stringify({
          temp_c: this.sim.rack2Temp,
          intake_c: 22.1,
          fan_rpm: Math.round(2050 + (this.sim.rack2Temp - 20) * 70),
          status: 'nominal'
        });
        return {
          id,
          brokerId,
          topic: 'smartrack/rack-02/thermal',
          tsMs,
          qos: 1,
          retain: true,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        };
      }
      if (kind === 'door') {
        const payload = JSON.stringify({
          locked: true,
          contact: 'closed',
          last_badge: 'GSPE-0419',
          updated_at: new Date(tsMs).toISOString()
        });
        return {
          id,
          brokerId,
          topic: 'smartrack/rack-01/door-lock',
          tsMs,
          qos: 1,
          retain: true,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        };
      }
      const rawBytes = new Uint8Array([
        0xaa,
        0x55,
        0x01,
        0x10,
        (id >> 8) & 0xff,
        id & 0xff,
        0x00,
        0x2a,
        0x07,
        0x38,
        0xff,
        0x1b,
        0x42,
        0xc4,
        0x0d,
        0x0a
      ]);
      return {
        id,
        brokerId,
        topic: 'smartrack/rack-01/raw-frame',
        tsMs,
        qos: 0,
        retain: false,
        outgoing: false,
        sizeBytes: rawBytes.length,
        encoding: 'binary',
        payloadText: bytesToBase64(rawBytes),
        payloadHex: bytesToHex(rawBytes),
        v5: null
      };
    }

    if (brokerId === 'tekno') {
      if (kind === 'spindle') {
        this.sim.spindleRpm = this.drift(this.sim.spindleRpm, 9600, 14000, 380);
        this.sim.spindleTemp = this.drift(this.sim.spindleTemp, 44.0, 57.5, 1.0);
        const payload = JSON.stringify({
          rpm: Math.round(this.sim.spindleRpm),
          load_pct: Number((34 + (this.sim.spindleRpm - 9500) / 140).toFixed(1)),
          temp_c: this.sim.spindleTemp,
          vibration_mm_s: Number((0.44 + Math.random() * 0.3).toFixed(2)),
          tool_id: 'T04-CARBIDE'
        });
        return {
          id,
          brokerId,
          topic: 'cnc/machine-02/spindle',
          tsMs,
          qos: 0,
          retain: false,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        };
      }
      if (kind === 'state') {
        const payload = JSON.stringify({
          program: 'O4021_BRACKET_REV3.NC',
          mode: 'AUTO_RUN',
          operator: 'deden',
          part_count: 142
        });
        return {
          id,
          brokerId,
          topic: 'cnc/machine-02/status',
          tsMs,
          qos: 1,
          retain: true,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        };
      }
      this.sim.humidity = this.drift(this.sim.humidity, 46.5, 63.5, 1.1);
      const payload = JSON.stringify({
        humidity_pct: this.sim.humidity,
        temp_c: Number((25.7 + (Math.random() - 0.5) * 0.7).toFixed(2)),
        dew_point_c: Number((15.3 + (this.sim.humidity - 54) * 0.24).toFixed(2))
      });
      return {
        id,
        brokerId,
        topic: 'factory/env/humidity',
        tsMs,
        qos: 0,
        retain: false,
        outgoing: false,
        sizeBytes: byteLength(payload),
        encoding: 'json',
        payloadText: payload,
        payloadHex: null,
        v5: null
      };
    }

    this.sim.espTemp = this.drift(this.sim.espTemp, 28.5, 35.0, 0.5);
    const payload = JSON.stringify({
      temp_c: this.sim.espTemp,
      vbat_v: Number((3.91 - Math.random() * 0.03).toFixed(3)),
      heap_free: Math.round(182400 - Math.random() * 2000)
    });
    return {
      id,
      brokerId,
      topic: 'dev/esp32-01/telemetry',
      tsMs,
      qos: 0,
      retain: false,
      outgoing: false,
      sizeBytes: byteLength(payload),
      encoding: 'json',
      payloadText: payload,
      payloadHex: null,
      v5: null
    };
  }

  private matchesSubs(state: DemoBrokerState, topic: string): boolean {
    const active = state.config.subscriptions.filter((s) => s.enabled);
    if (active.length === 0) return false;
    return active.some((s) => mqttWildcardMatch(topic, s.topic));
  }

  private ingest(
    brokerId: string,
    msg: MessageRecord,
    bypassPause = false,
    isInitialRetained = false
  ) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    if (!msg.outgoing && !bypassPause && !this.matchesSubs(st, msg.topic)) {
      return;
    }

    if (st.paused && !bypassPause) {
      st.buffered.push(msg);
      st.bufferedWhilePaused = st.buffered.length;
      return;
    }

    let entry = st.topics.get(msg.topic);
    if (!entry) {
      entry = {
        topic: msg.topic,
        history: [],
        liveTimestamps: [],
        retain: false,
        lastTsMs: msg.tsMs,
        qos: msg.qos,
        encoding: msg.encoding
      };
      st.topics.set(msg.topic, entry);
    }

    if (msg.retain && msg.sizeBytes === 0) {
      entry.retain = false;
    } else if (msg.retain) {
      entry.retain = true;
    }

    entry.history.push(msg);
    if (entry.history.length > 60) entry.history.shift();
    entry.lastTsMs = msg.tsMs;
    entry.qos = msg.qos;
    entry.encoding = msg.encoding;

    st.totalMessages += 1;
    st.ringBytes += msg.sizeBytes;

    if (!isInitialRetained) {
      entry.liveTimestamps.push(msg.tsMs);
      if (entry.liveTimestamps.length > 30) entry.liveTimestamps.shift();
      st.stream.unshift(msg);
      if (st.stream.length > 250) st.stream.pop();
    }
  }

  private buildTree(st: DemoBrokerState): TopicNodeSnapshot[] {
    interface MutableNode {
      segment: string;
      fullTopic: string;
      entry: DemoTopicEntry | null;
      children: Map<string, MutableNode>;
    }

    const root: MutableNode = { segment: '', fullTopic: '', entry: null, children: new Map() };
    const now = Date.now();
    const activeFilter = st.filterQuery;

    for (const entry of st.topics.values()) {
      const latest = entry.history[entry.history.length - 1];
      if (activeFilter && latest && !matchesFilter(entry.topic, latest.payloadText, activeFilter)) {
        continue;
      }
      const segs = entry.topic.split('/');
      let node = root;
      let acc = '';
      for (let i = 0; i < segs.length; i++) {
        const seg = segs[i];
        acc = acc ? `${acc}/${seg}` : seg;
        let child = node.children.get(seg);
        if (!child) {
          child = { segment: seg, fullTopic: acc, entry: null, children: new Map() };
          node.children.set(seg, child);
        }
        node = child;
        if (i === segs.length - 1) {
          node.entry = entry;
        }
      }
    }

    const toSnapshot = (m: MutableNode): TopicNodeSnapshot => {
      const kids = Array.from(m.children.values())
        .sort((a, b) => {
          const af = a.children.size > 0 && !a.entry;
          const bf = b.children.size > 0 && !b.entry;
          if (af !== bf) return af ? -1 : 1;
          return a.segment.localeCompare(b.segment);
        })
        .map(toSnapshot);

      const e = m.entry;
      const latest = e ? e.history[e.history.length - 1] : null;
      let rate = 0;
      if (e) {
        let count = 0;
        for (let i = e.liveTimestamps.length - 1; i >= 0; i--) {
          if (now - e.liveTimestamps[i] <= 6000) count++;
          else break;
        }
        rate = Number((count / 6).toFixed(2));
      }

      return {
        segment: m.segment,
        fullTopic: m.fullTopic,
        messageCount: e ? e.history.length : 0,
        msgPerSec: rate,
        lastTsMs: e ? e.lastTsMs : 0,
        retain: e ? e.retain : false,
        qos: e ? e.qos : 0,
        encoding: e ? e.encoding : 'utf8',
        preview: latest
          ? latest.encoding === 'binary'
            ? latest.payloadHex?.slice(0, 60) ?? 'binary'
            : latest.payloadText.slice(0, 120)
          : '',
        isOverflow: false,
        children: kids
      };
    };

    return Array.from(root.children.values())
      .sort((a, b) => a.segment.localeCompare(b.segment))
      .map(toSnapshot);
  }

  private buildInspector(st: DemoBrokerState): TopicInspectorData | null {
    const topic = st.selectedTopic ?? st.topics.keys().next().value ?? null;
    if (!topic) return null;
    const entry = st.topics.get(topic);
    if (!entry || entry.history.length === 0) return null;

    const latest = entry.history[entry.history.length - 1];
    const previous = entry.history.length >= 2 ? entry.history[entry.history.length - 2] : null;
    const diff = previous ? computeJsonDiff(previous.payloadText, latest.payloadText, false) : [];

    // Build sparkline series for numeric JSON fields
    const sparklines: SparklineSeries[] = [];
    const parsedLatest = tryParseJson(latest.payloadText);
    if (parsedLatest.ok && !Array.isArray(parsedLatest.value) && parsedLatest.value !== null) {
      const obj = parsedLatest.value as Record<string, unknown>;
      for (const key of Object.keys(obj)) {
        if (typeof obj[key] === 'number') {
          const pts: number[] = [];
          for (const rec of entry.history) {
            const p = tryParseJson(rec.payloadText);
            if (p.ok && !Array.isArray(p.value) && p.value !== null) {
              const v = (p.value as Record<string, unknown>)[key];
              if (typeof v === 'number') pts.push(v);
            }
          }
          if (pts.length > 0) {
            const min = Math.min(...pts);
            const max = Math.max(...pts);
            const avg = Number((pts.reduce((s, x) => s + x, 0) / pts.length).toFixed(2));
            sparklines.push({
              field: key,
              points: pts,
              min,
              max,
              avg,
              latest: pts[pts.length - 1]
            });
          }
        }
      }
    }

    return {
      topic,
      latest,
      previous,
      diff,
      sparklines,
      historyCount: entry.history.length
    };
  }

  private buildFrame(brokerId: string): UiFrame | null {
    const st = this.brokers.get(brokerId);
    if (!st) return null;
    const now = Date.now();
    let totalRecent = 0;
    for (const entry of st.topics.values()) {
      for (let i = entry.liveTimestamps.length - 1; i >= 0; i--) {
        if (now - entry.liveTimestamps[i] <= 6000) totalRecent++;
        else break;
      }
    }
    return {
      brokerId,
      stats: {
        brokerId,
        status: st.status,
        statusDetail: st.statusDetail,
        topicCount: st.topics.size,
        totalMessages: st.totalMessages,
        msgPerSec: Number((totalRecent / 6).toFixed(1)),
        paused: st.paused,
        bufferedWhilePaused: st.bufferedWhilePaused,
        treeCapped: false,
        ringBytes: st.ringBytes,
        evictedCount: 0,
        droppedInbound: 0,
        historyDropped: 0,
        historyError: null,
        keyringEphemeral: false
      },
      tree: this.buildTree(st),
      streamTail: (st.filterQuery
        ? st.stream.filter((m) => matchesFilter(m.topic, m.payloadText, st.filterQuery))
        : st.stream
      ).slice(0, 120),
      inspector: this.buildInspector(st)
    };
  }

  private emit(brokerId: string) {
    const set = this.listeners.get(brokerId);
    if (!set || set.size === 0) return;
    const frame = this.buildFrame(brokerId);
    if (!frame) return;
    for (const cb of set) cb(frame);
  }

  private ensureTicker() {
    if (this.timer) return;
    this.timer = setInterval(() => {
      this.simTick += 1;
      const sr = this.brokers.get('smartrack');
      if (sr && sr.status === 'connected') {
        const r = Math.random();
        if (r < 0.45) this.ingest('smartrack', this.makeSimMsg('smartrack', 'telemetry'));
        else if (r < 0.8) this.ingest('smartrack', this.makeSimMsg('smartrack', 'power'));
        else if (r < 0.94) this.ingest('smartrack', this.makeSimMsg('smartrack', 'r2_temp'));
        else this.ingest('smartrack', this.makeSimMsg('smartrack', 'raw'));
        this.emit('smartrack');
      }
      const tk = this.brokers.get('tekno');
      if (tk && tk.status === 'connected' && this.simTick % 2 === 0) {
        const r = Math.random();
        if (r < 0.6) this.ingest('tekno', this.makeSimMsg('tekno', 'spindle'));
        else this.ingest('tekno', this.makeSimMsg('tekno', 'humidity'));
        this.emit('tekno');
      }
      const lm = this.brokers.get('local');
      if (lm && lm.status === 'connected' && this.simTick % 4 === 0) {
        this.ingest('local', this.makeSimMsg('local', 'esp'));
        this.emit('local');
      }
    }, 550);
  }

  listBrokers(): BrokerConfig[] {
    return Array.from(this.brokers.values()).map((b) => ({ ...b.config }));
  }

  saveBroker(config: BrokerConfig): BrokerConfig {
    const existing = this.brokers.get(config.id);
    if (existing) {
      existing.config = { ...config };
      this.emit(config.id);
    } else {
      const id = config.id || `b-${Date.now()}`;
      const saved: BrokerConfig = { ...config, id };
      this.brokers.set(id, {
        config: saved,
        status: 'disconnected',
        statusDetail: null,
        paused: false,
        bufferedWhilePaused: 0,
        buffered: [],
        selectedTopic: null,
        topics: new Map(),
        stream: [],
        totalMessages: 0,
        ringBytes: 0,
        filterQuery: ''
      });
      return saved;
    }
    return config;
  }

  deleteBroker(brokerId: string) {
    this.brokers.delete(brokerId);
    this.listeners.delete(brokerId);
  }

  connectBroker(brokerId: string) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.status = 'connected';
    st.statusDetail = null;
    if (st.topics.size === 0) {
      const payload = JSON.stringify({
        broker: st.config.name,
        mqtt: st.config.mqttVersion,
        connected: true
      });
      this.ingest(
        brokerId,
        {
          id: ++this.msgId,
          brokerId,
          topic: '$SYS/broker/connected',
          tsMs: Date.now(),
          qos: 0,
          retain: true,
          outgoing: false,
          sizeBytes: byteLength(payload),
          encoding: 'json',
          payloadText: payload,
          payloadHex: null,
          v5: null
        },
        true,
        true
      );
      st.selectedTopic = '$SYS/broker/connected';
    }
    this.emit(brokerId);
  }

  disconnectBroker(brokerId: string) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.status = 'disconnected';
    st.statusDetail = 'Disconnected';
    this.emit(brokerId);
  }

  subscribeTopic(brokerId: string, spec: SubscriptionSpec) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.config.subscriptions = [
      ...st.config.subscriptions.filter((s) => s.topic !== spec.topic),
      spec
    ];
    this.emit(brokerId);
  }

  unsubscribeTopic(brokerId: string, topic: string) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.config.subscriptions = st.config.subscriptions.filter((s) => s.topic !== topic);
    this.emit(brokerId);
  }

  publishMessage(request: PublishRequest) {
    const st = this.brokers.get(request.brokerId);
    if (!st) throw new Error('Broker not found');
    if (st.config.readOnly) throw new Error('Broker is configured as read-only');
    if (st.config.env === 'prod' && !request.confirmProd) {
      throw new Error('Explicit PROD confirmation is required');
    }

    let encoding: PayloadEncoding = 'utf8';
    let payloadText = request.payload;
    let payloadHex: string | null = null;
    let sizeBytes = 0;

    if (request.hexMode) {
      const parsed = request.payload.trim() ? parseHexString(request.payload) : new Uint8Array(0);
      if (parsed === null) throw new Error('Invalid hex payload');
      encoding = 'binary';
      payloadText = bytesToBase64(parsed);
      payloadHex = bytesToHex(parsed);
      sizeBytes = parsed.length;
    } else {
      if (request.expandMacros) {
        const res = previewMacros(request.payload, this.pubSeq);
        payloadText = res.text;
        this.pubSeq = res.nextSeq;
      }
      encoding = tryParseJson(payloadText).ok ? 'json' : 'utf8';
      sizeBytes = byteLength(payloadText);
    }

    const rec: MessageRecord = {
      id: ++this.msgId,
      brokerId: request.brokerId,
      topic: request.topic,
      tsMs: Date.now(),
      qos: request.qos,
      retain: request.retain,
      outgoing: true,
      sizeBytes,
      encoding,
      payloadText,
      payloadHex,
      v5: {
        contentType: encoding === 'json' ? 'application/json' : null,
        responseTopic: null,
        messageExpiryInterval: null,
        correlationDataHex: null,
        userProperties: [['origin', 'mote']]
      }
    };

    if (st.status !== 'connected') st.status = 'connected';
    this.ingest(request.brokerId, rec, true);
    st.selectedTopic = request.topic;
    this.emit(request.brokerId);
  }

  clearRetained(brokerId: string, topic: string, confirmProd: boolean) {
    if (!confirmProd) {
      throw new Error('Explicit confirmation is required to clear a retained message');
    }
    this.publishMessage({
      brokerId,
      topic,
      payload: '',
      qos: 1,
      retain: true,
      hexMode: false,
      expandMacros: false,
      confirmProd
    });
  }

  setPaused(brokerId: string, paused: boolean) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.paused = paused;
    if (!paused && st.buffered.length > 0) {
      const items = st.buffered.splice(0, st.buffered.length);
      st.bufferedWhilePaused = 0;
      for (const m of items) this.ingest(brokerId, m, true);
    }
    this.emit(brokerId);
  }

  selectTopic(brokerId: string, topic: string | null) {
    const st = this.brokers.get(brokerId);
    if (!st) return;
    st.selectedTopic = topic;
    this.emit(brokerId);
  }

  listPresets(brokerId?: string | null): PublishPreset[] {
    if (!brokerId) return [...this.presets];
    return this.presets.filter((p) => !p.brokerId || p.brokerId === brokerId);
  }

  savePreset(preset: PublishPreset): PublishPreset {
    const saved = { ...preset, id: preset.id || `p-${Date.now()}` };
    const idx = this.presets.findIndex((p) => p.id === saved.id);
    if (idx >= 0) this.presets[idx] = saved;
    else this.presets.push(saved);
    return saved;
  }

  deletePreset(presetId: string) {
    this.presets = this.presets.filter((p) => p.id !== presetId);
  }

  importMqttxJson(jsonContent: string): BrokerConfig[] {
    const parsed = JSON.parse(jsonContent) as {
      connections?: Array<Record<string, unknown>>;
      subscriptions?: Array<Record<string, unknown>>;
    };
    const conns = Array.isArray(parsed.connections)
      ? parsed.connections
      : Array.isArray(parsed)
        ? (parsed as unknown as Array<Record<string, unknown>>)
        : [];
    const subs = Array.isArray(parsed.subscriptions) ? parsed.subscriptions : [];
    const imported: BrokerConfig[] = [];

    for (const c of conns) {
      const id = String(c.id || `imp-${Date.now()}-${Math.floor(Math.random() * 999)}`);
      const protoRaw = String(c.protocol || (c.ssl ? 'mqtts' : 'mqtt')).toLowerCase();
      const scheme: BrokerConfig['scheme'] =
        protoRaw === 'mqtts' || protoRaw === 'ws' || protoRaw === 'wss' ? protoRaw : 'mqtt';
      const connSubs: SubscriptionSpec[] = subs
        .filter((s) => String(s.connection_id || s.connectionId) === id)
        .map((s, idx) => ({
          id: String(s.id || `sub-${id}-${idx}`),
          topic: String(s.topic || '#'),
          qos: Number(s.qos ?? 0),
          noLocal: Boolean(s.nl ?? s.noLocal ?? false),
          retainAsPublished: Boolean(s.rap ?? s.retainAsPublished ?? false),
          retainHandling: Number(s.rh ?? s.retainHandling ?? 0),
          enabled: true
        }));

      const cfg: BrokerConfig = {
        id,
        name: String(c.name || c.host || 'Imported Broker'),
        scheme,
        host: String(c.host || '127.0.0.1'),
        port: Number(c.port || (scheme === 'mqtts' ? 8883 : 1883)),
        wsPath: c.path ? String(c.path) : null,
        clientId: String(c.clientId || c.client_id || `mote-${id.slice(0, 6)}`),
        username: c.username ? String(c.username) : null,
        secretRef: c.password ? `mote/${id}` : null,
        mqttVersion: String(c.mqttVersion || c.mqtt_version) === '3.1.1' ? '3.1.1' : '5.0',
        keepAliveSecs: Number(c.keepalive ?? 60),
        cleanSession: c.clean !== false,
        env: /prod/i.test(String(c.name || '')) ? 'prod' : 'dev',
        readOnly: false,
        allowInsecureTls: Boolean(c.rejectUnauthorized === false),
        persistHistory: false,
        subscriptions:
          connSubs.length > 0
            ? connSubs
            : [
                {
                  id: `sub-${id}-0`,
                  topic: '#',
                  qos: 0,
                  noLocal: false,
                  retainAsPublished: false,
                  retainHandling: 0,
                  enabled: true
                }
              ]
      };
      this.saveBroker(cfg);
      imported.push(cfg);
    }
    return imported;
  }

  setFilter(brokerId: string, query: string) {
    const st = this.brokers.get(brokerId);
    if (!st) throw new Error('Broker not found');
    const err = validateFilterQuery(query);
    if (err) throw new Error(err);
    st.filterQuery = query.trim();
    this.emit(brokerId);
  }

  private historyRows(q: HistoryQuery): MessageRecord[] {
    const st = this.brokers.get(q.brokerId);
    if (!st || !st.config.persistHistory) return [];
    const needleTopic = (q.topicContains ?? '').trim().toLowerCase();
    const needlePayload = (q.payloadContains ?? '').trim().toLowerCase();
    const rows: MessageRecord[] = [];
    for (const entry of st.topics.values()) {
      for (const m of entry.history) {
        if (needleTopic && !m.topic.toLowerCase().includes(needleTopic)) continue;
        if (needlePayload && !m.payloadText.toLowerCase().includes(needlePayload)) continue;
        if (q.qos != null && m.qos !== q.qos) continue;
        if (q.fromTsMs != null && m.tsMs < q.fromTsMs) continue;
        if (q.toTsMs != null && m.tsMs > q.toTsMs) continue;
        rows.push(m);
      }
    }
    return rows.sort((a, b) => b.tsMs - a.tsMs || b.id - a.id);
  }

  queryHistory(q: HistoryQuery): HistoryPage {
    const all = this.historyRows(q);
    const offset = Math.max(0, q.offset ?? 0);
    const limit = Math.max(1, Math.min(500, q.limit ?? 50));
    const rows = all.slice(offset, offset + limit).map((m) => ({ ...m }));
    return { rows, totalMatched: all.length, hasMore: offset + rows.length < all.length };
  }

  exportHistoryJsonl(q: HistoryQuery, maskSensitive: boolean): string {
    return buildHistoryJsonl(this.historyRows(q), maskSensitive);
  }

  getSettings(): AppSettings {
    return { ...this.settings };
  }

  saveSettings(settings: AppSettings) {
    this.settings = { ...settings };
  }

  subscribeFrames(brokerId: string, onFrame: (frame: UiFrame) => void): () => void {
    this.ensureTicker();
    let set = this.listeners.get(brokerId);
    if (!set) {
      set = new Set();
      this.listeners.set(brokerId, set);
    }
    set.add(onFrame);
    const immediate = this.buildFrame(brokerId);
    if (immediate) onFrame(immediate);

    return () => {
      set?.delete(onFrame);
    };
  }
}

let demoInstance: DemoEngine | null = null;
function getDemo(): DemoEngine {
  if (!demoInstance) demoInstance = new DemoEngine();
  return demoInstance;
}

/* ============================================================
   PUBLIC TAURI v2 IPC BRIDGE
   ============================================================ */

export async function listBrokers(): Promise<BrokerConfig[]> {
  if (!isTauriRuntime()) return getDemo().listBrokers();
  return invoke<BrokerConfig[]>('list_brokers');
}

export async function saveBroker(
  config: BrokerConfig,
  password?: string | null
): Promise<BrokerConfig> {
  if (!isTauriRuntime()) return getDemo().saveBroker(config);
  return invoke<BrokerConfig>('save_broker', { config, password: password ?? null });
}

export async function deleteBroker(brokerId: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().deleteBroker(brokerId);
    return;
  }
  return invoke<void>('delete_broker', { brokerId });
}

export async function connectBroker(brokerId: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().connectBroker(brokerId);
    return;
  }
  return invoke<void>('connect_broker', { brokerId });
}

export async function disconnectBroker(brokerId: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().disconnectBroker(brokerId);
    return;
  }
  return invoke<void>('disconnect_broker', { brokerId });
}

export async function subscribeTopic(brokerId: string, spec: SubscriptionSpec): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().subscribeTopic(brokerId, spec);
    return;
  }
  return invoke<void>('subscribe_topic', { brokerId, spec });
}

export async function unsubscribeTopic(brokerId: string, topic: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().unsubscribeTopic(brokerId, topic);
    return;
  }
  return invoke<void>('unsubscribe_topic', { brokerId, topic });
}

export async function publishMessage(request: PublishRequest): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().publishMessage(request);
    return;
  }
  return invoke<void>('publish_message', { request });
}

export async function clearRetained(
  brokerId: string,
  topic: string,
  confirmProd: boolean
): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().clearRetained(brokerId, topic, confirmProd);
    return;
  }
  return invoke<void>('clear_retained', { brokerId, topic, confirmProd });
}

export async function setPaused(brokerId: string, paused: boolean): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().setPaused(brokerId, paused);
    return;
  }
  return invoke<void>('set_paused', { brokerId, paused });
}

export async function selectTopic(brokerId: string, topic: string | null): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().selectTopic(brokerId, topic);
    return;
  }
  return invoke<void>('select_topic', { brokerId, topic });
}

export async function listPresets(brokerId?: string | null): Promise<PublishPreset[]> {
  if (!isTauriRuntime()) return getDemo().listPresets(brokerId);
  return invoke<PublishPreset[]>('list_presets', { brokerId: brokerId ?? null });
}

export async function savePreset(preset: PublishPreset): Promise<PublishPreset> {
  if (!isTauriRuntime()) return getDemo().savePreset(preset);
  return invoke<PublishPreset>('save_preset', { preset });
}

export async function deletePreset(presetId: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().deletePreset(presetId);
    return;
  }
  return invoke<void>('delete_preset', { presetId });
}

export async function importMqttxJson(jsonContent: string): Promise<BrokerConfig[]> {
  if (!isTauriRuntime()) return getDemo().importMqttxJson(jsonContent);
  return invoke<BrokerConfig[]>('import_mqttx_json', { jsonContent });
}

export async function getSettings(): Promise<AppSettings> {
  if (!isTauriRuntime()) return getDemo().getSettings();
  return invoke<AppSettings>('get_settings');
}

export async function saveSettings(settings: AppSettings): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().saveSettings(settings);
    return;
  }
  return invoke<void>('save_settings', { settings });
}

export async function subscribeFrames(
  brokerId: string,
  onFrame: (frame: UiFrame) => void
): Promise<() => void> {
  if (!isTauriRuntime()) {
    return getDemo().subscribeFrames(brokerId, onFrame);
  }
  let active = true;
  const channel = new Channel<UiFrame>();
  channel.onmessage = (frame) => {
    if (active) onFrame(frame);
  };
  await invoke<void>('subscribe_frames', { brokerId, onFrame: channel });
  return () => {
    active = false;
  };
}


/** Apply the instant filter to the backend frame builder. Rejects with a clean message when invalid. */
export async function setFilter(brokerId: string, query: string): Promise<void> {
  if (!isTauriRuntime()) {
    getDemo().setFilter(brokerId, query);
    return;
  }
  return invoke<void>('set_filter', { brokerId, query });
}

export async function queryHistory(query: HistoryQuery): Promise<HistoryPage> {
  if (!isTauriRuntime()) return getDemo().queryHistory(query);
  return invoke<HistoryPage>('query_history', { query });
}

export async function exportHistoryJsonl(
  query: HistoryQuery,
  maskSensitive: boolean
): Promise<string> {
  if (!isTauriRuntime()) return getDemo().exportHistoryJsonl(query, maskSensitive);
  return invoke<string>('export_history_jsonl', { query, maskSensitive });
}
