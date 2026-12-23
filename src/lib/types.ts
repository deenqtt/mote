// Exact camelCase TypeScript interfaces matching crates/mote-core/src/types.rs

export type ProtocolScheme = 'mqtt' | 'mqtts' | 'ws' | 'wss';

export type MqttVersion = '3.1.1' | '5.0';

export type BrokerEnvironment = 'dev' | 'staging' | 'prod';

export type PayloadEncoding = 'utf8' | 'json' | 'binary';

export type ConnectionStatus =
  | 'disconnected'
  | 'connecting'
  | 'connected'
  | 'reconnecting'
  | 'error';

export interface SubscriptionSpec {
  id: string;
  topic: string;
  qos: number;
  noLocal: boolean;
  retainAsPublished: boolean;
  retainHandling: number;
  enabled: boolean;
}

export interface LastWillConfig {
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
}

export interface BrokerConfig {
  id: string;
  name: string;
  scheme: ProtocolScheme;
  host: string;
  port: number;
  wsPath?: string | null;
  clientId: string;
  username?: string | null;
  /** Keyring reference ID — never store raw secrets in JSON config */
  secretRef?: string | null;
  mqttVersion: MqttVersion;
  keepAliveSecs: number;
  cleanSession: boolean;
  env: BrokerEnvironment;
  readOnly: boolean;
  allowInsecureTls: boolean;
  caCertPath?: string | null;
  clientCertPath?: string | null;
  clientKeyPath?: string | null;
  pinnedCertSha256?: string | null;
  persistHistory: boolean;
  will?: LastWillConfig | null;
  subscriptions: SubscriptionSpec[];
}

export interface PublishPreset {
  id: string;
  brokerId: string;
  name: string;
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
  hexMode: boolean;
}

export interface PublishRequest {
  brokerId: string;
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
  hexMode: boolean;
  expandMacros: boolean;
  /** Must be explicitly true when publishing to a PROD broker or clearing retained */
  confirmProd: boolean;
}

export interface MqttV5Meta {
  contentType?: string | null;
  responseTopic?: string | null;
  messageExpiryInterval?: number | null;
  correlationDataHex?: string | null;
  userProperties: [string, string][];
}

export interface MessageRecord {
  id: number;
  brokerId: string;
  topic: string;
  tsMs: number;
  qos: number;
  retain: boolean;
  outgoing: boolean;
  sizeBytes: number;
  encoding: PayloadEncoding;
  /** UTF-8 string (for json/utf8) or base64 (for binary) */
  payloadText: string;
  /** Optional hex dump preview for binary payloads */
  payloadHex?: string | null;
  v5?: MqttV5Meta | null;
}

export interface TopicNodeSnapshot {
  segment: string;
  fullTopic: string;
  messageCount: number;
  msgPerSec: number;
  lastTsMs: number;
  retain: boolean;
  qos: number;
  encoding: PayloadEncoding;
  preview: string;
  isOverflow: boolean;
  children: TopicNodeSnapshot[];
}

export type DiffKind = 'added' | 'removed' | 'changed' | 'unchanged';

export interface DiffEntry {
  path: string;
  kind: DiffKind | string;
  prevVal?: string | null;
  nextVal?: string | null;
  numericDelta?: number | null;
}

export interface SparklineSeries {
  field: string;
  points: number[];
  min: number;
  max: number;
  avg: number;
  latest: number;
}

export interface TopicInspectorData {
  topic: string;
  latest?: MessageRecord | null;
  previous?: MessageRecord | null;
  diff: DiffEntry[];
  sparklines: SparklineSeries[];
  historyCount: number;
}

export interface BrokerStats {
  brokerId: string;
  status: ConnectionStatus;
  statusDetail?: string | null;
  topicCount: number;
  totalMessages: number;
  msgPerSec: number;
  paused: boolean;
  bufferedWhilePaused: number;
  treeCapped: boolean;
  ringBytes: number;
  /** FIFO-evicted from the bounded in-memory ring (NOT MQTT transport loss) */
  evictedCount?: number;
  /** Inbound messages dropped because the ingest channel was saturated */
  droppedInbound?: number;
  /** Messages dropped from the opt-in SQLite writer queue */
  historyDropped?: number;
  /** Last SQLite history writer error, if any */
  historyError?: string | null;
  /** True when the OS keyring is unavailable and secrets are session-only */
  keyringEphemeral?: boolean;
}

export interface HistoryQuery {
  brokerId: string;
  topicContains?: string | null;
  payloadContains?: string | null;
  qos?: number | null;
  fromTsMs?: number | null;
  toTsMs?: number | null;
  limit?: number;
  offset?: number;
}

export interface HistoryPage {
  rows: MessageRecord[];
  totalMatched: number;
  hasMore: boolean;
}

export interface UiFrame {
  brokerId: string;
  stats: BrokerStats;
  tree: TopicNodeSnapshot[];
  streamTail: MessageRecord[];
  inspector?: TopicInspectorData | null;
}

export interface AppSettings {
  theme: 'dark' | 'light' | string;
  privacyMode: boolean;
  activeBrokerId?: string | null;
  ringMaxMessages: number;
  ringMaxBytes: number;
  extra: Record<string, string>;
}
