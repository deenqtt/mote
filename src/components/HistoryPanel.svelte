<script lang="ts">
  import { untrack } from 'svelte';
  import type { BrokerConfig, BrokerStats, HistoryPage, HistoryQuery, MessageRecord } from '../lib/types';
  import * as bridge from '../lib/bridge';
  import {
    formatBytes,
    formatDateTime,
    formatHexDump,
    formatHistoryWindow,
    highlightJsonLines,
    historyRangeFromTs,
    maskPayloadText,
    type HistoryRange
  } from '../lib/format';

  interface Props {
    activeBroker: BrokerConfig | null;
    stats?: BrokerStats | null;
    privacyMode: boolean;
    onEnableHistory: () => void | Promise<void>;
    onToast: (msg: string) => void;
  }

  let { activeBroker, stats = null, privacyMode, onEnableHistory, onToast }: Props = $props();

  const PAGE_SIZE = 50;
  const EXPORT_LIMIT = 100_000;
  const RANGES: Array<{ id: HistoryRange; label: string }> = [
    { id: '1h', label: '1h' },
    { id: '24h', label: '24h' },
    { id: '7d', label: '7d' },
    { id: 'all', label: 'All' }
  ];

  let topic = $state('');
  let payload = $state('');
  let qos = $state<'any' | '0' | '1' | '2'>('any');
  let range = $state<HistoryRange>('24h');
  let offset = $state(0);
  let page = $state<HistoryPage | null>(null);
  let loading = $state(false);
  let exporting = $state(false);
  let error = $state<string | null>(null);
  let openRowId = $state<number | null>(null);
  let seq = 0;

  const enabled = $derived(Boolean(activeBroker?.persistHistory));
  const brokerId = $derived(activeBroker?.id ?? null);

  function buildQuery(off: number, limit: number): HistoryQuery {
    return {
      brokerId: brokerId ?? '',
      topicContains: topic.trim() || null,
      payloadContains: payload.trim() || null,
      qos: qos === 'any' ? null : Number(qos),
      fromTsMs: historyRangeFromTs(range),
      toTsMs: null,
      limit,
      offset: off
    };
  }

  async function runSearch(off = 0) {
    if (!brokerId || !enabled) return;
    const mine = ++seq;
    loading = true;
    error = null;
    try {
      const res = await bridge.queryHistory(buildQuery(off, PAGE_SIZE));
      if (mine !== seq) return;
      page = res;
      offset = off;
      openRowId = null;
    } catch (err) {
      if (mine !== seq) return;
      error = String(err).replace(/^Error:\s*/, '');
      page = null;
    } finally {
      if (mine === seq) loading = false;
    }
  }

  // Reset + auto-load whenever the broker or its persistence flag changes.
  $effect(() => {
    const id = brokerId;
    const on = enabled;
    page = null;
    error = null;
    openRowId = null;
    offset = 0;
    if (id && on) untrack(() => void runSearch(0));
  });

  async function fetchExport(): Promise<{ text: string; rows: number } | null> {
    if (!brokerId) return null;
    exporting = true;
    try {
      const text = await bridge.exportHistoryJsonl(buildQuery(0, EXPORT_LIMIT), privacyMode);
      const rows = text ? text.split('\n').filter(Boolean).length : 0;
      return { text, rows };
    } catch (err) {
      onToast(`Export failed: ${String(err).replace(/^Error:\s*/, '')}`);
      return null;
    } finally {
      exporting = false;
    }
  }

  async function exportJsonl() {
    const res = await fetchExport();
    if (!res) return;
    if (res.rows === 0) {
      onToast('Nothing to export for this query');
      return;
    }
    const blob = new Blob([res.text.endsWith('\n') ? res.text : `${res.text}\n`], {
      type: 'application/x-ndjson'
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `mote-history-${(activeBroker?.name ?? 'broker').replace(/[^\w.-]+/g, '_')}-${Date.now()}.jsonl`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 4000);
    onToast(`Exported ${res.rows} message${res.rows === 1 ? '' : 's'}${privacyMode ? ' (sensitive values masked)' : ''}`);
  }

  async function copyJsonl() {
    const res = await fetchExport();
    if (!res) return;
    try {
      await navigator.clipboard.writeText(res.text);
      onToast(`Copied ${res.rows} JSONL line${res.rows === 1 ? '' : 's'}${privacyMode ? ' (masked)' : ''}`);
    } catch {
      onToast('Clipboard unavailable — use Export JSONL');
    }
  }

  function preview(m: MessageRecord): string {
    if (m.encoding === 'binary') return `hex: ${(m.payloadHex ?? '').slice(0, 64) || `${m.sizeBytes} B`}`;
    return maskPayloadText(m.payloadText || '<empty>', privacyMode).replace(/\s+/g, ' ');
  }

  function detailLines(m: MessageRecord) {
    return m.encoding === 'binary' ? null : highlightJsonLines(m.payloadText, privacyMode);
  }

  function metaLine(m: MessageRecord): string {
    const parts = [`QoS ${m.qos}`, m.retain ? 'Retained' : null, m.outgoing ? 'Published' : 'Received', formatBytes(m.sizeBytes), m.encoding.toUpperCase()];
    if (m.v5) {
      if (m.v5.contentType) parts.push(`type=${m.v5.contentType}`);
      if (m.v5.responseTopic) parts.push(`reply=${m.v5.responseTopic}`);
      if (m.v5.messageExpiryInterval != null) parts.push(`exp=${m.v5.messageExpiryInterval}s`);
      for (const [k, v] of m.v5.userProperties) parts.push(`${k}=${v}`);
    }
    return parts.filter(Boolean).join(' · ');
  }

  const windowLabel = $derived(
    page ? formatHistoryWindow(offset, page.rows.length, page.totalMatched) : ''
  );
</script>

{#if !activeBroker}
  <div class="empty-msg">Select a broker to browse its history.</div>
{:else if !enabled}
  <div class="history-empty">
    <div class="history-empty-title">History is off for {activeBroker.name}</div>
    <p>
      By default Mote keeps messages only in a bounded in-memory ring buffer and writes
      <span class="mono">0 B</span> to disk. Enable the opt-in SQLite store to search, page through and
      export past messages for this broker. Nothing is stored for other brokers.
    </p>
    <div class="history-empty-actions">
      <button type="button" class="btn-mono" onclick={() => onEnableHistory()}>
        Enable SQLite History for this Broker
      </button>
      <span class="history-hint">Applies from now on · stored locally · can be turned off in Edit Broker</span>
    </div>
  </div>
{:else}
  <form
    class="history-bar"
    onsubmit={(e) => {
      e.preventDefault();
      void runSearch(0);
    }}
  >
    <input
      type="text"
      class="history-input"
      placeholder="Topic contains"
      aria-label="Topic contains"
      bind:value={topic}
    />
    <input
      type="text"
      class="history-input"
      placeholder="Payload text"
      aria-label="Payload text contains"
      bind:value={payload}
    />
    <select class="compact-select" aria-label="QoS" bind:value={qos}>
      <option value="any">QoS any</option>
      <option value="0">QoS 0</option>
      <option value="1">QoS 1</option>
      <option value="2">QoS 2</option>
    </select>
    <div class="range-group" role="group" aria-label="Time range">
      {#each RANGES as r (r.id)}
        <button
          type="button"
          class={['field-tab', range === r.id && 'active']}
          aria-pressed={range === r.id}
          onclick={() => (range = r.id)}
        >
          {r.label}
        </button>
      {/each}
    </div>
    <button type="submit" class="btn-mono" disabled={loading}>{loading ? 'Searching…' : 'Search'}</button>
    <div class="history-bar-right">
      <button
        type="button"
        class="text-btn bordered"
        disabled={exporting || !page || page.totalMatched === 0}
        title={privacyMode
          ? 'Privacy Mode is on — sensitive values are masked in the export'
          : 'Export all matches as JSON Lines'}
        onclick={exportJsonl}
      >
        {exporting ? 'Exporting…' : 'Export JSONL'}{privacyMode ? ' (masked)' : ''}
      </button>
      <button
        type="button"
        class="quiet-link"
        disabled={exporting || !page || page.totalMatched === 0}
        onclick={copyJsonl}
      >
        Copy
      </button>
    </div>
  </form>

  {#if stats && (stats.historyError || (stats.historyDropped ?? 0) > 0)}
    <div class="history-error" role="alert">
      SQLite writer warning:
      {#if stats.historyError}{stats.historyError}{/if}
      {#if stats.historyError && (stats.historyDropped ?? 0) > 0} · {/if}
      {#if (stats.historyDropped ?? 0) > 0}{(stats.historyDropped ?? 0).toLocaleString('en-US')} messages dropped from disk queue{/if}
    </div>
  {/if}

  {#if error}
    <div class="history-error" role="alert">{error}</div>
  {/if}

  {#if page && page.rows.length === 0 && !error}
    <div class="empty-msg">No messages match this query yet.</div>
  {:else if page}
    <div class="history-list" role="list">
      {#each page.rows as m (m.id)}
        <div role="listitem">
          <button
            type="button"
            class={['history-row', openRowId === m.id && 'open']}
            aria-expanded={openRowId === m.id}
            onclick={() => (openRowId = openRowId === m.id ? null : m.id)}
          >
            <span class="history-ts">{formatDateTime(m.tsMs)}</span>
            <span class="history-topic">{m.topic}</span>
            <span class="history-q">Q{m.qos}{m.retain ? ' · R' : ''}{m.outgoing ? ' · ↑' : ''}</span>
            <span class="history-preview">{preview(m)}</span>
          </button>
          {#if openRowId === m.id}
            <div class="history-detail">
              <div class="history-detail-meta">{m.topic} · {formatDateTime(m.tsMs)} · {metaLine(m)}</div>
              {#if m.encoding === 'binary'}
                <div class="hex-dump">
                  {#each formatHexDump(m.payloadText, m.encoding) as row (row.offset)}
                    <div class="hex-row">
                      <span class="hex-off">{row.offset}</span>
                      <span class="hex-bytes">{row.hex}</span>
                      <span class="hex-ascii">{row.ascii}</span>
                    </div>
                  {/each}
                </div>
              {:else if detailLines(m)}
                <div class="code-view">
                  {#each detailLines(m) ?? [] as line (line.lineNo)}
                    <div class="code-line">
                      <span class="code-ln">{line.lineNo}</span>
                      <span>{@html line.html}</span>
                    </div>
                  {/each}
                </div>
              {:else}
                <div class="code-view">
                  {m.payloadText ? maskPayloadText(m.payloadText, privacyMode) : '<empty payload>'}
                </div>
              {/if}
            </div>
          {/if}
        </div>
      {/each}
    </div>

    <div class="history-pager">
      <span>{windowLabel}</span>
      <div class="history-pager-btns">
        <button
          type="button"
          class="text-btn bordered"
          disabled={loading || offset === 0}
          onclick={() => runSearch(Math.max(0, offset - PAGE_SIZE))}
        >
          Prev
        </button>
        <button
          type="button"
          class="text-btn bordered"
          disabled={loading || !page.hasMore}
          onclick={() => runSearch(offset + PAGE_SIZE)}
        >
          Next
        </button>
      </div>
    </div>
  {:else if loading}
    <div class="empty-msg">Loading history…</div>
  {/if}
{/if}
