<script lang="ts">
  import type {
    BrokerConfig,
    BrokerStats,
    DiffEntry,
    MessageRecord,
    SparklineSeries,
    TopicInspectorData
  } from '../lib/types';
  import {
    computeJsonDiff,
    formatBytes,
    formatClock,
    formatHexDump,
    formatRelativeTime,
    getMessageCopyText,
    highlightJsonLines,
    maskPayloadText
  } from '../lib/format';
  import HistoryPanel from './HistoryPanel.svelte';

  interface Props {
    inspector: TopicInspectorData | null;
    activeBroker: BrokerConfig | null;
    stats?: BrokerStats | null;
    privacyMode: boolean;
    nowMs: number;
    onResend: (msg: MessageRecord) => void;
    onClearRetained: (topic: string) => void;
    onToggleComposer: () => void;
    onOpenCommandPalette: () => void;
    onEnableHistory: () => void | Promise<void>;
    onToast: (msg: string) => void;
  }

  let {
    inspector,
    activeBroker,
    stats = null,
    privacyMode,
    nowMs,
    onResend,
    onClearRetained,
    onToggleComposer,
    onOpenCommandPalette,
    onEnableHistory,
    onToast
  }: Props = $props();

  let activeTab = $state<'payload' | 'diff' | 'chart' | 'hex' | 'history'>('payload');
  let moreOpen = $state(false);
  let copied = $state(false);
  let diffOnlyChanged = $state(false);
  let selectedChartField = $state<string | null>(null);
  let hoverPoint = $state<{ idx: number; val: number; x: number; y: number } | null>(null);

  const latest = $derived(inspector?.latest ?? null);
  const previous = $derived(inspector?.previous ?? null);
  const topicSegments = $derived(inspector ? inspector.topic.split('/') : []);

  const metaLine = $derived.by(() => {
    if (!latest) return 'Select a topic or publish a message';
    const parts: string[] = [`QoS ${latest.qos}`];
    if (latest.retain) parts.push('Retained');
    if (latest.outgoing) parts.push('Published');
    parts.push(formatBytes(latest.sizeBytes));
    parts.push(formatRelativeTime(latest.tsMs, nowMs));
    if (latest.v5) {
      parts.push('MQTT v5');
      if (latest.v5.contentType) parts.push(`type=${latest.v5.contentType}`);
      if (latest.v5.messageExpiryInterval != null) parts.push(`exp=${latest.v5.messageExpiryInterval}s`);
      if (latest.v5.responseTopic) parts.push(`reply=${latest.v5.responseTopic}`);
      if (latest.v5.correlationDataHex) parts.push(`corr=${latest.v5.correlationDataHex}`);
      for (const [k, v] of latest.v5.userProperties) {
        parts.push(`${k}=${v}`);
      }
    }
    return parts.join(' · ');
  });

  const highlightedLines = $derived.by(() => {
    if (!latest || latest.encoding === 'binary') return null;
    return highlightJsonLines(latest.payloadText, privacyMode);
  });

  const hexRows = $derived.by(() => {
    if (!latest) return [];
    return formatHexDump(latest.payloadText, latest.encoding);
  });

  const diffRows = $derived.by<DiffEntry[]>(() => {
    if (!inspector || !latest || !previous) return [];
    // Compute masked diff when privacy mode is active or backend diff is empty
    const base =
      privacyMode || inspector.diff.length === 0
        ? computeJsonDiff(previous.payloadText, latest.payloadText, privacyMode)
        : inspector.diff;
    return diffOnlyChanged ? base.filter((d) => d.kind !== 'unchanged') : base;
  });

  const changedCount = $derived.by(() => {
    if (!inspector || !latest || !previous) return 0;
    const base =
      privacyMode || inspector.diff.length === 0
        ? computeJsonDiff(previous.payloadText, latest.payloadText, privacyMode)
        : inspector.diff;
    return base.filter((d) => d.kind !== 'unchanged').length;
  });

  const sparklines = $derived<SparklineSeries[]>(inspector?.sparklines ?? []);

  const activeSeries = $derived.by<SparklineSeries | null>(() => {
    if (sparklines.length === 0) return null;
    if (selectedChartField) {
      const found = sparklines.find((s) => s.field === selectedChartField);
      if (found) return found;
    }
    return sparklines[0];
  });

  const chartGeometry = $derived.by(() => {
    const s = activeSeries;
    if (!s || s.points.length === 0) return null;
    const W = 720;
    const H = 210;
    const px = 10;
    const py = 18;
    const span = s.max - s.min || 1;
    const coords = s.points.map((val, i) => ({
      idx: i,
      val,
      x: s.points.length === 1 ? W / 2 : px + (i / (s.points.length - 1)) * (W - px * 2),
      y: H - py - ((val - s.min) / span) * (H - py * 2)
    }));
    const d = coords.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ');
    return { W, H, px, py, coords, d };
  });

  function copyPayload() {
    if (!latest) return;
    const text = getMessageCopyText(latest);
    navigator.clipboard?.writeText(text).catch(() => {});
    copied = true;
    setTimeout(() => {
      copied = false;
    }, 1200);
  }

  function copyTopicPath() {
    if (!inspector) return;
    navigator.clipboard?.writeText(inspector.topic).catch(() => {});
    moreOpen = false;
    onToast('Topic path copied');
  }
</script>

<svelte:window onclick={() => (moreOpen = false)} />

<!-- 1. Clean Header (56px) -->
<header class="main-header">
  <div class="header-left">
    <div class="topic-path">
      {#if inspector}
        {#each topicSegments as seg, i}
          {#if i > 0}<span class="topic-slash">/</span>{/if}{seg}
        {/each}
      {:else}
        No topic selected
      {/if}
    </div>
    <div class="topic-meta">{metaLine}</div>
  </div>

  <div class="header-actions">
    <button type="button" class="text-btn" disabled={!latest} onclick={copyPayload}>
      <svg class="ico ico-xs" viewBox="0 0 24 24">
        <rect width="14" height="14" x="8" y="8" rx="2" />
        <path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2" />
      </svg>
      <span>{copied ? 'Copied' : 'Copy'}</span>
    </button>

    <button
      type="button"
      class="text-btn"
      disabled={!latest}
      title="Load into Publish Composer (Ctrl+R)"
      onclick={() => latest && onResend(latest)}
    >
      <svg class="ico ico-xs" viewBox="0 0 24 24">
        <path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" />
        <path d="M3 3v5h5" />
      </svg>
      <span>Resend</span>
    </button>

    <button
      type="button"
      class="icon-btn"
      title="Topic actions"
      onclick={(e) => {
        e.stopPropagation();
        moreOpen = !moreOpen;
      }}
    >
      <svg class="ico ico-sm" viewBox="0 0 24 24">
        <circle cx="12" cy="12" r="1" />
        <circle cx="19" cy="12" r="1" />
        <circle cx="5" cy="12" r="1" />
      </svg>
    </button>

    {#if moreOpen}
      <div class="popover more-popover" role="menu" tabindex="-1" onclick={(e) => e.stopPropagation()} onkeydown={(e) => e.stopPropagation()}>
        <button type="button" class="pop-item" disabled={!inspector} onclick={copyTopicPath}>
          <span>Copy topic path</span>
        </button>
        <button
          type="button"
          class="pop-item"
          onclick={() => {
            moreOpen = false;
            onToggleComposer();
          }}
        >
          <span>Toggle publish drawer</span>
        </button>
        <div class="pop-sep"></div>
        <button
          type="button"
          class="pop-item"
          style="color:var(--red);"
          disabled={!inspector}
          onclick={() => {
            moreOpen = false;
            if (inspector) onClearRetained(inspector.topic);
          }}
        >
          <span>Clear retained message</span>
        </button>
      </div>
    {/if}
  </div>
</header>

<!-- 2. Clean Underline Tabs (38px) -->
<div class="main-tabs">
  <div class="main-tabs-left">
    <button
      type="button"
      class={['underline-tab', activeTab === 'payload' && 'active']}
      onclick={() => (activeTab = 'payload')}
    >
      Payload
    </button>
    <button
      type="button"
      class={['underline-tab', activeTab === 'diff' && 'active']}
      onclick={() => (activeTab = 'diff')}
    >
      Diff
    </button>
    <button
      type="button"
      class={['underline-tab', activeTab === 'chart' && 'active']}
      onclick={() => (activeTab = 'chart')}
    >
      Chart
    </button>
    <button
      type="button"
      class={['underline-tab', activeTab === 'hex' && 'active']}
      onclick={() => (activeTab = 'hex')}
    >
      Hex
    </button>
    <button
      type="button"
      class={['underline-tab', activeTab === 'history' && 'active']}
      onclick={() => (activeTab = 'history')}
    >
      History
    </button>
  </div>

  <div class="main-tabs-right">
    {#if latest}
      <span>
        {latest.encoding.toUpperCase()} · {inspector?.historyCount ?? 1} msg{(inspector?.historyCount ?? 1) === 1 ? '' : 's'}
      </span>
    {/if}
    <button
      type="button"
      class="text-btn"
      style="height:24px;padding:0 6px;"
      title="Open Command Palette (Ctrl+K)"
      onclick={onOpenCommandPalette}
    >
      <span class="kbd">Ctrl K</span>
    </button>
  </div>
</div>

<!-- Full-Width Airy Inspector Body -->
<section class="inspector-body">
  {#if activeTab === 'history'}
    <HistoryPanel {activeBroker} {stats} {privacyMode} {onEnableHistory} {onToast} />
  {:else if !latest}
    <div class="empty-msg">Select a topic from the sidebar to inspect its payload.</div>
  {:else if activeTab === 'payload'}
    {#if latest.encoding === 'binary'}
      <div class="inline-notice">
        <span>Binary payload detected ({formatBytes(latest.sizeBytes)}) — showing Hex view safely.</span>
        <button
          type="button"
          class="quiet-link"
          style="color:var(--text-primary);"
          onclick={() => (activeTab = 'hex')}
        >
          Hex tab
        </button>
      </div>
      <div class="hex-dump">
        {#each hexRows as row (row.offset)}
          <div class="hex-row">
            <span class="hex-off">{row.offset}</span>
            <span class="hex-bytes">{row.hex}</span>
            <span class="hex-ascii">{row.ascii}</span>
          </div>
        {/each}
      </div>
    {:else if highlightedLines}
      <div class="code-view">
        {#each highlightedLines as line (line.lineNo)}
          <div class="code-line">
            <span class="code-ln">{line.lineNo}</span>
            <span>{@html line.html}</span>
          </div>
        {/each}
      </div>
    {:else}
      <div class="code-view">
        {latest.payloadText ? maskPayloadText(latest.payloadText, privacyMode) : '<empty payload>'}
      </div>
    {/if}
  {:else if activeTab === 'diff'}
    {#if !previous}
      <div class="empty-msg">Only one message recorded on this topic so far.</div>
    {:else}
      <div class="diff-toolbar">
        <span>
          {changedCount} changed field{changedCount === 1 ? '' : 's'} vs previous ({formatClock(previous.tsMs)} → {formatClock(latest.tsMs)})
        </span>
        <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;">
          <input type="checkbox" bind:checked={diffOnlyChanged} />
          <span>Changed only</span>
        </label>
      </div>

      <table class="diff-table">
        <thead>
          <tr>
            <th>Field</th>
            <th>Previous</th>
            <th>Current</th>
            <th>Delta</th>
          </tr>
        </thead>
        <tbody>
          {#if diffRows.length === 0}
            <tr>
              <td colspan="4" class="empty-msg">No differences</td>
            </tr>
          {:else}
            {#each diffRows as d (d.path)}
              <tr>
                <td>
                  {#if d.kind === 'added'}
                    <span class="diff-new">+ </span>
                  {:else if d.kind === 'removed'}
                    <span class="diff-old">- </span>
                  {/if}
                  {d.path}
                </td>
                <td class={d.kind === 'changed' || d.kind === 'removed' ? 'diff-old' : 'diff-unchanged'}>
                  {d.prevVal ?? '—'}
                </td>
                <td class={d.kind === 'changed' || d.kind === 'added' ? 'diff-new' : ''}>
                  {d.nextVal ?? '—'}
                </td>
                <td
                  class={d.numericDelta != null
                    ? d.numericDelta >= 0
                      ? 'diff-new'
                      : 'diff-old'
                    : 'diff-unchanged'}
                >
                  {#if d.numericDelta != null}
                    {d.numericDelta >= 0 ? `+${d.numericDelta}` : d.numericDelta}
                  {:else if d.kind === 'unchanged'}
                    —
                  {:else}
                    {d.kind}
                  {/if}
                </td>
              </tr>
            {/each}
          {/if}
        </tbody>
      </table>
    {/if}
  {:else if activeTab === 'chart'}
    {#if !activeSeries || !chartGeometry}
      <div class="empty-msg">No numeric JSON fields available for charting on this topic.</div>
    {:else}
      <div class="chart-toolbar">
        <div class="field-tabs">
          {#each sparklines as s (s.field)}
            <button
              type="button"
              class={['field-tab', activeSeries.field === s.field && 'active']}
              onclick={() => {
                selectedChartField = s.field;
                hoverPoint = null;
              }}
            >
              {s.field}
            </button>
          {/each}
        </div>
      </div>

      <div class="chart-headline">
        <span class="chart-big-val">{activeSeries.latest}</span>
        <span class="chart-stats">
          Min {activeSeries.min} · Avg {activeSeries.avg} · Max {activeSeries.max} · Last {activeSeries.points.length} samples
        </span>
      </div>

      <div
        class="chart-canvas"
        role="img"
        aria-label="Sparkline chart for {activeSeries.field}"
        onmouseleave={() => (hoverPoint = null)}
      >
        {#if hoverPoint}
          <div
            class="chart-tooltip"
            style="left: {Math.min(85, Math.max(4, (hoverPoint.x / chartGeometry.W) * 100))}%; top: 8px;"
          >
            {activeSeries.field}: {hoverPoint.val} (#{hoverPoint.idx + 1})
          </div>
        {/if}

        <svg
          class="chart-svg"
          viewBox="0 0 {chartGeometry.W} {chartGeometry.H}"
          preserveAspectRatio="none"
        >
          <line
            x1={chartGeometry.px}
            y1={chartGeometry.py}
            x2={chartGeometry.W - chartGeometry.px}
            y2={chartGeometry.py}
            stroke="var(--border)"
            stroke-dasharray="2 4"
          />
          <line
            x1={chartGeometry.px}
            y1={chartGeometry.H / 2}
            x2={chartGeometry.W - chartGeometry.px}
            y2={chartGeometry.H / 2}
            stroke="var(--border)"
            stroke-dasharray="2 4"
          />
          <line
            x1={chartGeometry.px}
            y1={chartGeometry.H - chartGeometry.py}
            x2={chartGeometry.W - chartGeometry.px}
            y2={chartGeometry.H - chartGeometry.py}
            stroke="var(--border)"
            stroke-dasharray="2 4"
          />
          <path
            d={chartGeometry.d}
            fill="none"
            stroke="var(--text-primary)"
            stroke-width="1.6"
            stroke-linejoin="round"
            stroke-linecap="round"
          />
          {#each chartGeometry.coords as c (c.idx)}
            <!-- svelte-ignore a11y_no_static_element_interactions -->
            <circle
              cx={c.x}
              cy={c.y}
              r={c.idx === chartGeometry.coords.length - 1 ? 3.8 : 2.6}
              fill={c.idx === chartGeometry.coords.length - 1 ? 'var(--green)' : 'var(--text-primary)'}
              style="cursor:crosshair;"
              onmouseenter={() => (hoverPoint = c)}
            />
          {/each}
        </svg>
      </div>
    {/if}
  {:else if hexRows.length === 0}
    <div class="empty-msg">0 bytes (empty payload)</div>
  {:else}
    <div class="hex-dump">
      {#each hexRows as row (row.offset)}
        <div class="hex-row">
          <span class="hex-off">{row.offset}</span>
          <span class="hex-bytes">{row.hex}</span>
          <span class="hex-ascii">{row.ascii}</span>
        </div>
      {/each}
    </div>
  {/if}
</section>
