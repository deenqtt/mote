<script lang="ts">
  import type {
    BrokerConfig,
    BrokerStats,
    MessageRecord,
    SubscriptionSpec,
    TopicNodeSnapshot
  } from '../lib/types';
  import {
    collectFolderPaths,
    conciseStatusDetail,
    describeBackendHealth,
    filterTopicTree,
    formatClock,
    maskHost,
    maskPayloadText,
    matchesFilter
  } from '../lib/format';
  import TopicTreeNode from './TopicTreeNode.svelte';

  interface Props {
    hidden: boolean;
    brokers: BrokerConfig[];
    activeBroker: BrokerConfig | null;
    stats: BrokerStats | null;
    tree: TopicNodeSnapshot[];
    streamTail: MessageRecord[];
    selectedTopic: string | null;
    middleMode: 'tree' | 'stream';
    filterQuery: string;
    filterError?: string | null;
    filterSynced?: boolean;
    privacyMode: boolean;
    theme: 'dark' | 'light';
    nowMs: number;
    filterInputRef?: HTMLInputElement | null;
    onSelectBroker: (brokerId: string) => void;
    onToggleConnection: (broker: BrokerConfig) => void;
    onReconnect: (broker: BrokerConfig) => void;
    onOpenNewBroker: () => void;
    onOpenEditBroker: (broker: BrokerConfig) => void;
    onOpenImportMqttx: () => void;
    onOpenSubModal: () => void;
    onAddSubscription: (spec: SubscriptionSpec) => void;
    onRemoveSubscription: (topic: string) => void;
    onFilterChange: (q: string) => void;
    onTogglePause: () => void;
    onModeChange: (mode: 'tree' | 'stream') => void;
    onSelectTopic: (topic: string) => void;
    onClearStream: () => void;
    onTogglePrivacy: () => void;
    onToggleTheme: () => void;
  }

  let {
    hidden,
    brokers,
    activeBroker,
    stats,
    tree,
    streamTail,
    selectedTopic,
    middleMode,
    filterQuery,
    filterError = null,
    filterSynced = false,
    privacyMode,
    theme,
    nowMs,
    filterInputRef = $bindable(null),
    onSelectBroker,
    onToggleConnection,
    onReconnect,
    onOpenNewBroker,
    onOpenEditBroker,
    onOpenImportMqttx,
    onOpenSubModal,
    onAddSubscription,
    onRemoveSubscription,
    onFilterChange,
    onTogglePause,
    onModeChange,
    onSelectTopic,
    onClearStream,
    onTogglePrivacy,
    onToggleTheme
  }: Props = $props();

  let brokerMenuOpen = $state(false);
  let subMenuOpen = $state(false);
  let collapsedFolders = $state<Set<string>>(new Set());
  let allExpanded = $state(true);

  let newSubTopic = $state('');
  let newSubQos = $state(1);
  let newSubNoLocal = $state(false);

  // When backend filter is synced (or invalid, so backend keeps previous filter),
  // trust the backend's full-payload filtered tree/stream instead of re-filtering truncated 120-char previews.
  const useBackendFiltered = $derived(filterSynced || Boolean(filterError));
  const filteredTree = $derived(useBackendFiltered ? tree : filterTopicTree(tree, filterQuery));
  const filteredStream = $derived(
    useBackendFiltered
      ? streamTail
      : streamTail.filter((m) => matchesFilter(m.topic, m.payloadText, filterQuery))
  );

  const statusDotClass = $derived.by(() => {
    const st = stats?.status;
    if (st === 'connected') return 'dot-live';
    if (st === 'error') return 'dot-warn';
    return 'dot-idle';
  });

  const footerStatusText = $derived.by(() => {
    if (!stats) return '0 topics · 0.0/s';
    if (stats.paused) return `Paused · +${stats.bufferedWhilePaused}`;
    return `${stats.topicCount} topics · ${stats.msgPerSec.toFixed(1)}/s`;
  });

  const healthNotes = $derived(describeBackendHealth(stats));
  const evictedCount = $derived(stats?.evictedCount ?? 0);
  const droppedInbound = $derived(stats?.droppedInbound ?? 0);
  const historyDropped = $derived(stats?.historyDropped ?? 0);
  const historyError = $derived(stats?.historyError ?? null);
  const hasHistoryWarning = $derived(Boolean(historyError) || historyDropped > 0);
  const showConnStatusBar = $derived(
    Boolean(
      activeBroker &&
        stats &&
        (stats.status === 'error' || stats.status === 'reconnecting') &&
        stats.statusDetail?.trim()
    )
  );
  const footerTooltip = $derived.by(() => {
    const lines: string[] = [];
    if (stats?.treeCapped) lines.push('Topic tree cap active');
    for (const n of healthNotes) lines.push(n.detail);
    return lines.length > 0 ? lines.join('\n') : undefined;
  });

  function toggleFolder(path: string) {
    const next = new Set(collapsedFolders);
    if (next.has(path)) next.delete(path);
    else next.add(path);
    collapsedFolders = next;
  }

  function handleAuxClick() {
    if (middleMode === 'stream') {
      onClearStream();
      return;
    }
    if (allExpanded) {
      collapsedFolders = new Set(collectFolderPaths(tree));
      allExpanded = false;
    } else {
      collapsedFolders = new Set();
      allExpanded = true;
    }
  }

  function submitQuickSub(e: SubmitEvent) {
    e.preventDefault();
    const topic = newSubTopic.trim();
    if (!topic) return;
    onAddSubscription({
      id: `sub-${Date.now()}`,
      topic,
      qos: newSubQos,
      noLocal: newSubNoLocal,
      retainAsPublished: false,
      retainHandling: 0,
      enabled: true
    });
    newSubTopic = '';
  }

  function closePopovers() {
    brokerMenuOpen = false;
    subMenuOpen = false;
  }
</script>

<svelte:window onclick={closePopovers} />

<aside class={['sidebar', hidden && 'hidden']}>
  <!-- 1. Broker Switcher Dropdown + New Broker -->
  <div class="broker-bar">
    <button
      type="button"
      class="broker-trigger"
      aria-expanded={brokerMenuOpen}
      onclick={(e) => {
        e.stopPropagation();
        subMenuOpen = false;
        brokerMenuOpen = !brokerMenuOpen;
      }}
    >
      <span class="dot {statusDotClass}"></span>
      <span class="broker-trigger-name">{activeBroker ? activeBroker.name : 'Select Broker'}</span>
      {#if activeBroker?.env === 'prod'}
        <span class="prod-tag">PROD</span>
      {/if}
      <svg class="ico ico-xs" style="color: var(--text-muted)" viewBox="0 0 24 24">
        <path d="m6 9 6 6 6-6" />
      </svg>
    </button>

    <button type="button" class="icon-btn" title="Add broker" onclick={onOpenNewBroker}>
      <svg class="ico ico-sm" viewBox="0 0 24 24">
        <path d="M12 5v14" />
        <path d="M5 12h14" />
      </svg>
    </button>

    {#if brokerMenuOpen}
      <div class="popover broker-popover" role="menu" tabindex="-1" onclick={(e) => e.stopPropagation()} onkeydown={(e) => e.stopPropagation()}>
        <div class="pop-section-label">Brokers</div>
        {#each brokers as b (b.id)}
          <div style="display:flex;align-items:center;gap:2px;">
            <button
              type="button"
              class={['pop-item', activeBroker?.id === b.id && 'active']}
              title={privacyMode ? b.name : `${b.name} (${b.scheme}://${b.host}:${b.port})`}
              onclick={() => {
                brokerMenuOpen = false;
                onSelectBroker(b.id);
              }}
            >
              <div class="pop-item-left">
                <span
                  class={[
                    'dot',
                    activeBroker?.id === b.id && stats?.status === 'connected'
                      ? 'dot-live'
                      : 'dot-idle'
                  ]}
                ></span>
                <div class="pop-item-col">
                  <span>{b.name}</span>
                  <span class="pop-item-sub sensitive">
                    {maskHost(b.host, b.port, privacyMode)}
                  </span>
                </div>
              </div>
              {#if b.env === 'prod'}
                <span class="prod-tag">PROD</span>
              {:else}
                <span class="pop-item-sub">{b.env}</span>
              {/if}
            </button>
            <button
              type="button"
              class="icon-btn"
              title="Edit broker"
              style="width:24px;height:24px;"
              onclick={() => {
                brokerMenuOpen = false;
                onOpenEditBroker(b);
              }}
            >
              <svg class="ico ico-xs" viewBox="0 0 24 24">
                <path d="M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z" />
              </svg>
            </button>
          </div>
        {/each}

        {#if activeBroker}
          <div class="pop-sep"></div>
          <button
            type="button"
            class="pop-item"
            onclick={() => {
              brokerMenuOpen = false;
              onToggleConnection(activeBroker);
            }}
          >
            <span>{stats?.status === 'connected' ? 'Disconnect broker' : 'Connect broker'}</span>
            <span class="pop-item-sub">{stats?.status ?? 'disconnected'}</span>
          </button>
        {/if}

        <div class="pop-sep"></div>
        <button
          type="button"
          class="pop-item"
          onclick={() => {
            brokerMenuOpen = false;
            onOpenImportMqttx();
          }}
        >
          <span>Import from MQTTX...</span>
          <span class="pop-item-sub">.json</span>
        </button>

        {#if stats?.keyringEphemeral}
          <div class="pop-sep"></div>
          <div class="pop-keyring-note" title="OS keyring unavailable — secrets are kept in memory for this session only">
            Session-only secrets (OS keyring unavailable)
          </div>
        {/if}
      </div>
    {/if}
  </div>

  {#if showConnStatusBar && activeBroker && stats}
    <div
      class={['conn-status-bar', stats.status === 'error' && 'is-error']}
      role="status"
      title={stats.statusDetail ?? undefined}
    >
      <div class="conn-status-text">
        <span class={['dot', stats.status === 'error' ? 'dot-warn' : 'dot-idle']}></span>
        <span class="conn-status-msg">{conciseStatusDetail(stats.statusDetail)}</span>
      </div>
      <div class="conn-status-actions">
        <button
          type="button"
          class="quiet-link conn-action"
          onclick={() => onReconnect(activeBroker)}
        >
          Reconnect
        </button>
        <button
          type="button"
          class="quiet-link"
          onclick={() => onOpenEditBroker(activeBroker)}
        >
          Edit
        </button>
      </div>
    </div>
  {/if}

  <!-- 2. Search + Pause + Sub -->
  <div class="sidebar-controls">
    <div class="search-wrap">
      <svg class="ico ico-xs" viewBox="0 0 24 24">
        <circle cx="11" cy="11" r="8" />
        <path d="m21 21-4.3-4.3" />
      </svg>
      <input
        bind:this={filterInputRef}
        type="text"
        class={['search-input', filterError && 'has-error']}
        aria-invalid={Boolean(filterError)}
        placeholder="Filter (+/#, /re/, $.x>1)"
        value={filterQuery}
        oninput={(e) => onFilterChange((e.currentTarget as HTMLInputElement).value)}
      />
    </div>

    <button
      type="button"
      class={['icon-btn', stats?.paused && 'active']}
      title="Pause live updates (Space)"
      onclick={onTogglePause}
    >
      {#if stats?.paused}
        <svg class="ico ico-xs" viewBox="0 0 24 24">
          <polygon points="6 4 20 12 6 20 6 4" />
        </svg>
      {:else}
        <svg class="ico ico-xs" viewBox="0 0 24 24">
          <rect x="6" y="4" width="4" height="16" />
          <rect x="14" y="4" width="4" height="16" />
        </svg>
      {/if}
    </button>

    <button
      type="button"
      class="text-btn bordered"
      style="height:29px;padding:0 8px;font-size:11.5px;"
      title="Manage subscriptions"
      onclick={(e) => {
        e.stopPropagation();
        brokerMenuOpen = false;
        subMenuOpen = !subMenuOpen;
      }}
    >
      <span>+ Sub</span>
    </button>

    {#if subMenuOpen && activeBroker}
      <div class="popover sub-popover" role="dialog" tabindex="-1" aria-label="Manage subscriptions" onclick={(e) => e.stopPropagation()} onkeydown={(e) => e.stopPropagation()}>
        <div style="display:flex;align-items:center;justify-content:space-between;">
          <span style="font-size:12px;font-weight:500;color:var(--text-primary);">
            Subscriptions ({activeBroker.subscriptions.length})
          </span>
          <button
            type="button"
            class="quiet-link"
            onclick={() => {
              subMenuOpen = false;
              onOpenSubModal();
            }}
          >
            Advanced...
          </button>
        </div>

        <div style="display:flex;flex-direction:column;gap:2px;max-height:130px;overflow-y:auto;">
          {#if activeBroker.subscriptions.length === 0}
            <div style="font-size:11.5px;color:var(--text-muted);padding:6px;">
              No active subscriptions
            </div>
          {:else}
            {#each activeBroker.subscriptions as sub (sub.id || sub.topic)}
              <div class="sub-row">
                <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">
                  {sub.topic}
                </span>
                <span
                  style="display:inline-flex;align-items:center;gap:6px;color:var(--text-muted);flex-shrink:0;"
                >
                  <span>Q{sub.qos}{sub.noLocal ? ' · NL' : ''}</span>
                  <button
                    type="button"
                    class="icon-btn"
                    title="Unsubscribe"
                    style="width:20px;height:20px;color:var(--red);"
                    onclick={() => onRemoveSubscription(sub.topic)}
                  >
                    <svg class="ico ico-xs" viewBox="0 0 24 24">
                      <path d="M18 6 6 18" />
                      <path d="m6 6 12 12" />
                    </svg>
                  </button>
                </span>
              </div>
            {/each}
          {/if}
        </div>

        <div class="pop-sep"></div>

        <form onsubmit={submitQuickSub} style="display:flex;flex-direction:column;gap:6px;">
          <div style="display:flex;gap:5px;">
            <input
              bind:value={newSubTopic}
              class="search-input"
              style="padding:0 8px;font-family:var(--font-mono);"
              placeholder="e.g. smartrack/+/temp"
              required
            />
            <select bind:value={newSubQos} class="compact-select" style="height:29px;">
              <option value={0}>Q0</option>
              <option value={1}>Q1</option>
              <option value={2}>Q2</option>
            </select>
          </div>
          <div
            style="display:flex;align-items:center;justify-content:space-between;font-size:11.5px;color:var(--text-secondary);"
          >
            <label style="display:inline-flex;align-items:center;gap:5px;cursor:pointer;">
              <input type="checkbox" bind:checked={newSubNoLocal} />
              <span>v5 No Local</span>
            </label>
            <button
              type="submit"
              class="btn-mono"
              style="height:26px;padding:0 10px;font-size:11.5px;"
            >
              Subscribe
            </button>
          </div>
        </form>
      </div>
    {/if}
  </div>

  <!-- 3. Tree | Stream Underline Toggle -->
  {#if filterError}
    <div class="filter-error" role="alert" title={filterError}>
      {filterError}
    </div>
  {/if}
  <div class="mode-bar">
    <div class="mode-tabs">
      <button
        type="button"
        class={['underline-tab', middleMode === 'tree' && 'active']}
        onclick={() => onModeChange('tree')}
      >
        Tree
      </button>
      <button
        type="button"
        class={['underline-tab', middleMode === 'stream' && 'active']}
        onclick={() => onModeChange('stream')}
      >
        Stream
      </button>
    </div>
    <button type="button" class="quiet-link" onclick={handleAuxClick}>
      {middleMode === 'stream' ? 'Clear' : allExpanded ? 'Collapse' : 'Expand'}
    </button>
  </div>

  {#if stats?.paused}
    <div class="pause-bar">
      <span>Paused · +{stats.bufferedWhilePaused} buffered</span>
      <button
        type="button"
        class="quiet-link"
        style="color:var(--text-primary);font-weight:500;"
        onclick={onTogglePause}
      >
        Resume
      </button>
    </div>
  {/if}

  <!-- 4. Spacious Topic Tree / Live Stream -->
  <div class="sidebar-scroll">
    {#if middleMode === 'tree'}
      {#if filteredTree.length === 0}
        <div class="empty-msg">No matching topics</div>
      {:else}
        {#each filteredTree as node (node.fullTopic)}
          <TopicTreeNode
            {node}
            depth={0}
            {selectedTopic}
            {collapsedFolders}
            {nowMs}
            onToggleFolder={toggleFolder}
            {onSelectTopic}
          />
        {/each}
      {/if}
    {:else if filteredStream.length === 0}
      <div class="empty-msg">No stream messages</div>
    {:else}
      {#each filteredStream as m (m.id)}
        <button
          type="button"
          class={['stream-item', selectedTopic === m.topic && 'selected']}
          onclick={() => onSelectTopic(m.topic)}
        >
          <div class="stream-head">
            <span class="stream-topic">{m.topic}</span>
            <span class="stream-ts">{formatClock(m.tsMs)}</span>
          </div>
          <div class="stream-preview">
            {#if m.encoding === 'binary'}
              hex: {m.payloadHex ?? `${m.sizeBytes} B`}
            {:else}
              {maskPayloadText(m.payloadText || '<empty>', privacyMode)}
            {/if}
          </div>
        </button>
      {/each}
    {/if}
  </div>

  <!-- 4b. Honest Storage / Backpressure Banners (never hidden) -->
  {#if hasHistoryWarning}
    <div
      class="health-banner warn"
      role="alert"
      title={`SQLite history: ${[historyError, historyDropped > 0 ? `${historyDropped.toLocaleString('en-US')} dropped` : null].filter(Boolean).join(' · ')}`}
    >
      <span class="health-banner-label">SQLite history:</span>
      <span class="health-banner-msg">
        {#if historyError}{historyError}{/if}
        {#if historyError && historyDropped > 0} · {/if}
        {#if historyDropped > 0}{historyDropped.toLocaleString('en-US')} not persisted{/if}
      </span>
    </div>
  {/if}

  <!-- 5. Slim Bottom Footer (36px) -->
  <div class="sidebar-footer">
    <div class="footer-status" title={footerTooltip}>
      <span class="footer-summary">{footerStatusText}</span>
      {#if evictedCount > 0}
        <span
          class="footer-pill muted"
          title={`Ring evicted ${evictedCount.toLocaleString('en-US')} (oldest rotated, not MQTT loss)`}
        >
          Ring evicted {evictedCount.toLocaleString('en-US')}
        </span>
      {/if}
      {#if droppedInbound > 0}
        <span
          class="footer-pill warn"
          title={`Dropped ${droppedInbound.toLocaleString('en-US')} (backpressure)`}
        >
          Dropped {droppedInbound.toLocaleString('en-US')}
        </span>
      {/if}
    </div>
    <div class="footer-actions">
      <button
        type="button"
        class={['icon-btn', privacyMode && 'active']}
        title="Privacy Mode — mask hosts & sensitive values (Ctrl+Shift+P)"
        style="width:26px;height:26px;"
        onclick={onTogglePrivacy}
      >
        {#if privacyMode}
          <svg class="ico ico-xs" viewBox="0 0 24 24">
            <path d="M9.88 9.88a3 3 0 1 0 4.24 4.24" />
            <path
              d="M10.73 5.08A10.43 10.43 0 0 1 12 5c7 0 10 7 10 7a13.16 13.16 0 0 1-1.67 2.68"
            />
            <path
              d="M6.61 6.61A13.526 13.526 0 0 0 2 12s3 7 10 7a9.74 9.74 0 0 0 5.39-1.61"
            />
            <line x1="2" x2="22" y1="2" y2="22" />
          </svg>
        {:else}
          <svg class="ico ico-xs" viewBox="0 0 24 24">
            <path d="M2 12s3-7 10-7 10 7 10 7-3 7-10 7-10-7-10-7Z" />
            <circle cx="12" cy="12" r="3" />
          </svg>
        {/if}
      </button>

      <button
        type="button"
        class="icon-btn"
        title="Toggle Dark / Light Theme"
        style="width:26px;height:26px;"
        onclick={onToggleTheme}
      >
        {#if theme === 'light'}
          <svg class="ico ico-xs" viewBox="0 0 24 24">
            <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z" />
          </svg>
        {:else}
          <svg class="ico ico-xs" viewBox="0 0 24 24">
            <circle cx="12" cy="12" r="4" />
            <path d="M12 2v2" />
            <path d="M12 20v2" />
            <path d="m4.93 4.93 1.41 1.41" />
            <path d="m17.66 17.66 1.41 1.41" />
            <path d="M2 12h2" />
            <path d="M20 12h2" />
            <path d="m6.34 17.66-1.41 1.41" />
            <path d="m19.07 4.93-1.41 1.41" />
          </svg>
        {/if}
      </button>
    </div>
  </div>
</aside>
