<script lang="ts">
  import { onMount } from 'svelte';
  import type {
    AppSettings,
    BrokerConfig,
    MessageRecord,
    PublishPreset,
    SubscriptionSpec,
    UiFrame
  } from './lib/types';
  import * as bridge from './lib/bridge';
  import { base64ToBytes, bytesToHex, tryParseJson, validateFilterQuery } from './lib/format';
  import Sidebar from './components/Sidebar.svelte';
  import Inspector from './components/Inspector.svelte';
  import PublishBar from './components/PublishBar.svelte';
  import Onboarding from './components/Onboarding.svelte';
  import CommandPalette from './components/CommandPalette.svelte';
  import Modals, { type ProdConfirmPayload } from './components/Modals.svelte';

  let initialized = $state(false);
  let connectingLocal = $state(false);
  let brokers = $state<BrokerConfig[]>([]);
  let activeBrokerId = $state<string | null>(null);
  let frame = $state<UiFrame | null>(null);
  let presets = $state<PublishPreset[]>([]);
  let settings = $state<AppSettings>({
    theme: 'dark',
    privacyMode: false,
    activeBrokerId: null,
    ringMaxMessages: 2000,
    ringMaxBytes: 32 * 1024 * 1024,
    extra: {}
  });

  // UI view state
  let sidebarHidden = $state(false);
  let middleMode = $state<'tree' | 'stream'>('tree');
  let filterQuery = $state('');
  let syncedFilterQuery = $state('');
  let filterError = $state<string | null>(null);
  let selectedTopic = $state<string | null>(null);
  let clearedStreamBeforeTs = $state(0);
  let nowMs = $state(Date.now());

  // Composer state
  let composerCollapsed = $state(false);
  let pubTopic = $state('smartrack/rack-01/command');
  let pubPayload = $state(
    JSON.stringify(
      {
        cmd: 'read_sensors',
        req_id: '{{uuid}}',
        sent_at: '{{iso_now}}',
        force_refresh: true
      },
      null,
      2
    )
  );
  let pubQos = $state(1);
  let pubRetain = $state(false);
  let pubHexMode = $state(false);
  let pubSeqPreview = $state(1);

  // Modals & Toasts
  let cmdOpen = $state(false);
  let brokerModalOpen = $state(false);
  let editingBroker = $state<BrokerConfig | null>(null);
  let subModalOpen = $state(false);
  let importModalOpen = $state(false);
  let prodConfirm = $state<ProdConfirmPayload | null>(null);
  let toasts = $state<Array<{ id: number; text: string }>>([]);

  // Element refs for shortcuts
  let filterInputRef = $state<HTMLInputElement | null>(null);
  let pubTextareaRef = $state<HTMLTextAreaElement | null>(null);

  let unsubFrames: (() => void) | null = null;
  let toastSeq = 0;
  let filterSyncSeq = 0;

  const activeBroker = $derived(brokers.find((b) => b.id === activeBrokerId) ?? brokers[0] ?? null);
  const theme = $derived<'dark' | 'light'>(settings.theme === 'light' ? 'light' : 'dark');
  const visibleStream = $derived(
    (frame?.streamTail ?? []).filter((m) => m.tsMs >= clearedStreamBeforeTs)
  );

  function showToast(text: string) {
    const id = ++toastSeq;
    toasts = [...toasts, { id, text }];
    setTimeout(() => {
      toasts = toasts.filter((t) => t.id !== id);
    }, 2400);
  }

  $effect(() => {
    document.documentElement.setAttribute('data-theme', theme);
  });

  // Sync instant filter query to backend (120ms debounce) & surface invalid regex/JSONPath cleanly
  $effect(() => {
    const brokerId = activeBrokerId;
    const q = filterQuery;
    const localErr = validateFilterQuery(q);
    if (!q.trim()) {
      filterError = null;
    } else if (localErr) {
      filterError = localErr;
    } else {
      filterError = null;
    }

    if (!brokerId) return;
    const mySeq = ++filterSyncSeq;
    const timer = setTimeout(() => {
      void (async () => {
        try {
          await bridge.setFilter(brokerId, q);
          if (mySeq === filterSyncSeq) {
            filterError = null;
            syncedFilterQuery = q.trim();
          }
        } catch (err) {
          if (mySeq === filterSyncSeq) {
            filterError = String(err).replace(/^Error:\s*/, '');
          }
        }
      })();
    }, 120);

    return () => clearTimeout(timer);
  });

  async function persistSettings(patch: Partial<AppSettings>) {
    settings = { ...settings, ...patch };
    try {
      await bridge.saveSettings(settings);
    } catch {
      // Non-fatal in preview
    }
  }

  async function attachFrameStream(brokerId: string) {
    if (unsubFrames) {
      unsubFrames();
      unsubFrames = null;
    }
    try {
      unsubFrames = await bridge.subscribeFrames(brokerId, (nextFrame) => {
        if (nextFrame.brokerId !== activeBrokerId) return;
        frame = nextFrame;
        if (!selectedTopic && nextFrame.inspector?.topic) {
          selectedTopic = nextFrame.inspector.topic;
        }
      });
    } catch (err) {
      showToast(`Frame stream error: ${String(err)}`);
    }
  }

  async function switchBroker(brokerId: string) {
    if (activeBrokerId === brokerId && frame?.brokerId === brokerId) return;
    activeBrokerId = brokerId;
    selectedTopic = null;
    frame = null;
    syncedFilterQuery = '';
    clearedStreamBeforeTs = 0;
    await persistSettings({ activeBrokerId: brokerId });
    presets = await bridge.listPresets(brokerId);
    await attachFrameStream(brokerId);
  }

  async function handleSelectTopic(topic: string) {
    selectedTopic = topic;
    if (activeBrokerId) {
      await bridge.selectTopic(activeBrokerId, topic);
    }
  }

  async function handleToggleConnection(broker: BrokerConfig) {
    try {
      if (frame?.stats.status === 'connected') {
        await bridge.disconnectBroker(broker.id);
        showToast(`Disconnected from ${broker.name}`);
      } else {
        await bridge.connectBroker(broker.id);
        showToast(`Connecting to ${broker.name}...`);
      }
    } catch (err) {
      showToast(`Connection failed: ${String(err)}`);
    }
  }

  async function handleReconnect(broker: BrokerConfig) {
    try {
      await bridge.connectBroker(broker.id);
      showToast(`Reconnecting to ${broker.name}...`);
    } catch (err) {
      showToast(`Reconnect failed: ${String(err)}`);
    }
  }

  async function handleEnableHistory() {
    if (!activeBroker) return;
    try {
      const updated: BrokerConfig = { ...activeBroker, persistHistory: true };
      await bridge.saveBroker(updated, null);
      brokers = await bridge.listBrokers();
      showToast(`SQLite history enabled for ${activeBroker.name}`);
    } catch (err) {
      showToast(`Could not enable history: ${String(err)}`);
    }
  }

  async function handleConnectLocalBroker() {
    if (connectingLocal) return;
    connectingLocal = true;
    try {
      const id = `local-${Date.now()}`;
      const cfg: BrokerConfig = {
        id,
        name: 'Local Mosquitto',
        scheme: 'mqtt',
        host: 'localhost',
        port: 1883,
        wsPath: null,
        clientId: `mote-local-${id.slice(-4)}`,
        username: null,
        secretRef: null,
        mqttVersion: '5.0',
        keepAliveSecs: 60,
        cleanSession: true,
        env: 'dev',
        readOnly: false,
        allowInsecureTls: false,
        caCertPath: null,
        clientCertPath: null,
        clientKeyPath: null,
        pinnedCertSha256: null,
        persistHistory: false,
        will: null,
        subscriptions: [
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
      const saved = await bridge.saveBroker(cfg, null);
      brokers = await bridge.listBrokers();
      await switchBroker(saved.id);
      await bridge.connectBroker(saved.id);
      showToast('Connecting to Local Mosquitto (localhost:1883)...');
    } catch (err) {
      showToast(`Local connect failed: ${String(err)}`);
    } finally {
      connectingLocal = false;
    }
  }

  async function handleTogglePause() {
    if (!activeBrokerId) return;
    const nextPaused = !(frame?.stats.paused ?? false);
    await bridge.setPaused(activeBrokerId, nextPaused);
    if (!nextPaused) showToast('Resumed live stream');
  }

  async function handleAddSubscription(spec: SubscriptionSpec) {
    if (!activeBroker) return;
    try {
      await bridge.subscribeTopic(activeBroker.id, spec);
      brokers = await bridge.listBrokers();
      showToast(`Subscribed to ${spec.topic} (QoS ${spec.qos})`);
    } catch (err) {
      showToast(`Subscribe failed: ${String(err)}`);
    }
  }

  async function handleRemoveSubscription(topic: string) {
    if (!activeBroker) return;
    try {
      await bridge.unsubscribeTopic(activeBroker.id, topic);
      brokers = await bridge.listBrokers();
      showToast(`Unsubscribed from ${topic}`);
    } catch (err) {
      showToast(`Unsubscribe failed: ${String(err)}`);
    }
  }

  async function executePublish(params: {
    brokerId: string;
    topic: string;
    payload: string;
    qos: number;
    retain: boolean;
    hexMode: boolean;
    confirmProd: boolean;
  }) {
    try {
      await bridge.publishMessage({
        brokerId: params.brokerId,
        topic: params.topic,
        payload: params.payload,
        qos: params.qos,
        retain: params.retain,
        hexMode: params.hexMode,
        expandMacros: !params.hexMode,
        confirmProd: params.confirmProd
      });
      pubSeqPreview += 1;
      selectedTopic = params.topic;
      showToast(`Published to ${params.topic} (QoS ${params.qos})`);
    } catch (err) {
      showToast(`Publish failed: ${String(err)}`);
    }
  }

  function triggerPublish(override?: {
    topic: string;
    payload: string;
    qos: number;
    retain: boolean;
    hexMode: boolean;
  }) {
    if (!activeBroker) {
      showToast('Select a broker first');
      return;
    }
    if (activeBroker.readOnly) {
      showToast('Broker is read-only');
      return;
    }
    const targetTopic = (override?.topic ?? pubTopic).trim();
    if (!targetTopic) {
      showToast('Enter a topic before publishing');
      return;
    }
    const targetPayload = override?.payload ?? pubPayload;
    const targetQos = override?.qos ?? pubQos;
    const targetRetain = override?.retain ?? pubRetain;
    const targetHex = override?.hexMode ?? pubHexMode;

    if (activeBroker.env === 'prod') {
      prodConfirm = {
        title: 'Confirm Publish to Production',
        warnBody: `You are publishing live to ${activeBroker.name} (PROD). Review before sending.`,
        previewText: `Broker: ${activeBroker.name}\nTopic:  ${targetTopic}\nFlags:  QoS ${targetQos}${targetRetain ? ' · Retain' : ''} · ${targetHex ? 'HEX' : 'TEXT'}\n\n${targetPayload || '<empty>'}`,
        confirmLabel: 'Publish to PROD',
        onConfirm: () =>
          executePublish({
            brokerId: activeBroker.id,
            topic: targetTopic,
            payload: targetPayload,
            qos: targetQos,
            retain: targetRetain,
            hexMode: targetHex,
            confirmProd: true
          })
      };
      return;
    }

    void executePublish({
      brokerId: activeBroker.id,
      topic: targetTopic,
      payload: targetPayload,
      qos: targetQos,
      retain: targetRetain,
      hexMode: targetHex,
      confirmProd: false
    });
  }

  function handleClearRetained(topic: string) {
    if (!activeBroker) return;
    if (activeBroker.readOnly) {
      showToast('Broker is read-only');
      return;
    }

    const broker = activeBroker;
    const isProd = broker.env === 'prod';
    const runClear = async () => {
      try {
        await bridge.clearRetained(broker.id, topic, true);
        showToast(`Cleared retained on ${topic}`);
      } catch (err) {
        showToast(`Clear retained failed: ${String(err)}`);
      }
    };

    // ALWAYS confirm before clearing a retained message (strict backend guard requires confirmProd: true)
    prodConfirm = {
      title: isProd ? 'Clear Retained on Production' : 'Clear Retained Message',
      warnTitle: isProd ? 'Production broker guard' : 'Confirm retained clear',
      warnBody: isProd
        ? `This will permanently remove the retained message on ${broker.name} (PROD) for all subscribers.`
        : `This will publish an empty retained payload (QoS 1) on ${broker.name} to remove the retained message.`,
      previewText: `Broker: ${broker.name} (${broker.env.toUpperCase()})\nTopic:  ${topic}\nAction: Publish empty retained payload (QoS 1)`,
      confirmLabel: isProd ? 'Clear Retained on PROD' : 'Clear Retained',
      isProd,
      onConfirm: runClear
    };
  }

  function handleResend(msg: MessageRecord) {
    pubTopic = msg.topic;
    pubQos = msg.qos;
    pubRetain = msg.retain;
    if (msg.encoding === 'binary') {
      pubHexMode = true;
      pubPayload = bytesToHex(base64ToBytes(msg.payloadText));
    } else {
      pubHexMode = false;
      const p = tryParseJson(msg.payloadText);
      pubPayload = p.ok ? JSON.stringify(p.value, null, 2) : msg.payloadText;
    }
    composerCollapsed = false;
    requestAnimationFrame(() => pubTextareaRef?.focus());
    showToast(`Loaded ${msg.topic} into composer`);
  }

  function handleLoadPreset(preset: PublishPreset, runImmediately = false) {
    pubTopic = preset.topic;
    pubPayload = preset.payload;
    pubQos = preset.qos;
    pubRetain = preset.retain;
    pubHexMode = preset.hexMode;
    composerCollapsed = false;
    if (runImmediately) {
      triggerPublish({
        topic: preset.topic,
        payload: preset.payload,
        qos: preset.qos,
        retain: preset.retain,
        hexMode: preset.hexMode
      });
    } else {
      showToast(`Loaded preset: ${preset.name}`);
    }
  }

  async function handleSavePreset(name: string) {
    if (!activeBroker) return;
    try {
      await bridge.savePreset({
        id: `p-${Date.now()}`,
        brokerId: activeBroker.id,
        name,
        topic: pubTopic.trim() || 'topic/command',
        payload: pubPayload,
        qos: pubQos,
        retain: pubRetain,
        hexMode: pubHexMode
      });
      presets = await bridge.listPresets(activeBroker.id);
      showToast(`Saved preset: ${name}`);
    } catch (err) {
      showToast(`Save preset failed: ${String(err)}`);
    }
  }

  async function handleDeletePreset(presetId: string) {
    try {
      await bridge.deletePreset(presetId);
      presets = await bridge.listPresets(activeBroker?.id ?? null);
      showToast('Deleted preset');
    } catch (err) {
      showToast(`Delete preset failed: ${String(err)}`);
    }
  }

  async function handleSaveBroker(config: BrokerConfig, password: string | null) {
    try {
      const saved = await bridge.saveBroker(config, password);
      brokers = await bridge.listBrokers();
      brokerModalOpen = false;
      editingBroker = null;
      await switchBroker(saved.id);
      await bridge.connectBroker(saved.id);
      showToast(`Saved ${saved.name}`);
    } catch (err) {
      showToast(`Save broker failed: ${String(err)}`);
    }
  }

  async function handleDeleteBroker(brokerId: string) {
    try {
      await bridge.deleteBroker(brokerId);
      brokers = await bridge.listBrokers();
      brokerModalOpen = false;
      editingBroker = null;
      if (brokers.length > 0) {
        await switchBroker(brokers[0].id);
      } else {
        activeBrokerId = null;
        frame = null;
      }
      showToast('Broker deleted');
    } catch (err) {
      showToast(`Delete broker failed: ${String(err)}`);
    }
  }

  async function handleImportMqttx(jsonContent: string) {
    try {
      const imported = await bridge.importMqttxJson(jsonContent);
      brokers = await bridge.listBrokers();
      importModalOpen = false;
      if (imported.length > 0) {
        await switchBroker(imported[0].id);
      }
      showToast(`Imported ${imported.length} broker${imported.length === 1 ? '' : 's'} from MQTTX`);
    } catch (err) {
      showToast(`MQTTX import failed: ${String(err)}`);
    }
  }

  function handleGlobalKeydown(e: KeyboardEvent) {
    const mod = e.ctrlKey || e.metaKey;
    const key = e.key.toLowerCase();
    const tag = (document.activeElement?.tagName ?? '').toLowerCase();
    const typing = tag === 'input' || tag === 'textarea' || tag === 'select';

    // CRITICAL WebKitGTK Guard: prevent browser reload (Ctrl+R) & print dialog (Ctrl+P)!
    if (mod && !e.shiftKey && key === 'r') {
      e.preventDefault();
      if (frame?.inspector?.latest) {
        handleResend(frame.inspector.latest);
      }
      return;
    }

    if (mod && !e.shiftKey && key === 'p') {
      e.preventDefault();
      composerCollapsed = !composerCollapsed;
      return;
    }

    if (mod && key === 'k') {
      e.preventDefault();
      cmdOpen = !cmdOpen;
      return;
    }

    if (cmdOpen) return;

    if (e.key === 'Escape') {
      if (brokerModalOpen || subModalOpen || importModalOpen || prodConfirm) {
        brokerModalOpen = false;
        subModalOpen = false;
        importModalOpen = false;
        prodConfirm = null;
      } else if (filterQuery.trim().length > 0) {
        filterQuery = '';
      }
      return;
    }

    if (mod && e.shiftKey && e.code === 'Space') {
      e.preventDefault();
      void handleTogglePause();
      return;
    }

    if (mod && e.shiftKey && key === 'p') {
      e.preventDefault();
      const next = !settings.privacyMode;
      void persistSettings({ privacyMode: next });
      showToast(next ? 'Privacy Mode enabled' : 'Privacy Mode disabled');
      return;
    }

    if (mod && e.shiftKey && key === 'l') {
      e.preventDefault();
      const nextTheme = theme === 'dark' ? 'light' : 'dark';
      void persistSettings({ theme: nextTheme });
      showToast(`Switched to ${nextTheme} theme`);
      return;
    }

    if (mod && !e.shiftKey && key === 'l') {
      e.preventDefault();
      clearedStreamBeforeTs = Date.now();
      filterQuery = '';
      showToast('Cleared stream view');
      return;
    }

    if (mod && !e.shiftKey && key === 'b') {
      e.preventDefault();
      sidebarHidden = !sidebarHidden;
      return;
    }

    if (mod && key === '1') {
      e.preventDefault();
      middleMode = 'tree';
      return;
    }

    if (mod && key === '2') {
      e.preventDefault();
      middleMode = 'stream';
      return;
    }

    if (mod && e.key === 'Enter') {
      e.preventDefault();
      triggerPublish();
      return;
    }

    if (e.altKey && !mod && /^[1-9]$/.test(e.key)) {
      const idx = Number(e.key) - 1;
      if (brokers[idx]) {
        e.preventDefault();
        void switchBroker(brokers[idx].id);
      }
      return;
    }

    if (!typing && e.key === '/') {
      e.preventDefault();
      filterInputRef?.focus();
      return;
    }

    if (!typing && e.code === 'Space') {
      e.preventDefault();
      void handleTogglePause();
    }
  }

  onMount(() => {
    const clock = setInterval(() => {
      nowMs = Date.now();
    }, 1000);

    void (async () => {
      try {
        settings = await bridge.getSettings();
        brokers = await bridge.listBrokers();
        const initialId =
          settings.activeBrokerId && brokers.some((b) => b.id === settings.activeBrokerId)
            ? settings.activeBrokerId
            : brokers[0]?.id ?? null;
        if (initialId) {
          await switchBroker(initialId);
        }
      } catch (err) {
        showToast(`Startup error: ${String(err)}`);
      } finally {
        initialized = true;
      }
    })();

    return () => {
      clearInterval(clock);
      unsubFrames?.();
    };
  });
</script>

<svelte:window onkeydown={handleGlobalKeydown} />

<div class={['app', settings.privacyMode && 'privacy-on']}>
  <Sidebar
    hidden={sidebarHidden}
    {brokers}
    {activeBroker}
    stats={frame?.stats ?? null}
    tree={frame?.tree ?? []}
    streamTail={visibleStream}
    {selectedTopic}
    {middleMode}
    {filterQuery}
    {filterError}
    filterSynced={syncedFilterQuery === filterQuery.trim()}
    privacyMode={settings.privacyMode}
    {theme}
    {nowMs}
    bind:filterInputRef
    onSelectBroker={switchBroker}
    onToggleConnection={handleToggleConnection}
    onReconnect={handleReconnect}
    onOpenNewBroker={() => {
      editingBroker = null;
      brokerModalOpen = true;
    }}
    onOpenEditBroker={(b) => {
      editingBroker = b;
      brokerModalOpen = true;
    }}
    onOpenImportMqttx={() => (importModalOpen = true)}
    onOpenSubModal={() => (subModalOpen = true)}
    onAddSubscription={handleAddSubscription}
    onRemoveSubscription={handleRemoveSubscription}
    onFilterChange={(q) => (filterQuery = q)}
    onTogglePause={handleTogglePause}
    onModeChange={(m) => (middleMode = m)}
    onSelectTopic={handleSelectTopic}
    onClearStream={() => {
      clearedStreamBeforeTs = Date.now();
      showToast('Cleared stream view');
    }}
    onTogglePrivacy={() => {
      const next = !settings.privacyMode;
      void persistSettings({ privacyMode: next });
      showToast(next ? 'Privacy Mode enabled' : 'Privacy Mode disabled');
    }}
    onToggleTheme={() => {
      const next = theme === 'dark' ? 'light' : 'dark';
      void persistSettings({ theme: next });
    }}
  />

  <main class="main">
    {#if initialized && brokers.length === 0}
      <Onboarding
        {connectingLocal}
        onConnectLocal={handleConnectLocalBroker}
        onAddCustomBroker={() => {
          editingBroker = null;
          brokerModalOpen = true;
        }}
        onImportMqttx={() => (importModalOpen = true)}
      />
    {:else}
      <Inspector
        inspector={frame?.inspector ?? null}
        {activeBroker}
        stats={frame?.stats ?? null}
        privacyMode={settings.privacyMode}
        {nowMs}
        onResend={handleResend}
        onClearRetained={handleClearRetained}
        onToggleComposer={() => (composerCollapsed = !composerCollapsed)}
        onOpenCommandPalette={() => (cmdOpen = true)}
        onEnableHistory={handleEnableHistory}
        onToast={showToast}
      />

      <PublishBar
        {activeBroker}
        {presets}
        collapsed={composerCollapsed}
        topic={pubTopic}
        payload={pubPayload}
        qos={pubQos}
        retain={pubRetain}
        hexMode={pubHexMode}
        seqPreview={pubSeqPreview}
        bind:textareaRef={pubTextareaRef}
        onToggleCollapsed={() => (composerCollapsed = !composerCollapsed)}
        onTopicChange={(v) => (pubTopic = v)}
        onPayloadChange={(v) => (pubPayload = v)}
        onQosChange={(v) => (pubQos = v)}
        onRetainChange={(v) => (pubRetain = v)}
        onHexModeChange={(v) => (pubHexMode = v)}
        onPublish={() => triggerPublish()}
        onLoadPreset={(p) => handleLoadPreset(p, false)}
        onSavePreset={handleSavePreset}
        onDeletePreset={handleDeletePreset}
        onToast={showToast}
      />
    {/if}
  </main>
</div>

<CommandPalette
  open={cmdOpen}
  {brokers}
  {activeBroker}
  tree={frame?.tree ?? []}
  {presets}
  paused={frame?.stats.paused ?? false}
  {theme}
  privacyMode={settings.privacyMode}
  {middleMode}
  onClose={() => (cmdOpen = false)}
  onSelectTopic={handleSelectTopic}
  onSelectBroker={switchBroker}
  onTogglePause={handleTogglePause}
  onToggleTheme={() => {
    const next = theme === 'dark' ? 'light' : 'dark';
    void persistSettings({ theme: next });
  }}
  onTogglePrivacy={() => {
    const next = !settings.privacyMode;
    void persistSettings({ privacyMode: next });
    showToast(next ? 'Privacy Mode enabled' : 'Privacy Mode disabled');
  }}
  onModeChange={(m) => (middleMode = m)}
  onOpenNewBroker={() => {
    editingBroker = null;
    brokerModalOpen = true;
  }}
  onOpenSubModal={() => (subModalOpen = true)}
  onOpenImportMqttx={() => (importModalOpen = true)}
  onRunPreset={(p) => handleLoadPreset(p, true)}
/>

<Modals
  {brokerModalOpen}
  {editingBroker}
  {subModalOpen}
  {activeBroker}
  {importModalOpen}
  {prodConfirm}
  keyringEphemeral={Boolean(frame?.stats.keyringEphemeral)}
  onCloseBrokerModal={() => {
    brokerModalOpen = false;
    editingBroker = null;
  }}
  onSaveBroker={handleSaveBroker}
  onDeleteBroker={handleDeleteBroker}
  onCloseSubModal={() => (subModalOpen = false)}
  onAddSubscription={handleAddSubscription}
  onRemoveSubscription={handleRemoveSubscription}
  onCloseImportModal={() => (importModalOpen = false)}
  onImportMqttx={handleImportMqttx}
  onCloseProdConfirm={() => (prodConfirm = null)}
/>

<div class="toasts">
  {#each toasts as t (t.id)}
    <div class="toast">{t.text}</div>
  {/each}
</div>
