<script lang="ts">
  import type {
    BrokerConfig,
    BrokerEnvironment,
    MqttVersion,
    ProtocolScheme,
    SubscriptionSpec
  } from '../lib/types';

  export interface ProdConfirmPayload {
    title: string;
    warnTitle?: string;
    warnBody: string;
    previewText: string;
    confirmLabel: string;
    isProd?: boolean;
    onConfirm: () => void | Promise<void>;
  }

  interface Props {
    brokerModalOpen: boolean;
    editingBroker: BrokerConfig | null;
    subModalOpen: boolean;
    activeBroker: BrokerConfig | null;
    importModalOpen: boolean;
    prodConfirm: ProdConfirmPayload | null;
    keyringEphemeral?: boolean;
    onCloseBrokerModal: () => void;
    onSaveBroker: (config: BrokerConfig, password: string | null) => void;
    onDeleteBroker: (brokerId: string) => void;
    onCloseSubModal: () => void;
    onAddSubscription: (spec: SubscriptionSpec) => void;
    onRemoveSubscription: (topic: string) => void;
    onCloseImportModal: () => void;
    onImportMqttx: (jsonContent: string) => void;
    onCloseProdConfirm: () => void;
  }

  let {
    brokerModalOpen,
    editingBroker,
    subModalOpen,
    activeBroker,
    importModalOpen,
    prodConfirm,
    keyringEphemeral = false,
    onCloseBrokerModal,
    onSaveBroker,
    onDeleteBroker,
    onCloseSubModal,
    onAddSubscription,
    onRemoveSubscription,
    onCloseImportModal,
    onImportMqttx,
    onCloseProdConfirm
  }: Props = $props();

  // Add/Edit Broker form state
  let bName = $state('');
  let bScheme = $state<ProtocolScheme>('mqtts');
  let bHost = $state('');
  let bPort = $state(8883);
  let bWsPath = $state('');
  let bClientId = $state('');
  let bUsername = $state('');
  let bPassword = $state('');
  let bMqttVersion = $state<MqttVersion>('5.0');
  let bKeepAlive = $state(60);
  let bCleanSession = $state(true);
  let bEnv = $state<BrokerEnvironment>('dev');
  let bReadOnly = $state(false);
  let bAllowInsecureTls = $state(false);
  let bPersistHistory = $state(false);
  let bCaCert = $state('');
  let bClientCert = $state('');
  let bClientKey = $state('');
  let bPinnedSha = $state('');
  let showAdvancedTls = $state(false);

  $effect(() => {
    if (brokerModalOpen) {
      if (editingBroker) {
        bName = editingBroker.name;
        bScheme = editingBroker.scheme;
        bHost = editingBroker.host;
        bPort = editingBroker.port;
        bWsPath = editingBroker.wsPath ?? '';
        bClientId = editingBroker.clientId;
        bUsername = editingBroker.username ?? '';
        bPassword = '';
        bMqttVersion = editingBroker.mqttVersion;
        bKeepAlive = editingBroker.keepAliveSecs;
        bCleanSession = editingBroker.cleanSession;
        bEnv = editingBroker.env;
        bReadOnly = editingBroker.readOnly;
        bAllowInsecureTls = editingBroker.allowInsecureTls;
        bPersistHistory = editingBroker.persistHistory;
        bCaCert = editingBroker.caCertPath ?? '';
        bClientCert = editingBroker.clientCertPath ?? '';
        bClientKey = editingBroker.clientKeyPath ?? '';
        bPinnedSha = editingBroker.pinnedCertSha256 ?? '';
        showAdvancedTls = Boolean(
          editingBroker.caCertPath ||
            editingBroker.clientCertPath ||
            editingBroker.pinnedCertSha256
        );
      } else {
        bName = '';
        bScheme = 'mqtts';
        bHost = '';
        bPort = 8883;
        bWsPath = '';
        bClientId = `mote-${Math.random().toString(16).slice(2, 8)}`;
        bUsername = '';
        bPassword = '';
        bMqttVersion = '5.0';
        bKeepAlive = 60;
        bCleanSession = true;
        bEnv = 'dev';
        bReadOnly = false;
        bAllowInsecureTls = false;
        bPersistHistory = false;
        bCaCert = '';
        bClientCert = '';
        bClientKey = '';
        bPinnedSha = '';
        showAdvancedTls = false;
      }
    }
  });

  function onSchemeChange(val: ProtocolScheme) {
    bScheme = val;
    if (!editingBroker) {
      if (val === 'mqtt') bPort = 1883;
      else if (val === 'mqtts') bPort = 8883;
      else if (val === 'ws') bPort = 8083;
      else if (val === 'wss') bPort = 8084;
    }
  }

  function submitBroker(e: SubmitEvent) {
    e.preventDefault();
    if (!bName.trim() || !bHost.trim()) return;
    const id = editingBroker?.id ?? `b-${Date.now()}`;
    const config: BrokerConfig = {
      id,
      name: bName.trim(),
      scheme: bScheme,
      host: bHost.trim(),
      port: Number(bPort) || 1883,
      wsPath: bWsPath.trim() || null,
      clientId: bClientId.trim() || `mote-${id.slice(-6)}`,
      username: bUsername.trim() || null,
      secretRef: bPassword
        ? `mote/${id}`
        : editingBroker?.secretRef ?? null,
      mqttVersion: bMqttVersion,
      keepAliveSecs: Number(bKeepAlive) || 60,
      cleanSession: bCleanSession,
      env: bEnv,
      readOnly: bReadOnly,
      allowInsecureTls: bAllowInsecureTls,
      caCertPath: bCaCert.trim() || null,
      clientCertPath: bClientCert.trim() || null,
      clientKeyPath: bClientKey.trim() || null,
      pinnedCertSha256: bPinnedSha.trim() || null,
      persistHistory: bPersistHistory,
      will: editingBroker?.will ?? null,
      subscriptions:
        editingBroker?.subscriptions ?? [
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
    onSaveBroker(config, bPassword ? bPassword : null);
  }

  // Subscription Manager modal state
  let subTopic = $state('');
  let subQos = $state(1);
  let subNoLocal = $state(false);
  let subRetainAsPub = $state(false);
  let subRetainHandling = $state(0);

  function submitSubModal(e: SubmitEvent) {
    e.preventDefault();
    const topic = subTopic.trim();
    if (!topic) return;
    onAddSubscription({
      id: `sub-${Date.now()}`,
      topic,
      qos: Number(subQos),
      noLocal: subNoLocal,
      retainAsPublished: subRetainAsPub,
      retainHandling: Number(subRetainHandling),
      enabled: true
    });
    subTopic = '';
  }

  // MQTTX Import modal state
  let importJsonText = $state('');
  let importFileName = $state('');
  let importError = $state('');

  const confirmIsProd = $derived(prodConfirm ? prodConfirm.isProd !== false : true);

  const importPreview = $derived.by(() => {
    if (!importJsonText.trim()) return null;
    try {
      const parsed = JSON.parse(importJsonText) as {
        connections?: unknown[];
        subscriptions?: unknown[];
      };
      if (Array.isArray(parsed.connections)) {
        return {
          ok: true,
          connections: parsed.connections.length,
          subscriptions: Array.isArray(parsed.subscriptions) ? parsed.subscriptions.length : 0
        };
      }
      if (Array.isArray(parsed)) {
        return { ok: true, connections: parsed.length, subscriptions: 0 };
      }
      return { ok: false, connections: 0, subscriptions: 0 };
    } catch {
      return { ok: false, connections: 0, subscriptions: 0 };
    }
  });

  function handleFileSelect(e: Event) {
    const input = e.currentTarget as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    importFileName = file.name;
    importError = '';
    const reader = new FileReader();
    reader.onload = () => {
      importJsonText = typeof reader.result === 'string' ? reader.result : '';
    };
    reader.onerror = () => {
      importError = 'Failed to read selected file';
    };
    reader.readAsText(file);
  }

  function submitImport() {
    if (!importPreview?.ok) {
      importError = 'Invalid MQTTX JSON format (expected { "connections": [...] })';
      return;
    }
    onImportMqttx(importJsonText);
    importJsonText = '';
    importFileName = '';
    importError = '';
  }
</script>

<!-- 1. Add / Edit Broker Modal -->
{#if brokerModalOpen}
  <div class="modal-backdrop" role="presentation" onclick={onCloseBrokerModal}>
    <div
      class="modal-card"
      style="width:500px;"
      role="dialog"
      tabindex="-1"
      aria-label={editingBroker ? 'Edit Broker' : 'Add Broker'}
      onclick={(e) => e.stopPropagation()}
      onkeydown={(e) => e.stopPropagation()}
    >
      <div class="modal-head">
        <span class="modal-title">{editingBroker ? 'Edit Broker' : 'Add Broker'}</span>
        <button type="button" class="icon-btn" aria-label="Close" onclick={onCloseBrokerModal}>
          <svg class="ico ico-sm" viewBox="0 0 24 24">
            <path d="M18 6 6 18" />
            <path d="m6 6 12 12" />
          </svg>
        </button>
      </div>

      <form onsubmit={submitBroker}>
        <div class="modal-body">
          <div class="form-grid">
            <div class="field full">
              <label for="b-name">Name</label>
              <input id="b-name" type="text" bind:value={bName} placeholder="e.g. SmartRack Prod" required />
            </div>

            <div class="field">
              <label for="b-scheme">Protocol</label>
              <select
                id="b-scheme"
                value={bScheme}
                onchange={(e) => onSchemeChange((e.currentTarget as HTMLSelectElement).value as ProtocolScheme)}
              >
                <option value="mqtts">mqtts:// (TLS)</option>
                <option value="mqtt">mqtt:// (TCP)</option>
                <option value="wss">wss:// (WS TLS)</option>
                <option value="ws">ws:// (WS)</option>
              </select>
            </div>

            <div class="field">
              <label for="b-ver">MQTT Version</label>
              <select id="b-ver" bind:value={bMqttVersion}>
                <option value="5.0">5.0</option>
                <option value="3.1.1">3.1.1</option>
              </select>
            </div>

            <div class="field">
              <label for="b-host">Host</label>
              <input id="b-host" type="text" class="mono" bind:value={bHost} placeholder="10.8.1.84" required />
            </div>

            <div class="field">
              <label for="b-port">Port</label>
              <input id="b-port" type="number" class="mono" bind:value={bPort} required />
            </div>

            {#if bScheme === 'ws' || bScheme === 'wss'}
              <div class="field full">
                <label for="b-wspath">WebSocket Path</label>
                <input id="b-wspath" type="text" class="mono" bind:value={bWsPath} placeholder="/mqtt" />
              </div>
            {/if}

            <div class="field">
              <label for="b-client">Client ID</label>
              <input id="b-client" type="text" class="mono" bind:value={bClientId} />
            </div>

            <div class="field">
              <label for="b-env">Environment</label>
              <select id="b-env" bind:value={bEnv}>
                <option value="dev">Dev</option>
                <option value="staging">Staging</option>
                <option value="prod">Prod (Confirm Guard)</option>
              </select>
            </div>

            <div class="field">
              <label for="b-user">Username (Optional)</label>
              <input id="b-user" type="text" class="mono sensitive" bind:value={bUsername} placeholder="iot-client" />
            </div>

            <div class="field">
              <label for="b-pass">Password ({keyringEphemeral ? 'Session-only' : 'OS Keyring'})</label>
              <input
                id="b-pass"
                type="password"
                class="mono"
                bind:value={bPassword}
                placeholder={
                  editingBroker?.secretRef
                    ? '•••••••• (unchanged)'
                    : keyringEphemeral
                      ? 'kept in memory only'
                      : 'stored in keyring'
                }
              />
            </div>

            {#if keyringEphemeral}
              <div class="field full">
                <div class="keyring-notice">
                  Session-only secrets (OS keyring unavailable) — passwords are kept in memory for this session and are never written to disk.
                </div>
              </div>
            {/if}

            <div class="field full">
              <div class="check-row">
                <label class="check-label">
                  <input type="checkbox" bind:checked={bCleanSession} />
                  <span>Clean Session</span>
                </label>
                <label class="check-label">
                  <input type="checkbox" bind:checked={bReadOnly} />
                  <span>Read-Only</span>
                </label>
                <label class="check-label">
                  <input type="checkbox" bind:checked={bAllowInsecureTls} />
                  <span>Allow Self-Signed TLS</span>
                </label>
                <label class="check-label">
                  <input type="checkbox" bind:checked={bPersistHistory} />
                  <span>Persist History (SQLite)</span>
                </label>
              </div>
            </div>

            <div class="field full">
              <button
                type="button"
                class="quiet-link"
                style="text-align:left;"
                onclick={() => (showAdvancedTls = !showAdvancedTls)}
              >
                {showAdvancedTls ? '▾ Hide TLS Certificates & Keep-Alive' : '▸ TLS Certificates, Pinning & Keep-Alive'}
              </button>
            </div>

            {#if showAdvancedTls}
              <div class="field">
                <label for="b-ka">Keep Alive (secs)</label>
                <input id="b-ka" type="number" class="mono" bind:value={bKeepAlive} />
              </div>
              <div class="field">
                <label for="b-pin">Pinned Cert SHA-256</label>
                <input id="b-pin" type="text" class="mono" bind:value={bPinnedSha} placeholder="optional hex digest" />
              </div>
              <div class="field full">
                <label for="b-ca">CA Certificate Path</label>
                <input id="b-ca" type="text" class="mono" bind:value={bCaCert} placeholder="/path/to/ca.crt" />
              </div>
              <div class="field">
                <label for="b-ccert">Client Cert (mTLS)</label>
                <input id="b-ccert" type="text" class="mono" bind:value={bClientCert} placeholder="/path/to/client.crt" />
              </div>
              <div class="field">
                <label for="b-ckey">Client Key (mTLS)</label>
                <input id="b-ckey" type="text" class="mono" bind:value={bClientKey} placeholder="/path/to/client.key" />
              </div>
            {/if}
          </div>
        </div>

        <div class="modal-foot" style="justify-content: space-between;">
          <div>
            {#if editingBroker}
              <button
                type="button"
                class="text-btn danger"
                onclick={() => onDeleteBroker(editingBroker.id)}
              >
                Delete Broker
              </button>
            {/if}
          </div>
          <div style="display:flex;gap:8px;">
            <button type="button" class="text-btn" onclick={onCloseBrokerModal}>Cancel</button>
            <button type="submit" class="btn-mono">
              {editingBroker ? 'Save Changes' : 'Add & Connect'}
            </button>
          </div>
        </div>
      </form>
    </div>
  </div>
{/if}

<!-- 2. Subscription Manager Modal -->
{#if subModalOpen && activeBroker}
  <div class="modal-backdrop" role="presentation" onclick={onCloseSubModal}>
    <div
      class="modal-card"
      style="width:480px;"
      role="dialog"
      tabindex="-1"
      aria-label="Manage Subscriptions"
      onclick={(e) => e.stopPropagation()}
      onkeydown={(e) => e.stopPropagation()}
    >
      <div class="modal-head">
        <span class="modal-title">Subscriptions — {activeBroker.name}</span>
        <button type="button" class="icon-btn" aria-label="Close" onclick={onCloseSubModal}>
          <svg class="ico ico-sm" viewBox="0 0 24 24">
            <path d="M18 6 6 18" />
            <path d="m6 6 12 12" />
          </svg>
        </button>
      </div>

      <div class="modal-body">
        <form onsubmit={submitSubModal} class="form-grid">
          <div class="field full">
            <label for="sub-m-topic">Topic Filter (+ and # supported)</label>
            <input
              id="sub-m-topic"
              type="text"
              class="mono"
              bind:value={subTopic}
              placeholder="smartrack/+/telemetry"
              required
            />
          </div>
          <div class="field">
            <label for="sub-m-qos">QoS</label>
            <select id="sub-m-qos" bind:value={subQos}>
              <option value={0}>QoS 0</option>
              <option value={1}>QoS 1</option>
              <option value={2}>QoS 2</option>
            </select>
          </div>
          <div class="field">
            <label for="sub-m-rh">v5 Retain Handling</label>
            <select id="sub-m-rh" bind:value={subRetainHandling}>
              <option value={0}>0 — Send on subscribe</option>
              <option value={1}>1 — Only if new sub</option>
              <option value={2}>2 — Do not send retained</option>
            </select>
          </div>
          <div class="field full">
            <div class="check-row" style="justify-content:space-between;">
              <div class="check-row">
                <label class="check-label">
                  <input type="checkbox" bind:checked={subNoLocal} />
                  <span>v5 No Local</span>
                </label>
                <label class="check-label">
                  <input type="checkbox" bind:checked={subRetainAsPub} />
                  <span>v5 Retain As Published</span>
                </label>
              </div>
              <button type="submit" class="btn-mono">Subscribe</button>
            </div>
          </div>
        </form>

        <div class="pop-sep"></div>

        <div style="display:flex;flex-direction:column;gap:4px;max-height:200px;overflow-y:auto;">
          {#if activeBroker.subscriptions.length === 0}
            <div class="empty-msg" style="padding:18px;">No active subscriptions</div>
          {:else}
            {#each activeBroker.subscriptions as s (s.id || s.topic)}
              <div class="sub-row">
                <span>{s.topic}</span>
                <span style="display:inline-flex;align-items:center;gap:8px;color:var(--text-muted);">
                  <span>Q{s.qos}{s.noLocal ? ' · NL' : ''}{s.retainAsPublished ? ' · RAP' : ''}</span>
                  <button
                    type="button"
                    class="text-btn danger"
                    style="height:24px;padding:0 6px;"
                    onclick={() => onRemoveSubscription(s.topic)}
                  >
                    Remove
                  </button>
                </span>
              </div>
            {/each}
          {/if}
        </div>
      </div>

      <div class="modal-foot">
        <button type="button" class="text-btn" onclick={onCloseSubModal}>Done</button>
      </div>
    </div>
  </div>
{/if}

<!-- 3. MQTTX JSON Import Modal -->
{#if importModalOpen}
  <div class="modal-backdrop" role="presentation" onclick={onCloseImportModal}>
    <div
      class="modal-card"
      style="width:500px;"
      role="dialog"
      tabindex="-1"
      aria-label="Import from MQTTX JSON"
      onclick={(e) => e.stopPropagation()}
      onkeydown={(e) => e.stopPropagation()}
    >
      <div class="modal-head">
        <span class="modal-title">Import from MQTTX JSON</span>
        <button type="button" class="icon-btn" aria-label="Close" onclick={onCloseImportModal}>
          <svg class="ico ico-sm" viewBox="0 0 24 24">
            <path d="M18 6 6 18" />
            <path d="m6 6 12 12" />
          </svg>
        </button>
      </div>

      <div class="modal-body">
        <div class="field">
          <label for="mqttx-file">Select MQTTX backup JSON file</label>
          <input id="mqttx-file" type="file" accept=".json,application/json" onchange={handleFileSelect} />
          {#if importFileName}
            <span class="pop-item-sub">Loaded: {importFileName}</span>
          {/if}
        </div>

        <div class="field">
          <label for="mqttx-raw">Or paste MQTTX export JSON</label>
          <textarea
            id="mqttx-raw"
            class="mono"
            bind:value={importJsonText}
            placeholder={'{ "connections": [...], "subscriptions": [...] }'}
          ></textarea>
        </div>

        {#if importPreview?.ok}
          <div class="inline-notice" style="margin-bottom:0;">
            <span>
              Ready to import {importPreview.connections} broker{importPreview.connections === 1 ? '' : 's'}
              {#if importPreview.subscriptions > 0}
                · {importPreview.subscriptions} subscriptions
              {/if}
            </span>
          </div>
        {:else if importError}
          <div style="color:var(--red);font-size:12px;">{importError}</div>
        {/if}

        <div style="font-size:11.5px;color:var(--text-muted);line-height:1.45;">
          Passwords found in MQTTX backups are migrated straight into your OS Keyring and never written to Mote's JSON config. Remove plaintext backup files after importing.
        </div>
      </div>

      <div class="modal-foot">
        <button type="button" class="text-btn" onclick={onCloseImportModal}>Cancel</button>
        <button
          type="button"
          class="btn-mono"
          disabled={!importPreview?.ok}
          onclick={submitImport}
        >
          Import Brokers
        </button>
      </div>
    </div>
  </div>
{/if}

<!-- 4. Confirmation Modal (Strict PROD & Destructive Guard) -->
{#if prodConfirm}
  <div class="modal-backdrop" role="presentation" onclick={onCloseProdConfirm}>
    <div
      class="modal-card"
      style="width:440px;"
      role="dialog"
      tabindex="-1"
      aria-label={prodConfirm.title}
      onclick={(e) => e.stopPropagation()}
      onkeydown={(e) => e.stopPropagation()}
    >
      <div class="modal-head">
        <span class="modal-title">{prodConfirm.title}</span>
        <button type="button" class="icon-btn" aria-label="Close" onclick={onCloseProdConfirm}>
          <svg class="ico ico-sm" viewBox="0 0 24 24">
            <path d="M18 6 6 18" />
            <path d="m6 6 12 12" />
          </svg>
        </button>
      </div>

      <div class="modal-body">
        <div class={confirmIsProd ? 'prod-warning-box' : 'confirm-notice-box'}>
          <div class={confirmIsProd ? 'prod-warning-title' : 'confirm-notice-title'}>
            {prodConfirm.warnTitle ?? (confirmIsProd ? 'Production broker guard' : 'Confirm action')}
          </div>
          <div>{prodConfirm.warnBody}</div>
        </div>
        <div class="confirm-preview">{prodConfirm.previewText}</div>
      </div>

      <div class="modal-foot">
        <button type="button" class="text-btn" onclick={onCloseProdConfirm}>Cancel</button>
        <button
          type="button"
          class={confirmIsProd ? 'btn-danger-solid' : 'btn-mono'}
          onclick={() => {
            const fn = prodConfirm.onConfirm;
            onCloseProdConfirm();
            fn();
          }}
        >
          {prodConfirm.confirmLabel}
        </button>
      </div>
    </div>
  </div>
{/if}
