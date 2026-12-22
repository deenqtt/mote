<script lang="ts">
  import type { BrokerConfig, PublishPreset } from '../lib/types';
  import {
    byteLength,
    formatJsonPreservingMacros,
    parseHexString,
    previewMacros,
    tryParseJson
  } from '../lib/format';

  const TEMPLATE_VARS = [
    { token: '{{now}}', desc: 'Unix epoch ms' },
    { token: '{{timestamp}}', desc: 'Unix epoch ms' },
    { token: '{{iso_now}}', desc: 'ISO-8601 UTC' },
    { token: '{{uuid}}', desc: 'Random UUIDv4' },
    { token: '{{rand(20,85)}}', desc: 'Random float in range' },
    { token: '{{seq}}', desc: 'Auto-increment integer' }
  ];

  interface Props {
    activeBroker: BrokerConfig | null;
    presets: PublishPreset[];
    collapsed: boolean;
    topic: string;
    payload: string;
    qos: number;
    retain: boolean;
    hexMode: boolean;
    seqPreview: number;
    textareaRef?: HTMLTextAreaElement | null;
    onToggleCollapsed: () => void;
    onTopicChange: (val: string) => void;
    onPayloadChange: (val: string) => void;
    onQosChange: (val: number) => void;
    onRetainChange: (val: boolean) => void;
    onHexModeChange: (val: boolean) => void;
    onPublish: () => void;
    onLoadPreset: (preset: PublishPreset) => void;
    onSavePreset: (name: string) => void;
    onDeletePreset: (presetId: string) => void;
    onToast: (msg: string) => void;
  }

  let {
    activeBroker,
    presets,
    collapsed,
    topic,
    payload,
    qos,
    retain,
    hexMode,
    seqPreview,
    textareaRef = $bindable(null),
    onToggleCollapsed,
    onTopicChange,
    onPayloadChange,
    onQosChange,
    onRetainChange,
    onHexModeChange,
    onPublish,
    onLoadPreset,
    onSavePreset,
    onDeletePreset,
    onToast
  }: Props = $props();

  let presetsOpen = $state(false);
  let savingPreset = $state(false);
  let newPresetName = $state('');

  const statusText = $derived.by(() => {
    if (hexMode) {
      if (!payload.trim()) return 'Hex · 0 B';
      const bytes = parseHexString(payload);
      return bytes ? `Valid Hex · ${bytes.length} B` : 'Invalid Hex (use even hex digits)';
    }
    const bytes = byteLength(payload);
    if (!payload.trim()) return 'Empty · 0 B';
    // Non-mutating preview so typing NEVER increments seq
    const preview = previewMacros(payload, seqPreview);
    const parsed = tryParseJson(preview.text);
    const kind = parsed.ok ? 'Valid JSON' : 'Text';
    return preview.hasMacros ? `${kind} (macros) · ${bytes} B` : `${kind} · ${bytes} B`;
  });

  function insertMacro(token: string) {
    presetsOpen = false;
    const el = textareaRef;
    if (!el) {
      onPayloadChange(payload + token);
      return;
    }
    const start = el.selectionStart ?? payload.length;
    const end = el.selectionEnd ?? payload.length;
    const next = payload.slice(0, start) + token + payload.slice(end);
    onPayloadChange(next);
    requestAnimationFrame(() => {
      el.focus();
      el.selectionStart = el.selectionEnd = start + token.length;
    });
  }

  function handleFormatJson() {
    presetsOpen = false;
    if (hexMode) {
      onToast('Switch to JSON / Text mode to format JSON');
      return;
    }
    const res = formatJsonPreservingMacros(payload);
    if (!res.ok) {
      onToast('Payload is not valid JSON');
      return;
    }
    onPayloadChange(res.formatted);
  }

  function submitSavePreset(e: SubmitEvent) {
    e.preventDefault();
    const name = newPresetName.trim();
    if (!name) return;
    onSavePreset(name);
    newPresetName = '';
    savingPreset = false;
    presetsOpen = false;
  }
</script>

<svelte:window onclick={() => (presetsOpen = false)} />

<section class={['composer', collapsed && 'collapsed']}>
  <div class="composer-bar">
    <button
      type="button"
      class="icon-btn"
      title="Collapse / Expand Publish Composer (Ctrl+P)"
      style="width:24px;height:24px;"
      onclick={onToggleCollapsed}
    >
      <svg
        class="ico ico-xs"
        style="transform: rotate({collapsed ? -90 : 0}deg); transition: transform 0.12s;"
        viewBox="0 0 24 24"
      >
        <path d="m6 9 6 6 6-6" />
      </svg>
    </button>

    <input
      type="text"
      class="composer-topic"
      placeholder="topic/path"
      value={topic}
      oninput={(e) => onTopicChange((e.currentTarget as HTMLInputElement).value)}
    />

    <select
      class="compact-select"
      title="Quality of Service"
      value={String(qos)}
      onchange={(e) => onQosChange(Number((e.currentTarget as HTMLSelectElement).value))}
    >
      <option value="0">QoS 0</option>
      <option value="1">QoS 1</option>
      <option value="2">QoS 2</option>
    </select>

    <select
      class="compact-select"
      title="Payload encoding"
      value={hexMode ? 'hex' : 'text'}
      onchange={(e) => onHexModeChange((e.currentTarget as HTMLSelectElement).value === 'hex')}
    >
      <option value="text">JSON / Text</option>
      <option value="hex">Hex</option>
    </select>

    <button
      type="button"
      class="retain-toggle"
      title="MQTT Retain flag"
      onclick={() => onRetainChange(!retain)}
    >
      <span>Retain</span>
      <span class={['mini-switch', retain && 'on']}></span>
    </button>

    <button
      type="button"
      class="text-btn bordered"
      style="height:28px;"
      onclick={(e) => {
        e.stopPropagation();
        presetsOpen = !presetsOpen;
      }}
    >
      <span>Presets</span>
      <svg class="ico ico-xs" viewBox="0 0 24 24">
        <path d="m6 9 6 6 6-6" />
      </svg>
    </button>

    <button
      type="button"
      class="btn-mono"
      disabled={!activeBroker || activeBroker.readOnly}
      title={activeBroker?.readOnly ? 'Broker is read-only' : 'Publish message (Ctrl+Enter)'}
      onclick={onPublish}
    >
      <span>Publish</span>
    </button>

    {#if presetsOpen}
      <div class="popover presets-popover" role="menu" tabindex="-1" onclick={(e) => e.stopPropagation()} onkeydown={(e) => e.stopPropagation()}>
        <div class="pop-section-label">Saved Presets</div>
        {#if presets.length === 0}
          <div style="font-size:11.5px;color:var(--text-muted);padding:6px 8px;">No saved presets</div>
        {:else}
          {#each presets as p (p.id)}
            <div style="display:flex;align-items:center;gap:2px;">
              <button
                type="button"
                class="pop-item"
                onclick={() => {
                  presetsOpen = false;
                  onLoadPreset(p);
                }}
              >
                <div class="pop-item-col">
                  <span>{p.name}</span>
                  <span class="pop-item-sub">{p.topic} · Q{p.qos}</span>
                </div>
              </button>
              <button
                type="button"
                class="icon-btn"
                title="Delete preset"
                style="width:22px;height:22px;color:var(--text-muted);"
                onclick={() => onDeletePreset(p.id)}
              >
                <svg class="ico ico-xs" viewBox="0 0 24 24">
                  <path d="M18 6 6 18" />
                  <path d="m6 6 12 12" />
                </svg>
              </button>
            </div>
          {/each}
        {/if}

        {#if savingPreset}
          <form onsubmit={submitSavePreset} style="display:flex;gap:4px;padding:4px 6px;">
            <input
              bind:value={newPresetName}
              class="search-input"
              style="padding:0 8px;height:26px;"
              placeholder="Preset name..."
              required
            />
            <button type="submit" class="btn-mono" style="height:26px;padding:0 8px;font-size:11px;">
              Save
            </button>
          </form>
        {:else}
          <button
            type="button"
            class="pop-item"
            onclick={() => (savingPreset = true)}
          >
            <span>+ Save current as preset</span>
          </button>
        {/if}

        <div class="pop-sep"></div>
        <div class="pop-section-label">Insert Variable</div>
        {#each TEMPLATE_VARS as v (v.token)}
          <button type="button" class="pop-item" onclick={() => insertMacro(v.token)}>
            <span style="font-family:var(--font-mono);font-size:11.5px;">{v.token}</span>
            <span class="pop-item-sub">{v.desc}</span>
          </button>
        {/each}

        <div class="pop-sep"></div>
        <button type="button" class="pop-item" onclick={handleFormatJson}>
          <span>Format JSON</span>
          <span class="pop-item-sub">preserve macros</span>
        </button>
      </div>
    {/if}
  </div>

  <div class="composer-editor-wrap">
    <textarea
      bind:this={textareaRef}
      class="composer-textarea"
      spellcheck="false"
      placeholder={hexMode ? 'AA 55 01 10 ...' : '{"cmd": "ping", "ts": "{{iso_now}}"}'}
      value={payload}
      oninput={(e) => onPayloadChange((e.currentTarget as HTMLTextAreaElement).value)}
    ></textarea>
  </div>

  <div class="composer-foot">
    <span>
      {#if activeBroker?.readOnly}
        <span class="dot dot-warn" style="margin-right:6px;"></span>Read-only broker — publishing disabled
      {:else if activeBroker?.env === 'prod'}
        <span class="dot dot-warn" style="margin-right:6px;"></span>PROD broker — confirmation prompt on publish · Ctrl+Enter
      {:else}
        Ctrl+Enter to publish
      {/if}
    </span>
    <span>{statusText}</span>
  </div>
</section>
