<script lang="ts">
  import type { BrokerConfig, PublishPreset, TopicNodeSnapshot } from '../lib/types';
  import { flattenLeafTopics } from '../lib/format';

  interface CommandItem {
    id: string;
    group: string;
    title: string;
    mono: boolean;
    sub: string;
    run: () => void;
  }

  interface Props {
    open: boolean;
    brokers: BrokerConfig[];
    activeBroker: BrokerConfig | null;
    tree: TopicNodeSnapshot[];
    presets: PublishPreset[];
    paused: boolean;
    theme: 'dark' | 'light';
    privacyMode: boolean;
    middleMode: 'tree' | 'stream';
    onClose: () => void;
    onSelectTopic: (topic: string) => void;
    onSelectBroker: (brokerId: string) => void;
    onTogglePause: () => void;
    onToggleTheme: () => void;
    onTogglePrivacy: () => void;
    onModeChange: (mode: 'tree' | 'stream') => void;
    onOpenNewBroker: () => void;
    onOpenSubModal: () => void;
    onOpenImportMqttx: () => void;
    onRunPreset: (preset: PublishPreset) => void;
  }

  let {
    open,
    brokers,
    activeBroker,
    tree,
    presets,
    paused,
    theme,
    privacyMode,
    middleMode,
    onClose,
    onSelectTopic,
    onSelectBroker,
    onTogglePause,
    onToggleTheme,
    onTogglePrivacy,
    onModeChange,
    onOpenNewBroker,
    onOpenSubModal,
    onOpenImportMqttx,
    onRunPreset
  }: Props = $props();

  let query = $state('');
  let activeIdx = $state(0);
  let inputEl = $state<HTMLInputElement | null>(null);

  $effect(() => {
    if (open) {
      query = '';
      activeIdx = 0;
      requestAnimationFrame(() => inputEl?.focus());
    }
  });

  const items = $derived.by<CommandItem[]>(() => {
    const q = query.trim().toLowerCase();
    const out: CommandItem[] = [];

    const leaves = flattenLeafTopics(tree);
    for (const leaf of leaves) {
      if (!q || leaf.fullTopic.toLowerCase().includes(q)) {
        out.push({
          id: `t:${leaf.fullTopic}`,
          group: `Topics (${activeBroker?.name ?? 'Broker'})`,
          title: leaf.fullTopic,
          mono: true,
          sub: leaf.retain ? 'retained' : `${leaf.messageCount} msgs`,
          run: () => onSelectTopic(leaf.fullTopic)
        });
      }
    }

    brokers.forEach((b, idx) => {
      if (!q || b.name.toLowerCase().includes(q)) {
        out.push({
          id: `b:${b.id}`,
          group: 'Switch Broker',
          title: b.name,
          mono: false,
          sub: idx < 9 ? `Alt+${idx + 1}` : b.env.toUpperCase(),
          run: () => onSelectBroker(b.id)
        });
      }
    });

    const actions: Array<Omit<CommandItem, 'group' | 'mono'>> = [
      {
        id: 'act:pause',
        title: paused ? 'Resume live updates' : 'Pause live updates',
        sub: 'Space',
        run: onTogglePause
      },
      {
        id: 'act:theme',
        title: `Switch to ${theme === 'dark' ? 'Light' : 'Dark'} theme`,
        sub: 'Theme',
        run: onToggleTheme
      },
      {
        id: 'act:privacy',
        title: `${privacyMode ? 'Disable' : 'Enable'} Privacy Mode`,
        sub: 'Ctrl+Shift+P',
        run: onTogglePrivacy
      },
      {
        id: 'act:mode',
        title: `Switch to ${middleMode === 'tree' ? 'Stream' : 'Tree'} view`,
        sub: middleMode === 'tree' ? 'Ctrl+2' : 'Ctrl+1',
        run: () => onModeChange(middleMode === 'tree' ? 'stream' : 'tree')
      },
      {
        id: 'act:sub',
        title: 'Manage topic subscriptions...',
        sub: '+ Sub',
        run: onOpenSubModal
      },
      {
        id: 'act:broker',
        title: 'Add new broker...',
        sub: 'Broker',
        run: onOpenNewBroker
      },
      {
        id: 'act:import',
        title: 'Import connections from MQTTX JSON...',
        sub: 'Import',
        run: onOpenImportMqttx
      }
    ];

    for (const a of actions) {
      if (!q || a.title.toLowerCase().includes(q)) {
        out.push({ ...a, group: 'Actions', mono: false });
      }
    }

    for (const p of presets) {
      if (!q || p.name.toLowerCase().includes(q) || p.topic.toLowerCase().includes(q)) {
        out.push({
          id: `p:${p.id}`,
          group: 'Run Preset',
          title: p.name,
          mono: false,
          sub: p.topic,
          run: () => onRunPreset(p)
        });
      }
    }

    return out;
  });

  $effect(() => {
    if (activeIdx >= items.length) {
      activeIdx = 0;
    }
  });

  function handleKeydown(e: KeyboardEvent) {
    if (!open) return;
    if (e.key === 'Escape') {
      e.preventDefault();
      onClose();
    } else if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (items.length > 0) activeIdx = (activeIdx + 1) % items.length;
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (items.length > 0) activeIdx = (activeIdx - 1 + items.length) % items.length;
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const chosen = items[activeIdx];
      onClose();
      chosen?.run();
    }
  }
</script>

{#if open}
  <div class="modal-backdrop" role="presentation" onclick={onClose}>
    <div
      class="modal-card"
      role="dialog"
      tabindex="-1"
      aria-label="Command Palette"
      onclick={(e) => e.stopPropagation()}
      onkeydown={(e) => e.stopPropagation()}
    >
      <div class="cmd-input-row">
        <svg class="ico ico-sm" style="color:var(--text-muted)" viewBox="0 0 24 24">
          <circle cx="11" cy="11" r="8" />
          <path d="m21 21-4.3-4.3" />
        </svg>
        <input
          bind:this={inputEl}
          type="text"
          class="cmd-input"
          placeholder="Jump to topic, broker, action, or preset..."
          autocomplete="off"
          bind:value={query}
          onkeydown={handleKeydown}
        />
        <span class="kbd">ESC</span>
      </div>

      <div class="cmd-list">
        {#if items.length === 0}
          <div class="empty-msg">No matching commands</div>
        {:else}
          {#each items as item, i (item.id)}
            {#if i === 0 || items[i - 1].group !== item.group}
              <div class="pop-section-label">{item.group}</div>
            {/if}
            <button
              type="button"
              class={['cmd-row', i === activeIdx && 'hl']}
              onmouseenter={() => (activeIdx = i)}
              onclick={() => {
                onClose();
                item.run();
              }}
            >
              <span class={['cmd-row-title', item.mono && 'mono']}>{item.title}</span>
              <span class="cmd-row-sub">{item.sub}</span>
            </button>
          {/each}
        {/if}
      </div>
    </div>
  </div>
{/if}
