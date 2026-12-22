<script lang="ts">
  import type { TopicNodeSnapshot } from '../lib/types';
  import { extractQuietMetric } from '../lib/format';
  import TopicTreeNode from './TopicTreeNode.svelte';

  interface Props {
    node: TopicNodeSnapshot;
    depth: number;
    selectedTopic: string | null;
    collapsedFolders: Set<string>;
    nowMs: number;
    onToggleFolder: (path: string) => void;
    onSelectTopic: (topic: string) => void;
  }

  let {
    node,
    depth,
    selectedTopic,
    collapsedFolders,
    nowMs,
    onToggleFolder,
    onSelectTopic
  }: Props = $props();

  const hasChildren = $derived(node.children.length > 0);
  const isLeaf = $derived(node.messageCount > 0 || node.isOverflow);
  const isCollapsed = $derived(collapsedFolders.has(node.fullTopic));
  const isSelected = $derived(selectedTopic === node.fullTopic);
  const isRecentlyUpdated = $derived(
    node.lastTsMs > 0 && nowMs - node.lastTsMs < 900 && node.msgPerSec > 0
  );
  const folderPad = $derived(8 + depth * 13);
  const leafPad = $derived(hasChildren ? folderPad + 14 : folderPad + 10);

  function countDescendants(n: TopicNodeSnapshot): number {
    let total = n.messageCount > 0 ? 1 : 0;
    for (const c of n.children) {
      total += countDescendants(c);
    }
    return total;
  }

  const branchCount = $derived(hasChildren ? countDescendants(node) : 0);
</script>

{#if hasChildren}
  <button
    type="button"
    class="tree-folder"
    style="padding-left: {folderPad}px;"
    onclick={() => onToggleFolder(node.fullTopic)}
  >
    <svg class={['ico ico-xs tree-chev', !isCollapsed && 'open']} viewBox="0 0 24 24">
      <path d="m9 18 6-6-6-6" />
    </svg>
    <span>{node.segment}</span>
    <span class="tree-count">{branchCount}</span>
  </button>

  {#if !isCollapsed}
    {#each node.children as child (child.fullTopic)}
      <TopicTreeNode
        node={child}
        depth={depth + 1}
        {selectedTopic}
        {collapsedFolders}
        {nowMs}
        {onToggleFolder}
        {onSelectTopic}
      />
    {/each}
  {/if}
{/if}

{#if isLeaf}
  <button
    type="button"
    class={['tree-leaf', isSelected && 'selected']}
    style="padding-left: {leafPad}px;"
    onclick={() => !node.isOverflow && onSelectTopic(node.fullTopic)}
    title={node.fullTopic}
  >
    <span class={['leaf-label', node.isOverflow && 'overflow']}>{node.segment}</span>
    {#if node.retain}
      <span class="leaf-r" title="Retained">R</span>
    {/if}
    <span class="leaf-right">
      <span>{extractQuietMetric(node)}</span>
      <span class={['update-dot', isRecentlyUpdated && 'on']}></span>
    </span>
  </button>
{/if}
