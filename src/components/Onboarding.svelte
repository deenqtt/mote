<script lang="ts">
  interface Props {
    connectingLocal?: boolean;
    onConnectLocal: () => void | Promise<void>;
    onAddCustomBroker: () => void;
    onImportMqttx: () => void;
  }

  let {
    connectingLocal = false,
    onConnectLocal,
    onAddCustomBroker,
    onImportMqttx
  }: Props = $props();
</script>

<section class="onboarding" aria-label="Welcome to Mote">
  <div class="onboarding-card">
    <div class="onboarding-head">
      <div class="onboarding-eyebrow">MOTE · MQTT CLIENT</div>
      <h1 class="onboarding-title">Connect your first broker</h1>
      <p class="onboarding-sub">
        In-memory by default (0 B written to disk), OS-keyring credentials, and strict production publish guards.
      </p>
    </div>

    <div class="onboarding-actions">
      <button
        type="button"
        class="onboarding-action primary"
        disabled={connectingLocal}
        onclick={() => onConnectLocal()}
      >
        <div class="onboarding-action-main">
          <span class="onboarding-action-title">
            {connectingLocal ? 'Connecting to localhost:1883…' : 'Connect to Local Broker (localhost:1883)'}
          </span>
          <span class="onboarding-action-desc">
            Creates a ready-to-use Local Mosquitto dev broker subscribed to <span class="mono">#</span>
          </span>
        </div>
        <span class="onboarding-arrow" aria-hidden="true">→</span>
      </button>

      <button
        type="button"
        class="onboarding-action"
        onclick={onAddCustomBroker}
      >
        <div class="onboarding-action-main">
          <span class="onboarding-action-title">Add Custom Broker</span>
          <span class="onboarding-action-desc">
            Configure TCP, TLS / mTLS, WebSocket, or MQTT v5 with custom subscriptions
          </span>
        </div>
        <span class="onboarding-arrow" aria-hidden="true">→</span>
      </button>

      <button
        type="button"
        class="onboarding-action"
        onclick={onImportMqttx}
      >
        <div class="onboarding-action-main">
          <span class="onboarding-action-title">Import from MQTTX JSON</span>
          <span class="onboarding-action-desc">
            Migrate connections and subscriptions — passwords move directly into your OS keyring
          </span>
        </div>
        <span class="onboarding-arrow" aria-hidden="true">→</span>
      </button>
    </div>

    <div class="onboarding-foot">
      <span>Tip: press <span class="kbd">Ctrl K</span> anytime for the command palette</span>
    </div>
  </div>
</section>
