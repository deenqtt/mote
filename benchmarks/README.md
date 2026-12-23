# Reproducible Benchmarks for Mote

This directory contains the scripts, isolated Mosquitto configuration, raw CSV data, and honest methodology needed to reproduce Mote's runtime, throughput, topic-storm, and storage benchmarks on Ubuntu 24.04+ (`x86_64`).

Every performance number cited in Mote's `README.md` is traced to raw data in [`results/2026-12-22-ubuntu2404.csv`](results/2026-12-22-ubuntu2404.csv) and explained in [`results/summary.md`](results/summary.md).

---

## Contents

| File | Purpose |
| --- | --- |
| [`mosquitto.conf`](mosquitto.conf) | Isolated loopback Mosquitto config (`127.0.0.1:18899`, `allow_anonymous true`, `max_queued_messages 0`, `persistence false`) |
| [`run_runtime_bench.py`](run_runtime_bench.py) | Zero-dependency Python 3 harness: runs any desktop binary under isolated `Xvfb`, measures X11 window-map startup + full multi-process tree `/proc/<pid>/smaps_rollup` PSS & RSS over `N` trials |
| [`run_throughput_bench.sh`](run_throughput_bench.sh) | Bash harness: launches ephemeral Mosquitto on `127.0.0.1:18899`, runs Rust `--release` workspace tests (`mote-core` + `mote-storage`) + loopback probe, cleans up on exit |
| [`results/2026-12-22-ubuntu2404.csv`](results/2026-12-22-ubuntu2404.csv) | Raw measured numbers from the 2026-12-22 Ubuntu 24.04.4 LTS benchmark run |
| [`results/summary.md`](results/summary.md) | Full analysis, per-process memory breakdown, message accounting glossary, and caveats |

---

## 1. Prerequisites (Ubuntu 24.04+)

```bash
sudo apt update && sudo apt install -y \
  xvfb \
  x11-utils \
  mosquitto \
  mosquitto-clients \
  python3
```

To build Mote from source (if you don't already have the `.deb` installed):

```bash
npm ci
npx @tauri-apps/cli build --bundles deb
```

---

## 2. Reproducing the Runtime Benchmark (Mote vs MQTTX)

`run_runtime_bench.py` isolates each trial in a fresh temporary `HOME` / `XDG_*` directory on a private `Xvfb` display (never touching your desktop session or `~/.config/{mote,MQTTX}`), sums **all** child processes in `/proc/<pid>/smaps_rollup`, reports median/min/max, and tears down every process in a `finally` block.

### Benchmark Mote (3 cold-start trials)

```bash
python3 benchmarks/run_runtime_bench.py \
  --label mote-0.1.0 \
  --binary /usr/bin/mote \
  --trials 3 \
  --verbose \
  --csv benchmarks/results/local-runtime.csv
```

*(If running against a locally built binary instead of an installed `.deb`, pass `--binary target/release/mote`.)*

### Benchmark MQTTX (3 cold-start trials, appended to same CSV)

On Ubuntu Wayland hosts running headless `Xvfb`, Electron requires `--ozone-platform=x11`:

```bash
python3 benchmarks/run_runtime_bench.py \
  --label mqttx-1.13.0 \
  --binary /opt/MQTTX/mqttx \
  --extra-args "--ozone-platform=x11" \
  --trials 3 \
  --verbose \
  --append \
  --csv benchmarks/results/local-runtime.csv
```

Optionally compare with software-only GPU disabled on Electron:

```bash
python3 benchmarks/run_runtime_bench.py \
  --label mqttx-1.13.0-disable-gpu \
  --binary /opt/MQTTX/mqttx \
  --extra-args "--ozone-platform=x11 --disable-gpu" \
  --trials 3 \
  --append \
  --csv benchmarks/results/local-runtime.csv
```

> **Note on MQTTX first-run Release Note window:** On a fresh `HOME`, MQTTX 1.13.0 automatically spawns a second Electron renderer window ("Release Note", `~90.7 MiB` PSS). Always compare Mote's 3-process total (`~204 MiB` PSS) against MQTTX's **6-process single-window** total (`~460 MiB` PSS) as well as its 7-process default first-run total (`~522 MiB` PSS).

### Disk & Package Footprint Check

```bash
# Mote installed or unpacked .deb
dpkg-deb -I Mote_0.1.0_amd64.deb
ls -lh Mote_0.1.0_amd64.deb /usr/bin/mote

# MQTTX installed directory
du -sb /opt/MQTTX
dpkg-query -W -f='${Package} ${Version} Installed-Size=${Installed-Size}kB\n' mqttx

# Shared WebKitGTK runtime on Ubuntu 24.04 (report honestly alongside Mote's unpacked size)
dpkg-query -W -f='${Package} ${Version} Installed-Size=${Installed-Size}kB\n' \
  libwebkit2gtk-4.1-0 libjavascriptcoregtk-4.1-0
```

---

## 3. Reproducing Engine, Lifecycle & Storage Verification

```bash
bash benchmarks/run_throughput_bench.sh
```

You can adjust the quick Mosquitto CLI loopback probe size with `MOTE_BENCH_MSGS`:

```bash
MOTE_BENCH_MSGS=10000 bash benchmarks/run_throughput_bench.sh
```

What this script does:
1. Verifies port `127.0.0.1:18899` is free and starts an ephemeral `mosquitto -c benchmarks/mosquitto.conf` (never touching port `1883`).
2. Runs `cargo test --release -p mote-core -p mote-storage -- --nocapture` with the workspace release profile (`lto = true`, `opt-level = "z"`, `codegen-units = 1`).
3. Runs a loopback `mosquitto_pub`/`mosquitto_sub` baseline sanity check.
4. Stops Mosquitto and removes temporary files via `trap cleanup EXIT INT TERM`.

---

## 4. Reporting Rules (Anti-Overclaim Checklist)

When publishing or updating benchmark results in this repository:
1. **Report median, min, and max** across at least 3 trials (never cherry-pick a single best run).
2. **Always specify PSS vs RSS** and sum the **entire multi-process tree** (`mote` + `WebKitWebProcess` + `WebKitNetworkProcess` + `WebKitGPUProcess` if present).
3. **Never equate `evicted` with MQTT message loss.** Clearly separate:
   - `received` (from `rumqttc` socket)
   - `processed` (ingested into `MessageRing` + `TopicTree`)
   - `displayed` (coalesced `<= 60 Hz` `UiFrame` snapshot)
   - `persisted` (committed to opt-in SQLite WAL)
   - `evicted` (oldest ring entry rotated at `2,000` msgs / `32 MiB` cap)
   - `dropped` (lost under internal backpressure; counted explicitly)
4. **Always note hardware/environment caveats** (Xvfb software rendering vs real GPU session, shared system `libwebkit2gtk-4.1`, and headless engine throughput vs live WebKitGTK paint FPS).
