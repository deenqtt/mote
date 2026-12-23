#!/usr/bin/env bash
# Reproducible MQTT engine, lifecycle, and SQLite storage verification harness.
#
# Starts an ephemeral, isolated Mosquitto broker bound strictly to
# 127.0.0.1:18899 using `benchmarks/mosquitto.conf` (never touching port 1883),
# runs Mote's Rust `--release` workspace tests (mote-core + mote-storage), and
# executes an optional live loopback broker publish/receive probe.
#
# All child processes (including Mosquitto) are cleaned up via `trap EXIT`.
#
# Usage:
#   bash benchmarks/run_throughput_bench.sh
#   MOTE_BENCH_MSGS=10000 bash benchmarks/run_throughput_bench.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MOSQUITTO_CONF="${SCRIPT_DIR}/mosquitto.conf"
BROKER_HOST="127.0.0.1"
BROKER_PORT="18899"
PROBE_MSGS="${MOTE_BENCH_MSGS:-1000}"

MOSQUITTO_PID=""
TMP_DIR=""

cleanup() {
  local exit_code=$?
  if [[ -n "${MOSQUITTO_PID}" ]] && kill -0 "${MOSQUITTO_PID}" 2>/dev/null; then
    kill "${MOSQUITTO_PID}" 2>/dev/null || true
    wait "${MOSQUITTO_PID}" 2>/dev/null || true
  fi
  if [[ -n "${TMP_DIR}" && -d "${TMP_DIR}" ]]; then
    rm -rf "${TMP_DIR}"
  fi
  exit "${exit_code}"
}
trap cleanup EXIT INT TERM

need_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: required command '$1' not found in PATH." >&2
    exit 1
  fi
}

wait_for_port() {
  local host="$1"
  local port="$2"
  local attempts=50
  for ((i = 1; i <= attempts; i++)); do
    if (echo >"/dev/tcp/${host}/${port}") 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

echo "=== Mote Reproducible Throughput & Storage Verification Harness ==="
echo "Host OS:  $(uname -srm)"
echo "CPUs:     $(nproc)"
echo "Rust:     $(rustc --version 2>/dev/null || echo 'not found')"
echo "Cargo:    $(cargo --version 2>/dev/null || echo 'not found')"

need_cmd cargo
need_cmd mosquitto

if [[ ! -f "${MOSQUITTO_CONF}" ]]; then
  echo "ERROR: missing ${MOSQUITTO_CONF}" >&2
  exit 1
fi

if (echo >"/dev/tcp/${BROKER_HOST}/${BROKER_PORT}") 2>/dev/null; then
  echo "ERROR: ${BROKER_HOST}:${BROKER_PORT} is already in use; stop that listener first." >&2
  exit 1
fi

TMP_DIR="$(mktemp -d -t mote-throughput-bench-XXXXXX)"
MOSQUITTO_LOG="${TMP_DIR}/mosquitto.log"

echo ""
echo "[1/3] Starting isolated ephemeral Mosquitto on ${BROKER_HOST}:${BROKER_PORT}..."
mosquitto -c "${MOSQUITTO_CONF}" >"${MOSQUITTO_LOG}" 2>&1 &
MOSQUITTO_PID=$!

if ! wait_for_port "${BROKER_HOST}" "${BROKER_PORT}"; then
  echo "ERROR: Mosquitto failed to listen on ${BROKER_HOST}:${BROKER_PORT}." >&2
  cat "${MOSQUITTO_LOG}" >&2 || true
  exit 1
fi
echo "      Mosquitto ready (PID=${MOSQUITTO_PID}, version: $(mosquitto -h 2>&1 | head -n 1 || true))"

echo ""
echo "[2/3] Running Rust --release test suites (mote-core & mote-storage)..."
echo "      Profile matches workspace [profile.release]: lto=true, opt-level='z', codegen-units=1."
echo "      Message accounting definitions:"
echo "        received  = packets accepted from rumqttc EventLoop"
echo "        processed = packets ingested into MessageRing + TopicTree"
echo "        displayed = latest snapshot / stream tail delivered to UI (<=60 Hz)"
echo "        persisted = rows committed to opt-in SQLite WAL HistoryDb"
echo "        evicted   = oldest rows rotated out of bounded MessageRing (NOT MQTT loss)"
echo "        dropped   = frames dropped under backpressure (try_send full; counted explicitly)"
echo ""

(
  cd "${REPO_ROOT}"
  MOTE_BENCH_BROKER="${BROKER_HOST}:${BROKER_PORT}" \
    cargo test --release -p mote-core -p mote-storage -- --nocapture
)

echo ""
echo "[3/3] Ephemeral broker loopback sanity probe (${PROBE_MSGS} QoS 0 JSON messages)..."
if command -v mosquitto_pub >/dev/null 2>&1 && command -v mosquitto_sub >/dev/null 2>&1; then
  SUB_OUT="${TMP_DIR}/sub.out"
  mosquitto_sub -h "${BROKER_HOST}" -p "${BROKER_PORT}" -t "mote/bench/#" -q 0 -C "${PROBE_MSGS}" >"${SUB_OUT}" 2>/dev/null &
  SUB_PID=$!
  sleep 0.2

  START_NS="$(date +%s%N)"
  PAYLOAD='{"device_id":"bench-01","temp_c":26.5,"power_w":412.8,"ok":true}'
  # Use stdin line mode (-l) so a single TCP connection publishes all messages rapidly
  yes "${PAYLOAD}" | head -n "${PROBE_MSGS}" | \
    mosquitto_pub -h "${BROKER_HOST}" -p "${BROKER_PORT}" -t "mote/bench/telemetry" -q 0 -l

  wait "${SUB_PID}" || true
  END_NS="$(date +%s%N)"
  RECV_COUNT="$(wc -l < "${SUB_OUT}")"
  ELAPSED_MS=$(( (END_NS - START_NS) / 1000000 ))
  if [[ "${ELAPSED_MS}" -le 0 ]]; then
    ELAPSED_MS=1
  fi
  RATE_EST=$(( RECV_COUNT * 1000 / ELAPSED_MS ))
  echo "      Sent=${PROBE_MSGS} Received=${RECV_COUNT} Elapsed=${ELAPSED_MS}ms (~${RATE_EST} msg/s broker loopback baseline)"
else
  echo "      Skipped CLI probe (mosquitto_pub/mosquitto_sub not installed; install 'mosquitto-clients' to enable)."
fi

echo ""
echo "=== Harness Complete (ephemeral Mosquitto will stop automatically) ==="
echo "See benchmarks/results/2026-12-22-ubuntu2404.csv and benchmarks/results/summary.md for full"
echo "1k / 10k / 145k msg/s TCP flood, 15k UUID storm, and 100k SQLite WAL benchmark results."
