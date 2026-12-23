#!/usr/bin/env python3
"""Reproducible headless runtime benchmark for Linux desktop MQTT clients.

Launches a target desktop binary (e.g. Mote or MQTTX) inside an isolated
headless Xvfb display with fresh per-trial XDG/HOME directories, measures:
  1. Cold startup latency to first newly mapped X11 window (via `xwininfo`)
  2. Full multi-process tree memory via `/proc/<pid>/smaps_rollup` (PSS & RSS,
     plus Pss_Anon / Pss_File / Pss_Shmem) at two idle checkpoints (default
     t+5s and t+20s) — explicitly summing ALL descendant and child processes
     (WebKitWebProcess, WebKitNetworkProcess, Electron/Chromium zygote,
     renderer, and utility processes), never just the main PID.
  3. Process count and liveness across the idle window.

Zero external Python dependencies (Python 3.10+ standard library only).
Requires on Linux: `Xvfb` and `xwininfo` (`sudo apt install xvfb x11-utils`).

Example:
  python3 benchmarks/run_runtime_bench.py \
    --label mote-0.1.0 \
    --binary /usr/bin/mote \
    --trials 3 \
    --csv /tmp/mote-runtime.csv

  python3 benchmarks/run_runtime_bench.py \
    --label mqttx-1.13.0 \
    --binary /opt/MQTTX/mqttx \
    --extra-args "--ozone-platform=x11" \
    --trials 3 \
    --csv /tmp/mqttx-runtime.csv
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple


WINDOW_ID_RE = re.compile(r"^\s*(0x[0-9a-fA-F]+)\s+")


@dataclass
class ProcMemSample:
    pid: int
    comm: str
    pss_kib: int
    rss_kib: int
    pss_anon_kib: int
    pss_file_kib: int
    pss_shmem_kib: int


@dataclass
class TreeSnapshot:
    elapsed_s: float
    alive: bool
    proc_count: int
    pss_kib: int
    rss_kib: int
    pss_anon_kib: int
    pss_file_kib: int
    pss_shmem_kib: int
    processes: List[ProcMemSample] = field(default_factory=list)


@dataclass
class TrialResult:
    label: str
    trial: int
    binary: str
    extra_args: str
    startup_s: Optional[float]
    t1: TreeSnapshot
    t2: TreeSnapshot
    stderr_lines: int


def require_tools(tools: Iterable[str]) -> None:
    missing = [t for t in tools if shutil.which(t) is None]
    if missing:
        raise RuntimeError(
            f"Missing required system tools: {', '.join(missing)}. "
            "Install on Ubuntu/Debian via: sudo apt install -y xvfb x11-utils"
        )


def list_x11_windows(display: str) -> Set[str]:
    """Return set of mapped X11 window IDs visible in the root window tree."""
    env = {"DISPLAY": display, "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    proc = subprocess.run(
        ["xwininfo", "-root", "-tree"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    if proc.returncode != 0:
        return set()
    ids: Set[str] = set()
    for line in proc.stdout.splitlines():
        m = WINDOW_ID_RE.match(line)
        if m:
            # Skip unmapped/zero-size helper windows when possible; keep real
            # top-level windows that report non-trivial geometry (WxH+X+Y).
            if "1x1+" in line or "0x0+" in line:
                continue
            ids.add(m.group(1))
    return ids


def wait_for_xvfb(display: str, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    env = {"DISPLAY": display, "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    while time.monotonic() < deadline:
        res = subprocess.run(
            ["xwininfo", "-root"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=2,
        )
        if res.returncode == 0:
            return
        time.sleep(0.05)
    raise RuntimeError(f"Xvfb on display {display} did not become ready within {timeout_s}s")


def collect_process_tree_pids(root_pid: int, home_marker: str) -> Set[int]:
    """Find all descendant PIDs of root_pid plus any process sharing the trial HOME."""
    ppid_map: Dict[int, List[int]] = {}
    env_matches: Set[int] = set()
    marker_bytes = f"HOME={home_marker}\x00".encode("utf-8", errors="ignore")

    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            with open(f"/proc/{pid}/stat", "r", encoding="utf-8", errors="replace") as f:
                stat = f.read()
            # Format: pid (comm) state ppid ...
            rparen = stat.rfind(")")
            if rparen == -1:
                continue
            fields = stat[rparen + 2 :].split()
            if len(fields) >= 2:
                ppid = int(fields[1])
                ppid_map.setdefault(ppid, []).append(pid)
        except OSError:
            continue

        try:
            with open(f"/proc/{pid}/environ", "rb") as f:
                raw_env = f.read()
            if marker_bytes in raw_env:
                env_matches.add(pid)
        except OSError:
            pass

    discovered: Set[int] = set(env_matches)
    stack = [root_pid]
    while stack:
        cur = stack.pop()
        if cur in discovered:
            continue
        if os.path.exists(f"/proc/{cur}"):
            discovered.add(cur)
        for child in ppid_map.get(cur, ()):
            if child not in discovered:
                stack.append(child)

    # Never include this benchmark script itself
    discovered.discard(os.getpid())
    return discovered


def read_smaps_rollup(pid: int) -> Optional[ProcMemSample]:
    """Parse `/proc/<pid>/smaps_rollup` for accurate PSS and RSS in KiB."""
    try:
        with open(f"/proc/{pid}/comm", "r", encoding="utf-8", errors="replace") as f:
            comm = f.read().strip()
        with open(f"/proc/{pid}/smaps_rollup", "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
    except OSError:
        return None

    values: Dict[str, int] = {}
    for line in lines:
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        parts = rest.strip().split()
        if parts and parts[0].isdigit():
            values[key.strip()] = int(parts[0])

    if "Pss" not in values and "Rss" not in values:
        return None

    return ProcMemSample(
        pid=pid,
        comm=comm,
        pss_kib=values.get("Pss", 0),
        rss_kib=values.get("Rss", 0),
        pss_anon_kib=values.get("Pss_Anon", 0),
        pss_file_kib=values.get("Pss_File", 0),
        pss_shmem_kib=values.get("Pss_Shmem", 0),
    )


def sample_tree_memory(
    root_proc: subprocess.Popen[bytes],
    home_marker: str,
    elapsed_s: float,
) -> TreeSnapshot:
    alive = root_proc.poll() is None
    pids = collect_process_tree_pids(root_proc.pid, home_marker)
    samples: List[ProcMemSample] = []
    for pid in sorted(pids):
        sample = read_smaps_rollup(pid)
        if sample is not None:
            samples.append(sample)

    return TreeSnapshot(
        elapsed_s=elapsed_s,
        alive=alive,
        proc_count=len(samples),
        pss_kib=sum(s.pss_kib for s in samples),
        rss_kib=sum(s.rss_kib for s in samples),
        pss_anon_kib=sum(s.pss_anon_kib for s in samples),
        pss_file_kib=sum(s.pss_file_kib for s in samples),
        pss_shmem_kib=sum(s.pss_shmem_kib for s in samples),
        processes=samples,
    )


def terminate_tree(root_proc: Optional[subprocess.Popen[bytes]], home_marker: str) -> None:
    """Cleanly terminate the target process group and any remaining child processes."""
    pids: Set[int] = set()
    if root_proc is not None:
        pids |= collect_process_tree_pids(root_proc.pid, home_marker)
        try:
            os.killpg(os.getpgid(root_proc.pid), signal.SIGTERM)
        except OSError:
            pass
        try:
            root_proc.terminate()
        except OSError:
            pass

    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass

    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        remaining = set()
        if root_proc is not None and root_proc.poll() is None:
            remaining.add(root_proc.pid)
        for pid in pids:
            if os.path.exists(f"/proc/{pid}"):
                remaining.add(pid)
        if not remaining:
            break
        time.sleep(0.1)

    # Hard kill any stubborn stragglers (e.g., WebKit/Chromium helpers)
    if root_proc is not None:
        try:
            os.killpg(os.getpgid(root_proc.pid), signal.SIGKILL)
        except OSError:
            pass
    for pid in collect_process_tree_pids(root_proc.pid if root_proc else 0, home_marker):
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    if root_proc is not None:
        try:
            root_proc.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            pass


def build_isolated_env(display: str, trial_dir: Path) -> Dict[str, str]:
    """Create a clean X11 environment isolated from the user's real desktop/config."""
    home = trial_dir / "home"
    cfg = trial_dir / "config"
    data = trial_dir / "data"
    cache = trial_dir / "cache"
    runtime = trial_dir / "runtime"
    for d in (home, cfg, data, cache, runtime):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(runtime, 0o700)

    env = dict(os.environ)
    for var in ("WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS", "XAUTHORITY", "QT_QPA_PLATFORM"):
        env.pop(var, None)

    env.update(
        {
            "DISPLAY": display,
            "GDK_BACKEND": "x11",
            "XDG_SESSION_TYPE": "x11",
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(cfg),
            "XDG_DATA_HOME": str(data),
            "XDG_CACHE_HOME": str(cache),
            "XDG_RUNTIME_DIR": str(runtime),
        }
    )
    return env


def run_single_trial(
    label: str,
    binary: str,
    extra_args: List[str],
    trial_idx: int,
    display: str,
    screen: str,
    t1_s: float,
    t2_s: float,
    startup_timeout_s: float,
    verbose: bool,
) -> TrialResult:
    trial_dir = Path(tempfile.mkdtemp(prefix=f"mote-bench-{label}-t{trial_idx}-"))
    xvfb_proc: Optional[subprocess.Popen[bytes]] = None
    app_proc: Optional[subprocess.Popen[bytes]] = None
    stderr_path = trial_dir / "stderr.log"

    try:
        xvfb_proc = subprocess.Popen(
            ["Xvfb", display, "-screen", "0", screen, "-nolisten", "tcp"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        wait_for_xvfb(display)
        baseline_windows = list_x11_windows(display)

        env = build_isolated_env(display, trial_dir)
        home_marker = env["HOME"]
        cmd = [binary, *extra_args]

        with open(stderr_path, "wb") as err_file:
            t_start = time.monotonic()
            app_proc = subprocess.Popen(
                cmd,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=err_file,
                start_new_session=True,
            )

            startup_s: Optional[float] = None
            deadline = t_start + startup_timeout_s
            while time.monotonic() < deadline:
                if app_proc.poll() is not None:
                    break
                current_windows = list_x11_windows(display)
                if current_windows - baseline_windows:
                    startup_s = time.monotonic() - t_start
                    break
                time.sleep(0.01)

            # Wait to t1_s checkpoint
            rem_t1 = (t_start + t1_s) - time.monotonic()
            if rem_t1 > 0:
                time.sleep(rem_t1)
            snap_t1 = sample_tree_memory(app_proc, home_marker, t1_s)

            # Wait to t2_s checkpoint
            rem_t2 = (t_start + t2_s) - time.monotonic()
            if rem_t2 > 0:
                time.sleep(rem_t2)
            snap_t2 = sample_tree_memory(app_proc, home_marker, t2_s)

        stderr_lines = 0
        if stderr_path.exists():
            stderr_lines = sum(1 for _ in open(stderr_path, "rb"))

        if verbose:
            print(
                f"  [trial {trial_idx}] startup={startup_s if startup_s is not None else -1:.3f}s | "
                f"t+{t1_s:.0f}s: {snap_t1.proc_count} procs, PSS={snap_t1.pss_kib/1024:.1f} MiB, "
                f"RSS={snap_t1.rss_kib/1024:.1f} MiB | "
                f"t+{t2_s:.0f}s: {snap_t2.proc_count} procs, PSS={snap_t2.pss_kib/1024:.1f} MiB, "
                f"RSS={snap_t2.rss_kib/1024:.1f} MiB | alive={snap_t2.alive}",
                file=sys.stderr,
            )
            for p in snap_t1.processes:
                print(
                    f"      pid={p.pid} ({p.comm}): PSS={p.pss_kib/1024:.1f} MiB "
                    f"RSS={p.rss_kib/1024:.1f} MiB "
                    f"(anon={p.pss_anon_kib} file={p.pss_file_kib} shmem={p.pss_shmem_kib} KiB)",
                    file=sys.stderr,
                )

        return TrialResult(
            label=label,
            trial=trial_idx,
            binary=binary,
            extra_args=" ".join(extra_args),
            startup_s=startup_s,
            t1=snap_t1,
            t2=snap_t2,
            stderr_lines=stderr_lines,
        )
    finally:
        # Guaranteed cleanup of app tree, Xvfb, and temporary HOME directory
        terminate_tree(app_proc, str(trial_dir / "home"))
        if xvfb_proc is not None:
            try:
                xvfb_proc.terminate()
                xvfb_proc.wait(timeout=3)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    xvfb_proc.kill()
                except OSError:
                    pass
        shutil.rmtree(trial_dir, ignore_errors=True)


def summarize(values: List[float]) -> Tuple[float, float, float]:
    if not values:
        return (0.0, 0.0, 0.0)
    return (statistics.median(values), min(values), max(values))


def write_csv(path: Path, results: List[TrialResult], append: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "label",
        "trial",
        "binary",
        "extra_args",
        "startup_s",
        "t1_s",
        "t1_procs",
        "t1_pss_kib",
        "t1_rss_kib",
        "t1_pss_anon_kib",
        "t1_pss_file_kib",
        "t1_pss_shmem_kib",
        "t2_s",
        "t2_procs",
        "t2_pss_kib",
        "t2_rss_kib",
        "t2_alive",
        "stderr_lines",
    ]
    write_header = not append or not path.exists() or path.stat().st_size == 0
    mode = "a" if append else "w"
    with open(path, mode, newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        for r in results:
            writer.writerow(
                {
                    "label": r.label,
                    "trial": r.trial,
                    "binary": r.binary,
                    "extra_args": r.extra_args,
                    "startup_s": f"{r.startup_s:.4f}" if r.startup_s is not None else "",
                    "t1_s": f"{r.t1.elapsed_s:.1f}",
                    "t1_procs": r.t1.proc_count,
                    "t1_pss_kib": r.t1.pss_kib,
                    "t1_rss_kib": r.t1.rss_kib,
                    "t1_pss_anon_kib": r.t1.pss_anon_kib,
                    "t1_pss_file_kib": r.t1.pss_file_kib,
                    "t1_pss_shmem_kib": r.t1.pss_shmem_kib,
                    "t2_s": f"{r.t2.elapsed_s:.1f}",
                    "t2_procs": r.t2.proc_count,
                    "t2_pss_kib": r.t2.pss_kib,
                    "t2_rss_kib": r.t2.rss_kib,
                    "t2_alive": str(r.t2.alive).lower(),
                    "stderr_lines": r.stderr_lines,
                }
            )


def print_summary(results: List[TrialResult]) -> None:
    startups = [r.startup_s for r in results if r.startup_s is not None]
    t1_pss = [r.t1.pss_kib / 1024.0 for r in results]
    t1_rss = [r.t1.rss_kib / 1024.0 for r in results]
    t2_pss = [r.t2.pss_kib / 1024.0 for r in results]
    t2_rss = [r.t2.rss_kib / 1024.0 for r in results]

    s_med, s_min, s_max = summarize(startups)
    p1_med, p1_min, p1_max = summarize(t1_pss)
    r1_med, r1_min, r1_max = summarize(t1_rss)
    p2_med, p2_min, p2_max = summarize(t2_pss)
    r2_med, r2_min, r2_max = summarize(t2_rss)

    label = results[0].label if results else "unknown"
    t1_s = results[0].t1.elapsed_s if results else 5.0
    t2_s = results[0].t2.elapsed_s if results else 20.0
    print(f"\n=== Runtime Benchmark Summary: {label} ({len(results)} trials) ===")
    print(f"  Window-map startup (s):  median={s_med:.3f}  min={s_min:.3f}  max={s_max:.3f}")
    print(f"  t+{t1_s:.0f}s multi-proc PSS:   median={p1_med:.1f} MiB  min={p1_min:.1f}  max={p1_max:.1f}")
    print(f"  t+{t1_s:.0f}s multi-proc RSS:   median={r1_med:.1f} MiB  min={r1_min:.1f}  max={r1_max:.1f}")
    print(f"  t+{t2_s:.0f}s multi-proc PSS:  median={p2_med:.1f} MiB  min={p2_min:.1f}  max={p2_max:.1f}")
    print(f"  t+{t2_s:.0f}s multi-proc RSS:  median={r2_med:.1f} MiB  min={r2_min:.1f}  max={r2_max:.1f}")


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Measure X11 cold window-map startup and full multi-process PSS/RSS under Xvfb."
    )
    parser.add_argument("--binary", required=True, help="Absolute path to the target binary.")
    parser.add_argument("--label", default="", help="Label for CSV/summary output (defaults to basename).")
    parser.add_argument(
        "--extra-args",
        default="",
        help='Optional arguments passed to target binary (e.g. "--ozone-platform=x11").',
    )
    parser.add_argument("--trials", type=int, default=3, help="Number of cold-start trials (default: 3).")
    parser.add_argument("--display", default=":99", help="Xvfb display number (default: :99).")
    parser.add_argument("--screen", default="1920x1080x24", help="Xvfb screen geometry (default: 1920x1080x24).")
    parser.add_argument("--t1", type=float, default=5.0, help="First idle memory sample in seconds (default: 5.0).")
    parser.add_argument("--t2", type=float, default=20.0, help="Second idle memory sample in seconds (default: 20.0).")
    parser.add_argument("--startup-timeout", type=float, default=15.0, help="Max wait for window map (default: 15.0s).")
    parser.add_argument("--csv", type=Path, default=None, help="Optional CSV path to write per-trial results.")
    parser.add_argument("--append", action="store_true", help="Append to --csv instead of overwriting.")
    parser.add_argument("--verbose", action="store_true", help="Print per-process smaps_rollup breakdown to stderr.")
    return parser.parse_args(argv)


def main(argv: List[str]) -> int:
    args = parse_args(argv)
    if sys.platform != "linux":
        print("Error: /proc/<pid>/smaps_rollup runtime benchmark requires Linux.", file=sys.stderr)
        return 2
    if args.trials < 1:
        print("Error: --trials must be >= 1.", file=sys.stderr)
        return 2
    if args.t2 < args.t1:
        print("Error: --t2 must be >= --t1.", file=sys.stderr)
        return 2

    binary_path = shutil.which(args.binary) or args.binary
    if not os.path.isfile(binary_path) or not os.access(binary_path, os.X_OK):
        print(f"Error: binary not found or not executable: {args.binary}", file=sys.stderr)
        return 2

    require_tools(["Xvfb", "xwininfo"])
    label = args.label or Path(binary_path).name
    extra_args = shlex.split(args.extra_args) if args.extra_args else []

    results: List[TrialResult] = []
    for trial in range(1, args.trials + 1):
        res = run_single_trial(
            label=label,
            binary=binary_path,
            extra_args=extra_args,
            trial_idx=trial,
            display=args.display,
            screen=args.screen,
            t1_s=args.t1,
            t2_s=args.t2,
            startup_timeout_s=args.startup_timeout,
            verbose=args.verbose,
        )
        results.append(res)

    print_summary(results)
    if args.csv is not None:
        write_csv(args.csv, results, append=args.append)
        print(f"Wrote per-trial CSV to {args.csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
