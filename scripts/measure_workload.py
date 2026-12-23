#!/usr/bin/env python3
"""Measure startup or process resources on Linux using disposable databases."""

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import resource
import shutil
import statistics
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def workload_binary():
    build = subprocess.check_output(
        ["cargo", "bench", "--locked", "--bench", "workload", "--no-run",
         "--message-format=json"],
        cwd=ROOT,
        text=True,
    )
    for line in build.splitlines():
        artifact = json.loads(line)
        if (artifact.get("target", {}).get("name") == "workload"
                and artifact.get("executable")):
            return Path(artifact["executable"])
    raise RuntimeError("Cargo did not report a workload executable")


def prepare_cache(path, cold):
    files = sorted(file for file in path.rglob("*") if file.is_file() and file.stat().st_size)
    for file in files:
        with file.open("rb") as data:
            if cold:
                os.fsync(data.fileno())
                os.posix_fadvise(data.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            else:
                while data.read(1024 * 1024):
                    pass
    pages = subprocess.check_output(
        ["fincore", "--raw", "--noheadings", "--output", "PAGES", *files], text=True
    )
    page_size = os.sysconf("SC_PAGE_SIZE")
    total = sum(math.ceil(file.stat().st_size / page_size) for file in files)
    resident = sum(map(int, pages.split()))
    if resident != (0 if cold else total):
        raise RuntimeError(f"Cannot set file cache state with {resident}/{total} pages resident. "
                           "Run on a disk-backed local filesystem.")


def measure_startup(binary, rounds):
    times = {"cold": [], "warm": []}
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as root:
        subprocess.run([binary, "--startup-prepare"], cwd=root, check=True)
        seed = Path(root) / "startup-data"
        size = sum(f.stat().st_size for f in seed.rglob("*") if f.is_file())
        print(f"points=320000 database_bytes={size} rounds={rounds}")
        for i in range(rounds):
            for mode in (("cold", "warm") if i % 2 == 0 else ("warm", "cold")):
                with tempfile.TemporaryDirectory(dir=root) as sample:
                    copy = shutil.copytree(seed, Path(sample) / "startup-data")
                    prepare_cache(copy, mode == "cold")
                    ns = subprocess.check_output([binary, "--startup-open"], cwd=sample)
                    times[mode].append(int(ns) / 1e6)
    for mode, values in times.items():
        values.sort()
        print(f"{mode} median_ms={statistics.median(values):.3f} "
              f"p95_ms={values[math.ceil(rounds * 0.95) - 1]:.3f} "
              f"range_ms={values[0]:.3f}..{values[-1]:.3f}")


def measure_footprint(binary, series, address_limit_gib):
    def configure_child():
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        if address_limit_gib:
            limit = address_limit_gib * 1024**3
            resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

    with tempfile.TemporaryDirectory(dir=ROOT / "target") as root:
        env = dict(os.environ, TSINK_BPP_KEEP_DIR=root, TSINK_BPP_RUNS="1",
                   TSINK_ACTIVE_SERIES=str(series), TSINK_METADATA_SELECTOR_BENCH="0",
                   TSINK_NEW_SERIES_WRITERS="0", TSINK_INGEST_LATENCY_BENCH="0")
        peak_kib = peak_fds = 0
        io = {}
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        start = time.monotonic()
        with subprocess.Popen([binary], env=env, preexec_fn=configure_child) as process:
            proc = Path("/proc") / str(process.pid)
            while process.poll() is None:
                try:
                    status = (proc / "status").read_text().splitlines()
                    for line in status:
                        if line.startswith("VmHWM:"):
                            peak_kib = max(peak_kib, int(line.split()[1]))
                    peak_fds = max(peak_fds, len(list((proc / "fd").iterdir())))
                    io = dict(line.split(": ") for line in (proc / "io").read_text().splitlines())
                except (FileNotFoundError, ProcessLookupError):
                    break
                time.sleep(0.05)
            if process.wait() != 0:
                raise SystemExit(f"workload exited with status {process.returncode}")
        elapsed = time.monotonic() - start
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
        print(f"elapsed_s={elapsed:.2f} cpu_s={cpu:.2f} sampled_peak_kib={peak_kib} "
              f"sampled_peak_fds={peak_fds}")
        print("sampled_io", *(f"{k}={io.get(k, 'unknown')}" for k in
                               ("rchar", "wchar", "read_bytes", "write_bytes")))
        sizes = Counter()
        for file in Path(root).rglob("*"):
            if file.is_file():
                sizes[file.name] += file.stat().st_size
        print("file_bytes", *(f"{k}={v}" for k, v in sizes.most_common()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="mode", required=True)
    startup = commands.add_parser("startup", help="compare cold and warm file caches")
    startup.add_argument("--rounds", type=int, default=30)
    footprint = commands.add_parser("footprint", help="sample one mixed workload run")
    footprint.add_argument("--series", type=int, default=1000)
    footprint.add_argument("--address-limit-gib", type=int, default=0,
                           help="optional child address-space limit, zero inherits the system limit")
    args = parser.parse_args()
    (ROOT / "target").mkdir(exist_ok=True)
    if args.mode == "startup":
        if args.rounds < 1:
            parser.error("rounds must be positive")
        if not hasattr(os, "POSIX_FADV_DONTNEED") or not shutil.which("fincore"):
            parser.error("requires Linux with posix_fadvise and fincore from util-linux")
        measure_startup(workload_binary(), args.rounds)
    else:
        if args.series < 1 or args.address_limit_gib < 0:
            parser.error("series must be positive and address limit nonnegative")
        if not Path("/proc/self/io").is_file():
            parser.error("requires Linux procfs")
        measure_footprint(workload_binary(), args.series, args.address_limit_gib)
