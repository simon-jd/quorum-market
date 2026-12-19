#!/usr/bin/env python3
"""Build pinned revisions, profile them separately and alternate six matched pairs."""

import json
import os
from pathlib import Path
from statistics import mean, median, stdev
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REVISIONS = {
    "original": "9e4b20fb08066fa9cad2d129f946c5b75b1aeba6",
    "control": "982f5769e40aa1996853ffdf41d629c0f2d0cc1e",
    "indexed": "35c06361c345d7a3c4a00b119b94e7b572739ee8",
}
ENV = {**os.environ, "GOMAXPROCS": "8"}
ENV.pop("HISTORY_CPU", None)
ENV.pop("HISTORY_LOG", None)


def build(directory, sha):
    directory.mkdir()
    archive = subprocess.check_output(["git", "archive", sha], cwd=ROOT)
    subprocess.run(["tar", "-xf", "-"], cwd=directory, input=archive, check=True)
    subprocess.run(
        ["go", "test", "-c", "-o", "history.test", "./internal/order"],
        cwd=directory, env=ENV, check=True,
    )


def replay(directory, label, pair):
    print(label, f"pair {pair}" if pair else "profile", file=sys.stderr, flush=True)
    env = ENV.copy()
    if not pair:
        env["HISTORY_CPU"] = "history.cpu"
    if label == "original":
        env["HISTORY_LOG"] = "1"
    result = subprocess.run(
        ["./history.test", "-test.run", "^$", "-test.bench", "^BenchmarkOrderHistory$",
         "-test.benchtime=1x"],
        env=env, cwd=directory, capture_output=True, text=True,
    )
    line = next((s for s in result.stdout.splitlines() if s.startswith("HISTORY ")), None)
    if not line:
        raise RuntimeError(result.stdout[-1500:] + result.stderr[-500:])
    metrics = json.loads(line.split(" ", 1)[1])
    if (metrics["reads"], metrics["writes"]) != (5400, 600):
        raise RuntimeError("incomplete replay")
    # Keep the failing pre-fix diagnostic separate. Any failure in either
    # performance arm invalidates the run, including a missing third copy.
    if result.returncode and not (
        label == "original" and "replication did not converge" in result.stdout
        and metrics["missing"] + metrics["warmup_missing"] > 0
    ):
        raise RuntimeError(result.stdout[-1500:] + result.stderr[-500:])
    if label == "original":
        metrics["circuit_open_push_errors"] = sum(
            "replication failed" in msg and "circuit open" in msg
            for msg in result.stderr.splitlines()
        )
    if not pair:
        profile = subprocess.check_output(
            ["go", "tool", "pprof", "-top", "-cum", "-nodefraction=0", "history.cpu"],
            cwd=directory, env=ENV, text=True,
        )
        metrics["profile"] = [
            line.strip() for line in profile.splitlines()
            if line.startswith("Duration:") or line.endswith((
                "kv.(*Store).Scan", "runtime.mapIterNext", "syscall.rawsyscalln",
                "internal/poll.(*FD).Write", "encoding/json.(*Encoder).Encode",
            ))
        ]
    print(json.dumps(dict(metrics, sha=REVISIONS[label], arm=label, pair=pair)), flush=True)


def summarize(path):
    records = [json.loads(line) for line in Path(path).read_text().splitlines()]
    for name in ("control", "indexed"):
        runs = [r for r in records if r["arm"] == name and r["pair"] > 0]
        if [r["pair"] for r in runs] != list(range(1, 7)) or any(
            r["missing"] or r["warmup_missing"] or r["sha"] != REVISIONS[name]
            or r["reads"] != 5400 or r["writes"] != 600 for r in runs
        ):
            raise ValueError(f"invalid {name} sample")
        print(name)
        for key in ("read_ms", "write_ms", "mixed_ms"):
            print(key, *(round(median(q), 4) for q in zip(*(r[key] for r in runs))))
        for key in ("ops_s", "seconds", "cpu_s", "live_bytes", "alloc_bytes", "gc", "gc_pause_ns"):
            values = [r[key] for r in runs]
            print(key, "median", median(values), "range", min(values), max(values))
            if key == "ops_s":
                print("throughput CV (%)", 100 * stdev(values) / mean(values))
        print("median cores", median(r["cpu_s"] / r["seconds"] for r in runs))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--summary":
        summarize(sys.argv[2])
        sys.exit(0)
    if len(sys.argv) != 1:
        sys.exit("Usage: compare-history.py [--summary history.jsonl]")
    with tempfile.TemporaryDirectory() as tmp:
        for name, revision in REVISIONS.items():
            build(Path(tmp) / name, revision)
        for name in REVISIONS:
            replay(Path(tmp) / name, name, 0)
        for number in range(1, 7):
            arms = ("control", "indexed") if number % 2 else ("indexed", "control")
            for name in arms:
                replay(Path(tmp) / name, name, number)
