#!/usr/bin/env python3
"""Simulate months of syncs for one device and compare format 2 (one file per log) with format 3 (segments).

Each simulated sync appends rows to observations, folds the log (as export and import do), scans with gitleaks
(format 2: the whole device folder, as cm-sync 2 did; format 3: only the staged lines, as `publish` does) and
commits. It reports the largest file, seconds per sync and gitleaks seconds per sync, and exits 1 when a format 3
file passes the segment cap or the format 3 gitleaks time grows with history.

    python3 tools/simulate_growth.py --syncs 200 --mb 1
    python3 tools/simulate_growth.py --syncs 40 --mb 0.5 --cap-mb 4 --gitleaks-every 5

`--mb` is the data one sync appends. `--cap-mb` overrides SEGMENT_BYTES so a short run still opens several
segments. Without gitleaks on PATH the gitleaks columns read 0.
"""
import argparse
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import cm_sync as cm  # noqa: E402

REL = "claude-mem/devices/sim"
WORDS = "alpha beta gamma delta sigma kappa lambda omega theta zeta merge sync row log file hook".split()


def git(repo, *args):
    env = dict(os.environ, GIT_AUTHOR_NAME="sim", GIT_AUTHOR_EMAIL="sim@sim", GIT_COMMITTER_NAME="sim", GIT_COMMITTER_EMAIL="sim@sim")
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True, env=env).stdout


def make_rows(rng, count, start):
    """Observation rows of about 2 KB each, with unique keys and low-entropy text gitleaks leaves alone."""
    rows = []
    for i in range(count):
        n = start + i
        rows.append({"memory_session_id": f"mem-{n // 50}", "type": "discovery", "title": f"row {n}", "created_at_epoch": n,
                     "narrative": " ".join(rng.choices(WORDS, k=300))})
    return rows


def simulate(fmt, syncs, mb, scan_every, seed):
    rng = random.Random(seed)
    repo = Path(tempfile.mkdtemp(prefix=f"cm-sim-f{fmt}-"))
    try:
        git(repo, "init", "-q", "-b", "main")
        cfg = SimpleNamespace(repo=repo)
        dev = repo / REL
        dev.mkdir(parents=True)
        log = dev / "observations.jsonl"
        per_sync = max(1, int(mb * 1024 * 1024 / 2000))
        samples, next_row = [], 0
        for n in range(1, syncs + 1):
            started = time.monotonic()
            text = cm.jsonl(make_rows(rng, per_sync, next_row))
            next_row += per_sync
            if fmt == 2:
                cm.append_text(log, text)
            else:
                cm.append_segmented(log, text)
            cm.fold_jsonl(log, "observations")
            git(repo, "add", "--", REL)
            leaks = 0.0
            if shutil.which("gitleaks") and n % scan_every == 0:
                t = time.monotonic()
                if fmt == 2:
                    cm.gitleaks_findings(dev)
                else:
                    cm.staged_findings(cfg, REL)
                leaks = time.monotonic() - t
            git(repo, "commit", "-q", "-m", f"sync {n}")
            biggest = max(p.stat().st_size for p in dev.iterdir())
            samples.append({"sync": n, "seconds": time.monotonic() - started, "leaks": leaks, "biggest": biggest,
                            "scanned": leaks > 0})
        return samples
    finally:
        shutil.rmtree(repo, ignore_errors=True)


def third(samples, key, which):
    rows = [s[key] for s in samples if key != "leaks" or s["scanned"]]
    size = max(1, len(rows) // 3)
    part = rows[:size] if which == "first" else rows[-size:]
    return sum(part) / len(part) if part else 0.0


def report(results, cap, syncs):
    lines = ["# Growth simulation", "", f"{syncs} syncs per format; segment cap {cap / 1024 / 1024:.1f} MB", "",
             "| format | sync | largest file MB | seconds | gitleaks s |", "|---|---|---|---|---|"]
    step = max(1, syncs // 10)
    for fmt, samples in results.items():
        for s in samples:
            if s["sync"] % step == 0 or s["sync"] == syncs:
                lines.append(f"| {fmt} | {s['sync']} | {s['biggest'] / 1024 / 1024:.1f} | {s['seconds']:.2f} | {s['leaks']:.2f} |")
    lines += ["", "| format | gitleaks s, first third | gitleaks s, last third | seconds, first third | seconds, last third | largest MB |",
              "|---|---|---|---|---|---|"]
    for fmt, samples in results.items():
        lines.append(f"| {fmt} | {third(samples, 'leaks', 'first'):.2f} | {third(samples, 'leaks', 'last'):.2f} | "
                     f"{third(samples, 'seconds', 'first'):.2f} | {third(samples, 'seconds', 'last'):.2f} | "
                     f"{max(s['biggest'] for s in samples) / 1024 / 1024:.1f} |")
    return "\n".join(lines) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--syncs", type=int, default=200)
    ap.add_argument("--mb", type=float, default=1.0, help="MB appended per sync")
    ap.add_argument("--cap-mb", type=float, default=None, help="segment cap in MB (default SEGMENT_BYTES)")
    ap.add_argument("--gitleaks-every", type=int, default=1, help="run gitleaks on every Nth sync")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", help="also write the report to this file")
    args = ap.parse_args(argv)
    if args.cap_mb:
        cm.SEGMENT_BYTES = int(args.cap_mb * 1024 * 1024)
    results = {fmt: simulate(fmt, args.syncs, args.mb, args.gitleaks_every, args.seed) for fmt in (2, 3)}
    text = report(results, cm.SEGMENT_BYTES, args.syncs)
    print(text, end="")
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text, encoding="utf-8")
    problems = []
    over = max(s["biggest"] for s in results[3])
    if over > cm.SEGMENT_BYTES:
        problems.append(f"format 3 wrote a file of {over} bytes, over the {cm.SEGMENT_BYTES}-byte cap")
    first, last = third(results[3], "leaks", "first"), third(results[3], "leaks", "last")
    if last > 2 * first + 1.0:
        problems.append(f"format 3 gitleaks time grew from {first:.2f}s to {last:.2f}s")
    for p in problems:
        print(f"FAIL: {p}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
