#!/usr/bin/env python3
import collections
import csv
import glob
import os
import sys


def usage(out_dir):
    path = os.path.join(out_dir, "pidstat.txt")
    if not os.path.exists(path):
        return ""
    cols, cpu, rss = None, collections.defaultdict(list), collections.defaultdict(list)
    for line in open(path):
        f = line.split()
        if line.startswith("#"):
            cols = f[1:]
        elif cols and len(f) == len(cols):
            r = dict(zip(cols, f))
            cpu[r["PID"]].append(float(r["%CPU"]))
            rss[r["PID"]].append(int(r["RSS"]))
    if not cpu:
        return ""
    avg = [sum(v) / len(v) for v in cpu.values()]
    return (f"\tcpu_avg_pct_per_rank={sum(avg) / len(avg):.1f}\tcpu_max_pct={max(max(v) for v in cpu.values()):.1f}"
            f"\trss_peak_mb={max(max(v) for v in rss.values()) / 1024:.1f}")


def summarize(out_dir):
    rel = os.path.join(out_dir, "releases.tsv")
    if not os.path.exists(rel):
        sys.exit(f"{rel} missing: run with DEBUG=1")
    rows = list(csv.DictReader(open(rel), delimiter="\t"))
    last = {q: max(int(r["window"]) for r in rows if r["query"] == q) for q in {r["query"] for r in rows}}
    lat_q = collections.defaultdict(list)  # per query; each query's last window is left out
    for r in rows:
        if r["latency_ms"] and int(r["window"]) != last[r["query"]]:
            lat_q[r["query"]].append(int(r["latency_ms"]))
    lat = [x for v in lat_q.values() for x in v]
    drops = collections.Counter()
    for f in glob.glob(os.path.join(out_dir, "dropped_*.tsv")):
        for r in csv.DictReader(open(f), delimiter="\t"):
            drops[r["reason"]] += 1
    avg = sum(lat) // len(lat) if lat else 0
    per_query = "".join(f"\tavg_latency_q{q}_ms={sum(v) // len(v)}" for q, v in sorted(lat_q.items()) if q != "0")
    print(f"{out_dir}\tavg_latency_ms={avg}{per_query}\tdrops={sum(drops.values())}\tclosed={drops['closed']}\toutside={drops['outside']}{usage(out_dir)}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: summary.py OUT_DIR [OUT_DIR ...]")
    for d in sys.argv[1:]:
        summarize(d)
