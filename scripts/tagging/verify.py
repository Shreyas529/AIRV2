#!/usr/bin/env python3
"""Check a tagged AIR run against results computed directly from the input file.

  verify.py info  DATA_FILE
  verify.py check USE_CASE RUN_DIR [--env FILE]

check reads the env file (default RUN_DIR/tagging.env, shell variables override it like AIR does),
the data and mapping files, and OUT_DIR. Events the connectors dropped (OUT_DIR/dropped_*.tsv)
are removed from the expected results, per (event, window). Exit code 0 means every check passed.
"""
import collections
import glob
import os
import struct
import sys

REC = 144


def read_events(path):
    out = []
    for f in sorted(glob.glob(path.replace("{rank}", "*"))):  # {rank}: one part file per rank
        data = open(f, "rb").read()
        for off in range(0, len(data) - REC + 1, REC):
            ts = struct.unpack_from("<q", data, off)[0]
            etype = data[off + 8:off + 17].split(b"\0")[0].decode()
            ad = data[off + 17:off + 54].split(b"\0")[0].decode()
            out.append((ts, etype, ad))
    return out


def read_mapping(path):
    m = {}
    for line in open(path):
        line = line.strip()
        if len(line) >= 76:
            m[line[1:37]] = int(line[40:76].split("-")[0], 16)
    return m


def read_env(path):
    env = {}
    for line in open(path):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    for k in list(env) + ["LAST_EVENT_MS", "START_MS", "DATA_FILE", "MAPPING_FILE", "OUT_DIR", "SLIDE_MS",
                          "WINDOW_MS", "QUERY_WINDOWS_MS", "QUERY_PREDICATES"]:
        if k in os.environ:
            env[k] = os.environ[k]
    return env


def windows_of(ts, cfg):
    """Window ids of ts. One query: the window index. Several (YSBMQ): index * queries + query."""
    size, slide, start, last = cfg["size"], cfg["slide"], cfg["start"], cfg["last"]
    if slide == 0:
        sizes = cfg["sizes"]
        return [(ts // z) * len(sizes) + i for i, z in enumerate(sizes) if start // z <= ts // z <= last // z]
    first_k, last_k = -(-start // slide), last // slide
    lo = max(first_k, -(-(ts - size + 1) // slide))
    return [k for k in range(lo, min(ts // slide, last_k) + 1)]


def expected(use_case, pairs, ads, preds=()):
    res = collections.defaultdict(lambda: [0, -1])  # (w, key, kind) -> [count, maxTs]

    def bump(w, key, kind, ts, n=1):
        r = res[(w, key, kind)]
        r[0] += n
        r[1] = max(r[1], ts)

    if use_case == "TJoin":
        per = collections.defaultdict(lambda: ([], []))
        for ts, et, ad, w in pairs:
            if et == "click":
                per[(w, ad)][0].append(ts)
            elif et == "view":
                per[(w, ad)][1].append(ts)
        for (w, ad), (cl, vi) in per.items():
            if cl and vi:
                bump(w, ads.get(ad, -1), 0, max(max(cl), max(vi)), len(cl) * len(vi))
        return res
    for ts, et, ad, w in pairs:
        if use_case in ("TYSB", "TSliding", "YSB-ext-delay", "YSB-ext-delay-serialized", "YSBMQ-ext-delay",
                        "YSBMQ-ext-delay-serialized"):
            if et == "click":
                bump(w, ads.get(ad, -1), 0, ts)
        elif use_case.startswith("YSBMQP-ext-delay"):  # one query per predicate, kind = query number
            if et in preds:
                bump(w, ads.get(ad, -1), preds.index(et) + 1, ts)
        elif use_case == "TFlatMap":
            for part in range(3):
                bump(w, 0, part, ts)
        elif use_case in ("TSplit", "TYSBM", "YSBM-ext-delay", "YSBM-ext-delay-serialized"):
            if et in ("click", "view"):
                bump(w, ads.get(ad, -1), 1 if et == "click" else 2, ts)
    return res


def ratio_expected(res):
    """(w, key, kind) -> [count, max_ts] into (w, key, 0) -> [clicks, views (0 counts as 1), max_ts]."""
    out = {}
    for w, key in {(w, key) for w, key, _ in res}:
        c, v = res.get((w, key, 1), [0, -1]), res.get((w, key, 2), [0, -1])
        out[(w, key, 0)] = [c[0], v[0] or 1, max(c[1], v[1])]
    return out


def check(use_case, run_dir, env_path):
    env = read_env(env_path or os.path.join(run_dir, "tagging.env"))
    p = lambda f: f if os.path.isabs(f) else os.path.join(run_dir, f)
    cfg = {"size": int(env.get("WINDOW_MS", 10000)), "slide": int(env.get("SLIDE_MS", 0)),
           "start": int(env["START_MS"]), "last": int(env["LAST_EVENT_MS"])}
    multi = use_case.startswith("YSBMQ-")  # YSBMQ-ext-delay[-serialized]: one window size per query
    cfg["sizes"] = [int(x) for x in env.get("QUERY_WINDOWS_MS", "").split(",") if x.strip()] if multi else [cfg["size"]]
    nq = len(cfg["sizes"])
    preds = [x.strip() for x in env.get("QUERY_PREDICATES", "").split(",") if x.strip()]
    out = p(env.get("OUT_DIR", "Data"))
    events = read_events(p(env["DATA_FILE"]))
    ads = read_mapping(p(env.get("MAPPING_FILE", "../data/YSB_data/mapping_10000.txt")))

    dropped = collections.Counter()
    for f in glob.glob(os.path.join(out, "dropped_*.tsv")):
        for line in list(open(f))[1:]:
            ts, unit, et, ad, reason = line.rstrip("\n").split("\t")
            dropped[(int(ts), et, ad, int(unit) if reason == "closed" else None)] += 1
    n_dropped = sum(dropped.values())
    pairs = []  # kept (event, window) pairs
    for ts, et, ad in events:
        ws = windows_of(ts, cfg)
        if not ws and dropped[(ts, et, ad, None)] > 0:
            dropped[(ts, et, ad, None)] -= 1
        for w in ws:
            if dropped[(ts, et, ad, w)] > 0:
                dropped[(ts, et, ad, w)] -= 1
            else:
                pairs.append((ts, et, ad, w))
    leftover = sum(dropped.values())

    exp = expected(use_case, pairs, ads, preds)
    ratio_rows = use_case.startswith("YSBM-ext-delay")  # YSB*: results.tsv is window key clicks views ratio max_ts
    if ratio_rows:
        exp = ratio_expected(exp)
    got = {}
    bad_ratio = []
    for line in list(open(os.path.join(out, "results.tsv")))[1:]:
        f = line.split("\t")
        if multi:  # query, window, key, kind, count, max_event_time
            got[(int(f[1]) * nq + int(f[0]) - 1, int(f[2]), int(f[3]))] = [int(f[4]), int(f[5])]
        elif ratio_rows:
            w, key, clicks, views, mx = int(f[0]), int(f[1]), int(f[2]), int(f[3]), int(f[5])
            if abs(float(f[4]) - clicks / views) > 1e-9 * max(1.0, clicks / views):
                bad_ratio.append("window %d key %d: ratio %s, clicks %d / views %d" % (w, key, f[4], clicks, views))
            got[(w, key, 0)] = [clicks, views, mx]
        else:
            w, key, kind, count, mx = map(int, f)
            got[(w, key, kind)] = [count, mx]

    releases = [l.rstrip("\n").split("\t") for l in list(open(os.path.join(out, "releases.tsv")))[1:]]
    releases = [[int(x) if x else None for x in r] for r in releases]
    released = [r[1] for r in releases]
    if cfg["slide"] == 0:
        all_windows = [k * nq + i for i, z in enumerate(cfg["sizes"]) for k in range(cfg["start"] // z, cfg["last"] // z + 1)]
        in_order = sorted(all_windows, key=lambda w: (((w // nq) + 1) * cfg["sizes"][w % nq], w % nq))
    else:
        all_windows = list(range(-(-cfg["start"] // cfg["slide"]), cfg["last"] // cfg["slide"] + 1))
    rank = {w: i for i, w in enumerate(in_order)} if cfg["slide"] == 0 else {w: w for w in released}  # release order = time order
    overtaken = sum(1 for i, w in enumerate(released) if any(rank[v] > rank[w] for v in released[:i]))

    failures = []
    if (env.get("RELEASE", "apt") == "ordered" or use_case.endswith("-serialized")) and cfg["slide"] == 0 \
            and released != in_order:
        failures.append("RELEASE=ordered but windows were written out of order: %s" % released)
    if sorted(released) != sorted(all_windows):
        failures.append("released windows %s != expected %s" % (sorted(released), sorted(all_windows)))
    if leftover:
        failures.append("%d dropped-log lines match no input event or window" % leftover)
    exp_d = {k: v for k, v in exp.items()}
    for k in sorted(set(exp_d) | set(got)):
        if exp_d.get(k) != got.get(k):
            failures.append("window %d key %d kind %d: expected %s, got %s" % (k + (exp_d.get(k), got.get(k))))
            if len(failures) > 20:
                failures.append("...")
                break

    failures += bad_ratio[:20]
    tagged = collections.Counter()
    last_pt = collections.defaultdict(lambda: -1)
    for f in glob.glob(os.path.join(out, "closes_*.tsv")):
        for line in list(open(f))[1:]:
            u, k, _, _, pt = line.split("\t")
            tagged[int(u)] += int(k)
            last_pt[int(u)] = max(last_pt[int(u)], int(pt))
    lats = []
    for r in releases:  # order, window, rank, complete_ms, release_ms, rows, last_event_pt_ms, latency_ms
        w, rel, pt, lat = r[1], r[4], r[6], r[7]
        if pt != last_pt[w]:
            failures.append("window %d: last event processing time %s, connectors logged %d" % (w, pt, last_pt[w]))
        elif pt >= 0 and (lat != rel - pt or lat < 0):
            failures.append("window %d: latency %s, release %d, last event %d" % (w, lat, rel, pt))
        elif pt >= 0:
            lats.append(lat)
    per_window = collections.Counter(w for _, _, _, w in pairs)
    for w in set(tagged) | set(per_window):
        if tagged[w] != per_window[w]:
            failures.append("window %d: connectors tagged %d, file has %d kept events" % (w, tagged[w], per_window[w]))

    print("use case          %s" % use_case)
    print("events in file    %d" % len(events))
    print("dropped (logged)  %d (event, window) pairs" % n_dropped)
    print("windows released  %d of %d, %d released after a later window" % (len(released), len(all_windows), overtaken))
    print("result rows       expected %d, got %d" % (len(exp_d), len(got)))
    if lats:
        print("latency (ms)      mean %.0f, min %d, max %d over %d non-empty windows"
              % (sum(lats) / len(lats), min(lats), max(lats), len(lats)))
    if failures:
        print("FAILED:")
        for f in failures:
            print("  " + f)
        return 1
    print("PASSED: every window released once, results equal the direct computation from the file")
    return 0


def info(path):
    ts = [t for t, _, _ in read_events(path)]
    mx, lag = -1, 0
    for t in ts:
        mx = max(mx, t)
        lag = max(lag, mx - t)
    print("events %d, first event time %d, START_MS candidate %d, LAST_EVENT_MS=%d, largest lag %d ms"
          % (len(ts), min(ts), min(ts) // 1000 * 1000, max(ts), lag))


if __name__ == "__main__":
    a = sys.argv[1:]
    if len(a) == 2 and a[0] == "info":
        info(a[1])
    elif len(a) in (3, 5) and a[0] == "check":
        sys.exit(check(a[1], a[2], a[4] if len(a) == 5 and a[3] == "--env" else None))
    else:
        print(__doc__)
        sys.exit(2)
