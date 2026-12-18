"""Statistics for the third round (results_v3*.jsonl).

Loads results_v3.jsonl, results_v3_aimd.jsonl, results_v3_10x.jsonl, results_v3_x6_x7.jsonl,
results_v3_r02.jsonl, and results_v3_x7_corr.jsonl (when present), prints grouped summaries,
and writes data/stats_v3.json.
"""
import json
import math
import random
import statistics as st
import sys
from collections import defaultdict

from paths import DATA_DIR
from recovery import recovery_times

rng = random.Random(0)


def wilson(k, n, z=1.96):
    if n == 0:
        return float("nan"), float("nan")
    p = k / n
    den = 1 + z * z / n
    c = (p + z * z / (2 * n)) / den
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return max(0.0, c - h), min(1.0, c + h)


def boot(xs, B=2000):
    m = st.mean(xs)
    bs = sorted(st.mean([rng.choice(xs) for _ in xs]) for _ in range(B))
    return m, bs[int(0.025 * B)], bs[int(0.975 * B) - 1]


def load_runs():
    seen = set()
    rows = []
    for fname in (
        "results_v3.jsonl",
        "results_v3_aimd.jsonl",
        "results_v3_10x.jsonl",
        "results_v3_x6_x7.jsonl",
        "results_v3_r02.jsonl",
        "results_v3_x7_corr.jsonl",
    ):
        path = DATA_DIR / fname
        if not path.exists():
            continue
        with open(path) as f:
            for line in f:
                r = json.loads(line)
                key = r.get("key")
                if key is not None:
                    if key in seen:
                        continue
                    seen.add(key)
                rows.append(r)
    return rows


def main():
    R = load_runs()
    SKIP = {
        "seed", "key", "wall", "offered", "leaf_arr", "leaf_work", "aborts_leaf",
        "baseline_success", "lost_frac", "outage_leaf_amp", "tail_leaf_amp",
        "tail_success", "wasted_frac", "recovery_s", "recovered", "events",
        "pending_events", "leaf_in_system_end",
    }
    G = defaultdict(list)
    for r in R:
        key = tuple(sorted((k, tuple(v) if isinstance(v, list) else v) for k, v in r.items() if k not in SKIP and v is not None))
        G[key].append(r)

    out = {}
    for key, rs in sorted(G.items(), key=lambda kv: str(kv[0])):
        n = len(rs)
        meta = sum(not r["recovered"] and r["baseline_success"] >= 0.95 for r in rs)
        pre = sum(r["baseline_success"] < 0.95 for r in rs)
        lo, hi = wilson(meta, n)
        lost = boot([r["lost_frac"] for r in rs])
        base = st.mean(r["baseline_success"] for r in rs)
        km = recovery_times(rs) if rs[0].get("out_len", 30) else {}
        d = dict(
            key=dict(key), n=n, meta=meta, meta_lo=lo, meta_hi=hi, collapsed_before=pre,
            lost=lost[0], lost_lo=lost[1], lost_hi=lost[2], baseline=base,
            amp=st.mean(r["outage_leaf_amp"] for r in rs),
            tail_amp=st.mean(r["tail_leaf_amp"] for r in rs),
            waste=st.mean(r["wasted_frac"] for r in rs),
            rec_med=km.get("median"), rec_p90=km.get("p90"), rec_max=km.get("maximum"),
            recovery=km,
            wall=st.mean(r["wall"] for r in rs),
        )
        if rs[0].get("out_len") == 0:
            # No trigger. The archives retain separate summaries of [10,60)
            # and [60,120), not the underlying per-second completion counts.
            if any(r.get("out_start", 60) != 60 or r["horizon"] != 120 for r in rs):
                raise ValueError("Unexpected calm-run intervals")
            d["calm_goodput"] = (50 * base + 60 * (1 - lost[0])) / 110
            d["final_below_95"] = sum(r["tail_success"] < .95 for r in rs)
        out[json.dumps(key)] = d

    with open(DATA_DIR / "stats_v3.json", "w") as f:
        json.dump(out, f, default=float)

    flt = sys.argv[1] if len(sys.argv) > 1 else ""
    for _, d in out.items():
        kk = d["key"]
        if flt and kk.get("exp", "") != flt and not kk.get("exp", "").startswith(flt):
            continue
        desc = " ".join(f"{a}={b}" for a, b in kk.items() if a not in ("exp",))
        print(
            f"{kk.get('exp')}: {desc[:120]:120s} n={d['n']:2d} meta={d['meta']:2d} pre={d['collapsed_before']:2d} "
            f"lost={100*d['lost']:5.1f}% [{100*d['lost_lo']:.1f},{100*d['lost_hi']:.1f}] base={100*d['baseline']:.2f}% "
            f"amp={d['amp']:.2f} tail_amp={d['tail_amp']:.2f} waste={100*d['waste']:.0f}% "
            f"rec={d['rec_med']}/{d['rec_p90']}/{d['rec_max']}"
        )


if __name__ == "__main__":
    main()
