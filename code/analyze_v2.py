"""Statistics for the revised study. Writes stats_v2.json and prints tables."""
import json
import math
import random
import statistics as st
from collections import defaultdict

from paths import DATA_DIR
from recovery import recovery_times

R = [json.loads(l) for l in open(DATA_DIR / "results_v2.jsonl")]
rng = random.Random(0)


def wilson(k, n, z=1.96):
    if n == 0:
        return (float("nan"),) * 3
    p = k / n
    den = 1 + z * z / n
    c = (p + z * z / (2 * n)) / den
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return p, max(0.0, c - h), min(1.0, c + h)


def boot(xs, f=st.mean, B=2000):
    if not xs:
        return (float("nan"),) * 3
    m = f(xs)
    bs = sorted(f([rng.choice(xs) for _ in xs]) for _ in range(B))
    return m, bs[int(0.025 * B)], bs[int(0.975 * B) - 1]


def group(exp, keys):
    g = defaultdict(list)
    for r in R:
        if r["exp"] == exp:
            g[tuple(r.get(k) for k in keys)].append(r)
    return g


def summarize(rs):
    n = len(rs)
    k = sum(not r["recovered"] for r in rs)
    p, lo, hi = wilson(k, n)
    lost = [r["lost_frac"] for r in rs]
    lm, llo, lhi = boot(lost)
    rec = sorted(r["recovery_s"] for r in rs if r["recovered"])
    amp = [r["outage_leaf_amp"] for r in rs]
    am, alo, ahi = boot(amp)
    km = recovery_times(rs)
    return dict(n=n, meta=k, meta_p=p, meta_lo=lo, meta_hi=hi, lost=lm, lost_lo=llo, lost_hi=lhi,
                lost_sd=st.pstdev(lost), amp=am, amp_lo=alo, amp_hi=ahi,
                rec_med=km["median"], rec_p90=km["p90"], rec_max=km["maximum"], recovery=km,
                rec_all=rec, wasted=st.mean(r["wasted_frac"] for r in rs),
                baseline_min=min(r["baseline_success"] for r in rs))


out = {}
for exp, keys in [("E1", ("policy", "depth")), ("E2", ("policy", "out_len")), ("E4", ("policy", "lam", "depth")),
                  ("E5", ("policy", "sweep", "value")), ("E6", ("policy", "fanout")), ("E7", ("lam",)),
                  ("E8", ("depth",))]:
    g = group(exp, keys)
    out[exp] = {json.dumps(k): summarize(v) for k, v in sorted(g.items(), key=lambda kv: str(kv[0]))}
    if exp == "E7":
        for key, rows in g.items():
            # Use the same healthy-baseline runs as the recovery-time estimate.
            out[exp][json.dumps(key)]["eligible_end_below_95"] = sum(
                r["tail_success"] < .95 for r in rows if r["baseline_success"] >= .95)

with open(DATA_DIR / "stats_v2.json", "w") as f:
    json.dump(out, f, indent=0, default=float)

if __name__ == "__main__":
    for exp in out:
        print("=====", exp)
        for k, s in out[exp].items():
            print(f"{k:55s} n={s['n']:3d} meta={s['meta']:3d} ({s['meta_lo']:.2f}-{s['meta_hi']:.2f}) "
                  f"lost={100*s['lost']:5.1f}% [{100*s['lost_lo']:.1f},{100*s['lost_hi']:.1f}] sd={100*s['lost_sd']:.1f} "
                  f"amp={s['amp']:.2f} rec_med={s['rec_med']} p90={s['rec_p90']} waste={100*s['wasted']:.0f}% "
                  f"base_min={s['baseline_min']:.3f}")
