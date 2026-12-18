"""Compute Wilson and bootstrap statistics for the real Go gRPC testbed (data/tb_go.jsonl)."""
import json
import math
import random
import statistics as st
from collections import defaultdict

from paths import DATA_DIR
from recovery import recovery_times
from run_grpc_sweep import DEPTH, LAM, OUT_LEN, OUT_START, record_identity

WIN, THRESH = 10, 0.95  # the testbed's recovery rule: a 10 s window with goodput >= 95% of offered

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


def recovery_profile(r):
    """First recovery (as recorded), whether goodput later fell below 95% in any 10 s window,
    and whether the run ended healthy (goodput >= 95% over its final 20 s, the recorded tail)."""
    off, ok = r["offered"], r["ok"]
    end = r["out_start"] + r["out_len"]
    relapsed = False
    if r["recovered"]:
        start = end + r["recovery_s"]
        for s0 in range(start, len(off) - WIN + 1):
            o = sum(off[s0:s0 + WIN])
            if o and sum(ok[s0:s0 + WIN]) < THRESH * o:
                relapsed = True
                break
    return relapsed, r["tail_success"] >= THRESH


def group_name(r):
    """Policy name for the standard setup; other settings are named so they never pool with it."""
    if (r["depth"], float(r["lam"]), r["horizon"], r["out_start"], r["out_len"]) == (DEPTH, LAM, 90, OUT_START, OUT_LEN):
        return r["policy"]
    return f'{r["policy"]} [d={r["depth"]} lam={r["lam"]:g} h={r["horizon"]} out={r["out_start"]}+{r["out_len"]}]'


def main():
    path = DATA_DIR / "tb_go.jsonl"
    seen = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            r = json.loads(line)
            seen[record_identity(r)] = r  # last write wins for an identical experiment
    rows = list(seen.values())
    by_pol = defaultdict(list)
    for r in rows:
        by_pol[group_name(r)].append(r)

    summary = {}
    for pol, rs in sorted(by_pol.items()):
        n = len(rs)
        stuck = sum(not r["recovered"] and r["baseline_success"] >= 0.95 for r in rs)
        pre = sum(r["baseline_success"] < 0.95 for r in rs)
        lo, hi = wilson(stuck, n)
        lost = boot([r["lost_frac"] for r in rs])
        km = recovery_times(rs) if rs[0].get("out_len", 30) else {}
        prof = [recovery_profile(r) for r in rs]
        relapsed = sum(rl for rl, _ in prof)
        ends_healthy = sum(h for _, h in prof)
        base_min = min(r["baseline_success"] for r in rs)
        base_max = max(r["baseline_success"] for r in rs)
        wasted = st.mean(r.get("wasted_frac", 0.0) for r in rs)
        aborts = st.mean(r.get("leaf_stats", {}).get("aborted", 0) for r in rs)
        arrs = st.mean(r.get("leaf_stats", {}).get("arrivals", 0) for r in rs)
        # Slot-leak audit (runs from the fixed binary record every tier): granted-then-cancelled
        # slots handed back, and workers still busy when counters were read after the drain.
        tiers = [r["leaf_stats"] | {"tier": "leaf"} for r in rs if "mid_stats" in r] + [
            m | {"tier": k} for r in rs for k, m in r.get("mid_stats", {}).items()]
        audit = dict(
            audited_runs=sum("mid_stats" in r for r in rs),
            grant_cancelled=sum(t.get("grant_cancelled", 0) for t in tiers),
            max_busy_after_drain={t["tier"]: max(x.get("busy", 0) for x in tiers if x["tier"] == t["tier"]) for t in tiers},
        )
        summary[pol] = dict(
            audit=audit,
            n=n, stuck=stuck, pre=pre, stuck_lo=lo, stuck_hi=hi,
            relapsed_after_recovery=relapsed, ends_healthy=ends_healthy,
            lost=lost[0], lost_lo=lost[1], lost_hi=lost[2],
            rec_med=km.get("median"), rec_p90=km.get("p90"), rec_max=km.get("maximum"),
            recovery=km,
            base_min=base_min, base_max=base_max,
            wasted=wasted, leaf_aborts_mean=aborts, leaf_arrivals_mean=arrs,
        )
        print(
            f"{pol:52s} n={n:2d} stuck={stuck:2d} pre={pre:2d} [{100*lo:4.1f}%,{100*hi:4.1f}%] "
            f"relapsed={relapsed:2d} ends_healthy={ends_healthy:2d} "
            f"lost={100*lost[0]:5.1f}% [{100*lost[1]:4.1f},{100*lost[2]:4.1f}] "
            f"rec={summary[pol]['rec_med']}/{summary[pol]['rec_p90']}/{summary[pol]['rec_max']} "
            f"base=[{100*base_min:5.1f},{100*base_max:5.1f}]% waste={100*wasted:3.0f}% aborts={aborts:7.0f}"
        )

    with open(DATA_DIR / "stats_tb_go.json", "w") as f:
        json.dump(summary, f, indent=2)


if __name__ == "__main__":
    main()
