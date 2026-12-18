"""Regenerate the paired comparisons and censored estimates in the manuscript."""
import json
import random
import statistics as st

from paths import DATA_DIR
from recovery import paired, recovery_times
from run_controls import DC, BUDGET, designs
from run_grpc_sweep import DEADLINE_POLICIES, DEPTH, LAM, OUT_START, OUT_LEN


def records(name):
    with (DATA_DIR / (name + ".jsonl")).open() as f:
        return [json.loads(line) for line in f if line.strip()]


def select(rows, **fields):
    group = [r for r in rows if all(r.get(k) == v for k,v in fields.items())]
    if not group:
        raise ValueError(f"No data matching {fields}")
    return group


def missed(r):
    return 1-r["on_time"]/r["cohort"]


def bootstrap_difference(a, b, measure, units):
    # Positive differences are reductions from left to right.
    paired(a, b, lambda r: not r["recovered"])
    right = {r["seed"]: r for r in b}
    d = [measure(r) - measure(right[r["seed"]]) for r in sorted(a, key=lambda x: x["seed"])]
    rng = random.Random(487)
    vals = sorted(st.fmean(rng.choices(d, k=len(d))) for _ in range(10000))
    return dict(units=units, reduction=st.fmean(d), lo=vals[250], hi=vals[9749])


def summarize(rows):
    out = dict(n=len(rows), recovery=recovery_times(rows),
               deficit=st.mean(r["lost_frac"] for r in rows),
               end_below_95=sum(r["tail_success"] < .95 for r in rows))
    if "outage_leaf_amp" in rows[0]:
        out["amplification"] = st.mean(r["outage_leaf_amp"] for r in rows)
    if "cohort" in rows[0]:
        out["missed_750ms"] = st.mean(map(missed,rows))
    if "aborted" in rows[0]:
        out["leaf_aborts"] = st.mean(r["aborted"] for r in rows)
    elif "leaf_stats" in rows[0]:
        out["leaf_aborts"] = st.mean(r["leaf_stats"].get("aborted", 0) for r in rows)
    return out


def main():
    arms, tests = {}, {}
    def contrast(a,b,endpoint="no_recovery"):
        x,y = arms[a],arms[b]
        if endpoint == "no_recovery" and any(r["baseline_success"] < .95 for r in x+y):
            raise ValueError("Do not classify baseline failures as post-trigger outcomes")
        outcome = {"no_recovery": lambda r: not r["recovered"],
                   "baseline": lambda r: r["baseline_success"] < .95,
                   "end": lambda r: r["tail_success"] < .95}[endpoint]
        tests[f"{a} vs {b} [{endpoint}]"] = paired(x,y,outcome)

    v2 = records("results_v2")
    for rate in range(110,181,10):
        arms[f"E7_{rate}"] = select(v2, exp="E7",lam=rate)
    for suffix,pol in [("jitter","Full jitter"),("half","Exp. backoff, half delay"),
                       ("wide","Full jitter, 2x range"),("exp","Exp. backoff")]:
        arms["E2_"+suffix] = select(v2,exp="E2",out_len=1,policy=pol)
    contrast("E2_jitter","E2_half")
    contrast("E2_wide","E2_exp")
    base = records("results_v3")
    extra = records("results_v3_x6_x7")
    corr = records("results_v3_x7_corr")
    for label, policy in [("jitter","Full jitter"),("cancel",DC),("budget",BUDGET)]:
        arms["X1_"+label] = select(base,exp="X1",depth=3,policy=policy)
    arms["X6_broken"] = select(extra,exp="X6",policy=DC,cancel_ignore_tiers=[2],deadline_drop_tiers=[2])
    contrast("X1_jitter","X1_cancel")
    contrast("X6_broken","X1_cancel")
    for label,pol in [("fixed",DC),("budget",BUDGET)]:
        arms["X7_"+label] = select(extra,exp="X7",policy=pol,leaf_dist="det")
    contrast("X7_fixed","X7_budget")
    for dist in ("lognormal_cv2","lognormal_cv3","bimodal"):
        for label,pol in [("cancel",DC),("budget",BUDGET)]:
            arms[dist+"_"+label] = select(corr,policy=pol,leaf_dist=dist,over=None)
        contrast(dist+"_cancel",dist+"_budget","baseline")

    control = records("results_controls")
    expected = {label for label,_,_ in designs()}
    if {r["arm"] for r in control} != expected:
        raise ValueError("Unexpected simulation arms")
    for label in sorted(expected):
        arms[label] = select(control,arm=label)
        start = 1 if label.startswith("replay") else 101
        if sorted(r["seed"] for r in arms[label]) != list(range(start,start+30)):
            raise ValueError(f"Incomplete arm {label}")
    archived = {r["seed"]: r for r in arms["X7_fixed"]}
    for row in arms["replay"]:
        for key in ("baseline_success", "recovery_s", "lost_frac", "tail_success", "outage_leaf_amp", "events"):
            if archived[row["seed"]][key] != row[key]:
                raise ValueError(f"X7 replay mismatch for {key} on seed {row['seed']}")
    hashes = {}
    for row in control:
        if row["split_streams"] != (not row["arm"].startswith("replay")):
            raise ValueError("Inconsistent stream configuration")
        if row["split_streams"]:
            digest = row["arrivals_sha256"]
            if hashes.setdefault(row["seed"], digest) != digest:
                raise ValueError("Different offered arrival bins within a seed")
    contrast("replay","replay_shared")
    contrast("jitter","cancel")
    contrast("broken","cancel")
    contrast("fixed","fixed_shared")
    contrast("fixed","fixed_budget")
    contrast("slow","slow_budget","baseline")
    boot = {}
    for dist in ("det","exp"):
        prefix = "explore_"+dist+"_"
        contrast(prefix+"base",prefix+"check")
        boot[dist] = bootstrap_difference(arms[prefix+"base"], arms[prefix+"check"],
                                          lambda r: 100 * missed(r), "percentage points")
    for prefix in ("X1_", ""):
        for left, right in (("jitter", "cancel"), ("cancel", "budget")):
            name = f"{prefix}{left} vs {prefix}{right}"
            x, y = arms[prefix+left], arms[prefix+right]
            boot[name + " [deficit]"] = bootstrap_difference(
                x, y, lambda r: 100 * r["lost_frac"], "percentage points")
            boot[name + " [amplification]"] = bootstrap_difference(
                x, y, lambda r: r["outage_leaf_amp"], "leaf attempts per arrival")

    for fname, names in [("tb_go", {"jitter":"Full jitter","cancel":DC,
                           "broken": DC+", tier 2 drops ctx","broken_budget":BUDGET+", tier 2 drops ctx",
                           "fixed":DC+" (det)", "budget":BUDGET+" (det)",
                           "eager":DC+", leaf cannot abort","lazy":DC+", leaf cannot abort, lazy leaf queue"}),
                         ("tb_go_deadlines",dict(zip(("fresh","shared"),DEADLINE_POLICIES)))]:
        rows = select(records(fname), depth=DEPTH,lam=LAM,horizon=90,out_start=OUT_START,out_len=OUT_LEN)
        for name,pol in names.items():
            rs = select(rows,policy=pol)
            if sorted(r["rep"] for r in rs)!=list(range(1,11)):
                raise ValueError(f"Expected 10 distinct repetitions for {name}")
            if fname == "tb_go_deadlines" and any(r["shared_deadline"]!=(name=="shared")
                    or r["client_timeout_ms"]!=750 for r in rs):
                raise ValueError("Unexpected deadline scope")
            arms["Go_"+name]=rs
    for a,b in [("jitter","cancel"),("broken","cancel"),("broken","broken_budget"),
                ("eager","lazy"),("fixed","budget"),("fresh","shared")]:
        contrast("Go_"+a,"Go_"+b)
    contrast("Go_eager","Go_lazy","end")
    for left, right in [("replay", "replay_shared"), ("fixed", "fixed_shared"), ("Go_fresh", "Go_shared")]:
        contrast(left, right, "end")
    out = dict(arms={k:summarize(v) for k,v in arms.items()}, tests=tests, paired_bootstrap=boot)
    (DATA_DIR/"stats_controls.json").write_text(json.dumps(out,indent=2,allow_nan=False)+"\n")
    for name,result in tests.items():
        print(name,result["left_only"],result["right_only"],result["exact_p"])
    print(boot)


if __name__ == "__main__":
    main()
