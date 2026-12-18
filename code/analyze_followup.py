"""Verify the service-start, client retry and serial gRPC controls.

Accepts only complete inputs. Every comparison uses per-run summaries, so a
storm with many more retries cannot dominate a distribution or interval.
"""
import hashlib
import json
import random
import statistics as st
from collections import defaultdict
from math import comb

from analyze_controls import bootstrap_difference, missed, records, select, summarize
from analyze_tb_go import recovery_profile
from paths import DATA_DIR
from recovery import paired, recovery_times
from run_controls import BUDGET, DC
from run_followup import (CONTEXT_MS, NBINS, PHASES, SCOPE_MS, WIDTH_MS, X1, designs, scope_designs, seeds,
                          trajectory_budget_designs)
from run_grpc_sweep import DEADLINE_POLICIES, EVICTION_POLICIES, SMALL_QUEUE
from sim3 import make_cfg


def replay_check(arm, new, old):
    """Verify exact reproduction before using the added counters."""
    archive = {r["seed"]: r for r in old}
    if len(archive) != 30 or len(old) != 30 or sorted(r["seed"] for r in new) != sorted(archive):
        raise ValueError(f"Incorrect archived group for {arm}")
    for r in new:
        a = archive[r["seed"]]
        for key in ("lost_frac", "baseline_success", "tail_success", "outage_leaf_amp",
                    "recovered", "recovery_s", "events", "offered", "cohort", "on_time",
                    "arrivals_sha256"):
            if key in a and r[key] != a[key]:
                raise ValueError(f"Replay mismatch in {arm}, seed {r['seed']}, field {key}")


def trace_summary(rows, phase):
    """Give equal weight to each run, for both the chart and the ratios."""
    traces = [r["slack_ms"][phase] for r in rows]
    cut = 50 // WIDTH_MS
    for a in traces:
        if any(len(v) != NBINS or min(v) < 0 for v in a.values()) or not sum(a["starts"]):
            raise ValueError("Invalid histogram")
        if any(s != f + b or not 0 <= fits <= s for s, f, b, fits in
               zip(a["starts"], a["finished"], a["aborts"], a["fits"])):
            raise ValueError("Service accounting mismatch")
    bins = [st.fmean(a["starts"][i] / sum(a["starts"]) for a in traces)
            for i in range(NBINS)]
    if abs(sum(bins) - 1) > 1e-10:
        raise ValueError("Unnormalized histogram")

    def ratio(key, denominator, limit):
        # Condition only on runs with observations in the specified range.
        vals = [sum(a[key][:limit]) / sum(a[denominator][:limit])
                for a in traces if sum(a[denominator][:limit])]
        return dict(n=len(vals), mean=st.fmean(vals) if vals else None)

    return dict(start_share=bins, starts=sum(sum(a["starts"]) for a in traces),
                mean_starts=st.fmean(sum(a["starts"]) for a in traces),
                under_50_share=sum(bins[:cut]),
                under_50_count=sum(sum(a["starts"][:cut]) for a in traces),
                under_50_abort=ratio("aborts", "starts", cut),
                under_50_fits=ratio("fits", "starts", cut),
                under_50_fit_count=sum(sum(a["fits"][:cut]) for a in traces),
                under_50_worker_share=st.fmean(sum(a["worker_ms"][:cut]) /
                                               sum(a["worker_ms"]) for a in traces),
                abort_share=ratio("aborts", "starts", NBINS))


def describe(rows):
    out = summarize(rows)
    out["final_goodput"] = st.fmean(r["tail_success"] for r in rows)
    if "trigger_calls" in rows[0]:
        # Per-run share of client requests that started a second attempt, by arrival period.
        for period in ("trigger", "restored"):
            out[f"{period}_retried_share"] = st.fmean(r[f"{period}_retried"] / r[f"{period}_calls"] for r in rows)
    if "tail_leaf_amp" in rows[0]:
        # Leaf arrivals per client arrival after capacity returns.
        out["tail_amplification"] = st.fmean(r["tail_leaf_amp"] for r in rows)
    if "client_sent" in rows[0]:
        out["client_attempts_all"] = st.fmean(r["client_sent"]/r["offered"] for r in rows)
    if "late_success" in rows[0]:
        if any(r["cohort"] <= 0 or not 0 <= r["on_time"] <= r["on_time"] + r["late_success"] <= r["cohort"]
               for r in rows):
            raise ValueError("Invalid cohort")
        out["late_success_share"] = st.fmean(r["late_success"]/r["cohort"] for r in rows)
        out["failure_share"] = out["missed_750ms"] - out["late_success_share"]
    if "slack_ms" in rows[0]:
        out["slack"] = {phase: trace_summary(rows, phase) for phase in PHASES}
    if "leaf_stats" in rows[0]:
        out["leaf_rejects"] = st.fmean(r["leaf_stats"]["rejects"] for r in rows)
        out["leaf_starts"] = st.fmean(r["leaf_stats"]["started"] for r in rows)
        out["leaf_reject_share"] = st.fmean(
            r["leaf_stats"]["rejects"] / r["leaf_stats"]["arrivals"] for r in rows)
        out["leaf_wasted_share"] = st.fmean(
            r["leaf_stats"]["wasted"] / r["leaf_stats"]["completed"] for r in rows)
    if "dispatch_mean_ms" in rows[0]:
        n = sum(sum(r["offered"]) for r in rows)
        out["dispatch"] = dict(requests=n, shed=sum(r["shed"] for r in rows),
                               mean_ms=sum(r["dispatch_mean_ms"]*sum(r["offered"]) for r in rows)/n,
                               max_ms=max(r["dispatch_max_ms"] for r in rows),
                               over_5ms=sum(r["dispatch_over_5ms"] for r in rows),
                               over_10ms=sum(r["dispatch_over_10ms"] for r in rows))
    return out


def simulation_arms():
    arms = defaultdict(list)
    for r in records("results_followup"):
        arms[r["arm"]].append(r)
    expected = {arm: (policy, options) for arm, policy, options in designs()}
    if set(arms) != set(expected):
        raise ValueError("Missing or unexpected simulation arm")
    prior = records("results_controls")
    base = records("results_v3")
    x7 = records("results_v3_x6_x7")
    archive = {"x1_"+k: select(base, exp="X1", depth=3, policy=v) for k, v in X1.items()}
    archive["x8_budget"] = select(records("results_v3_r02"), exp="X8_outage", depth=3)
    for cv in (2, 3):
        archive[f"cv{cv}"] = select(x7, exp="X7", leaf_dist=f"lognormal_cv{cv}", policy=DC)
    for arm, name in [("fixed_fresh", "replay"), ("fixed_shared", "replay_shared"),
                      ("matched_fixed_fresh", "fixed"), ("matched_fixed_shared", "fixed_shared")]:
        archive[arm] = select(prior, arm=name)
    hashes = {r["seed"]: r["arrivals_sha256"] for r in prior if r["arm"] == "jitter"}
    for arm, rows in arms.items():
        policy, opts = expected[arm]
        cfg = make_cfg(policy)
        mode = opts.get("mode", "fresh")
        if sorted(r["seed"] for r in rows) != list(seeds(arm)):
            raise ValueError(f"Bad seeds in {arm}")
        for r in rows:
            if (r["policy"] != policy or r["mode"] != mode
                    or r["leaf_dist"] != opts.get("leaf_dist", "exp")
                    or r["tier_attempt_limit"] != cfg.tier.max_attempts
                    or r["client_attempt_limit"] != (1 if mode == "one" else cfg.client.max_attempts)
                    or r["client_deadline_ms"] != (750 if mode == "shared" else None)
                    or r["cancel"] != cfg.cancel or r["deadline_prop"] != cfg.deadline_prop
                    or r["leaf_abort"] != cfg.leaf_abort
                    or r["token_ratio"] != (opts.get("refund", .1) if policy == BUDGET else None)
                    or r["cancel_ignore_tiers"] != list(opts.get("cancel_ignore_tiers", ()))
                    or r["deadline_drop_tiers"] != list(opts.get("deadline_drop_tiers", ()))
                    or (mode == "one" and r["client_sent"] != r["offered"])
                    or (mode != "fresh" and r["late_success"] != 0)
                    or r["split_streams"] != arm.startswith("matched_")):
                raise ValueError(f"Configuration mismatch in {arm}")
            if r["split_streams"] and hashes[r["seed"]] != r["arrivals_sha256"]:
                raise ValueError(f"Arrival mismatch in {arm}")
        if arm in archive:
            replay_check(arm, rows, archive[arm])
    for old in ("jitter", "cancel", "budget", "broken"):
        arms["fresh_" + old] = select(prior, arm=old)
    return dict(arms), sorted(archive)


def test_contrast(arms, a, b, endpoint="no_recovery"):
    left, right = arms[a], arms[b]
    if endpoint == "no_recovery" and any(r["baseline_success"] < .95 for r in left + right):
        raise ValueError(f"Unhealthy baseline in {a} vs {b}")
    outcome = {"no_recovery": lambda r: not r["recovered"],
               "end": lambda r: r["tail_success"] < .95}[endpoint]
    return paired(left, right, outcome)


def simulation_stats():
    arms, replays = simulation_arms()
    tests, bootstrap = {}, {}
    contrasts = [
        ("matched_jitter", "matched_dc"), ("matched_dc", "matched_budget"),
        ("matched_broken", "matched_dc"), ("fresh_jitter", "matched_jitter"),
        ("fresh_cancel", "matched_dc"), ("fresh_budget", "matched_budget"),
        ("fresh_broken", "matched_broken"),
    ]
    for prefix in ("fixed_", "matched_fixed_"):
        contrasts.extend((prefix+a, prefix+b) for a, b in
                         (("fresh", "one"), ("fresh", "shared"), ("one", "shared")))
    for a, b in contrasts:
        name = f"{a} vs {b}"
        tests[name] = test_contrast(arms, a, b)
        bootstrap[name] = {
            field: bootstrap_difference(arms[a], arms[b], fn, units)
            for field, fn, units in [
                ("deficit", lambda r: 100*r["lost_frac"], "percentage points"),
                ("miss", lambda r: 100*missed(r), "percentage points"),
                ("amp", lambda r: r["outage_leaf_amp"], "leaf attempts per arrival"),
            ]
        }
    detail = {k: describe(v) for k, v in arms.items()}
    for arm in ("fixed_fresh", "matched_fixed_fresh"):
        for recovered in (True, False):
            subset = [r for r in arms[arm] if r["recovered"] == recovered]
            if subset:
                detail[arm]["restored_by_outcome_" + str(recovered)] = trace_summary(subset, "restored")
    return dict(arms=detail, tests=tests, bootstrap=bootstrap, replayed_arms=replays,
                bin_width_ms=WIDTH_MS)


def serial_stats():
    rows = records("tb_go_serial")
    if len(rows) != 30:
        raise ValueError("Expected 30 serial controls")
    old = records("tb_go")
    eager = DC + ", leaf cannot abort"
    arms = {"eager50": select(old, policy=eager),
            "lazy50": select(old, policy=eager+", lazy leaf queue")}
    for arm, policy in zip(("fresh", "shared", "eager25"), DEADLINE_POLICIES+[SMALL_QUEUE]):
        group = select(rows, policy=policy, depth=3, lam=120, horizon=90, out_start=20, out_len=15)
        if sorted(r["rep"] for r in group) != list(range(1, 11)):
            raise ValueError("Expected ten distinct repetitions in " + arm)
        for r in group:
            if (r["leaf_queue"] != (25 if arm == "eager25" else 50)
                    or r["shared_deadline"] != (arm == "shared")
                    or r["client_timeout_ms"] != 750 or r["cohort"] != sum(r["offered"][20:])):
                raise ValueError("Bad serial configuration")
            if any(t["busy"] or t["qlen"] for t in [r["leaf_stats"], *r["mid_stats"].values()]):
                raise ValueError("Testbed did not drain")
        arms[arm] = group
    tests = {f"{a} vs {b} [{outcome}]": test_contrast(arms, a, b, outcome)
             for a, b in (("fresh", "shared"), ("eager50", "eager25"), ("eager25", "lazy50"))
             for outcome in ("no_recovery", "end")}
    result = dict(arms={k: describe(v) for k, v in arms.items()}, tests=tests,
                  all_dispatch=describe(rows)["dispatch"])
    # Wall-clock progress lines are separate from Go's monotonic dispatch clock.
    # Only associate the transcribed log with the exact file that produced it.
    log = DATA_DIR / "tb_go_serial_timing.json"
    if log.exists():
        timing = json.loads(log.read_text())
        digest = hashlib.sha256((DATA_DIR / "tb_go_serial.jsonl").read_bytes()).hexdigest()
        if timing["raw_sha256"] == digest:
            elapsed = timing["elapsed_s"]
            if len(elapsed) != len(rows) or any(t <= s for s, t in zip([0]+elapsed, elapsed)):
                raise ValueError("Missing or unordered serial completion times")
            intervals = [t-s for s, t in zip([0]+elapsed, elapsed)]
            omit = {r["rep"] for r, gap in zip(rows, intervals) if gap > 100}
            clean = {k: [r for r in v if r["rep"] not in omit] for k, v in arms.items()}
            result["timing_sensitivity"] = dict(
                wall_intervals_s=intervals, excluded_reps=sorted(omit),
                arms={k: describe(v) for k, v in clean.items()},
                fresh_vs_shared=test_contrast(clean, "fresh", "shared"))
    return result


def scope_stats():
    """Shared client budgets of 0.75 to 3 s against renewed timeouts."""
    arms = defaultdict(list)
    for r in records("results_scope"):
        arms[r["arm"]].append(r)
    expected = {arm: (policy, options) for arm, policy, options in scope_designs()}
    if set(arms) != set(expected):
        raise ValueError("Missing or unexpected scope arm")
    base = simulation_arms()[0]
    hashes = {r["seed"]: r["arrivals_sha256"] for r in base["fresh_jitter"]}
    for arm, rows in arms.items():
        policy, opts = expected[arm]
        cfg = make_cfg(policy)
        mode = opts.get("mode", "fresh")
        if sorted(r["seed"] for r in rows) != list(seeds(arm)):
            raise ValueError(f"Bad seeds in {arm}")
        for r in rows:
            if (r["policy"] != policy or r["mode"] != mode
                    or r["client_deadline_ms"] != opts.get("deadline_ms")
                    or r["leaf_dist"] != opts.get("leaf_dist", "exp")
                    or r["client_attempt_limit"] != cfg.client.max_attempts
                    or r["tier_attempt_limit"] != cfg.tier.max_attempts
                    or r["cancel_ignore_tiers"] != list(opts.get("cancel_ignore_tiers", ()))
                    or r["deadline_drop_tiers"] != list(opts.get("deadline_drop_tiers", ()))
                    or r["trigger_calls"] + r["restored_calls"] != r["cohort"]
                    or r["split_streams"] != arm.startswith("matched_")):
                raise ValueError(f"Configuration mismatch in {arm}")
            if r["split_streams"] and hashes[r["seed"]] != r["arrivals_sha256"]:
                raise ValueError(f"Arrival mismatch in {arm}")
    # The context-loss replays must reproduce the archived runs exactly.
    x6 = select(records("results_v3_x6_x7"), exp="X6", depth=3, policy=DC,
                cancel_ignore_tiers=[2], deadline_drop_tiers=[2])
    replay_check("broken_fresh", arms["broken_fresh"], x6)
    replay_check("matched_broken_fresh", arms["matched_broken_fresh"], base["fresh_broken"])
    replay_check("matched_broken_shared750", arms["matched_broken_shared750"], base["matched_broken"])
    for family, fresh, short in [("fixed_shared", "fixed_fresh", "fixed_shared"),
                                 ("matched_fixed_shared", "matched_fixed_fresh", "matched_fixed_shared"),
                                 ("matched_dc_shared", "fresh_cancel", "matched_dc")]:
        arms[family + "_fresh"] = base[fresh]
        arms[family + "750"] = base[short]
    tests, bootstrap = {}, {}
    families = [("fixed_shared", "fixed_shared_fresh", SCOPE_MS),
                ("matched_fixed_shared", "matched_fixed_shared_fresh", SCOPE_MS),
                ("broken_shared", "broken_fresh", CONTEXT_MS),
                ("matched_broken_shared", "matched_broken_fresh", CONTEXT_MS)]
    for family, fresh, budgets in families:
        for ms in budgets:
            for endpoint in ("no_recovery", "end"):
                tests[f"{fresh} vs {family}{ms} [{endpoint}]"] = test_contrast(arms, fresh, f"{family}{ms}", endpoint)
    for fresh, long in (("fixed_shared_fresh", "fixed_shared3000"),
                        ("matched_fixed_shared_fresh", "matched_fixed_shared3000")):
        bootstrap[f"{fresh} vs {long}"] = {
            field: bootstrap_difference(arms[fresh], arms[long], fn, units)
            for field, fn, units in [
                ("deficit", lambda r: 100*r["lost_frac"], "percentage points"),
                ("miss", lambda r: 100*missed(r), "percentage points"),
                ("final_goodput", lambda r: 100*r["tail_success"], "percentage points"),
            ]
        }
    return dict(arms={k: describe(v) for k, v in sorted(arms.items())}, tests=tests,
                bootstrap=bootstrap, budgets_ms=[750, *SCOPE_MS], context_ms=list(CONTEXT_MS))


def eviction_stats():
    """Eager K=50, lazy K=50 and eager K=25 in one serial batch."""
    rows = records("tb_go_eviction")
    if len(rows) != 30:
        raise ValueError("Expected 30 eviction controls")
    arms = {}
    for arm, policy in zip(("eager50", "lazy50", "eager25"), EVICTION_POLICIES):
        group = select(rows, policy=policy, depth=3, lam=120, horizon=90, out_start=20, out_len=15)
        if sorted(r["rep"] for r in group) != list(range(1, 11)):
            raise ValueError("Expected ten distinct repetitions in " + arm)
        for r in group:
            if (r["leaf_queue"] != (25 if arm == "eager25" else 50) or r["shared_deadline"]
                    or r["cohort"] != sum(r["offered"][20:])):
                raise ValueError("Bad eviction configuration")
            leaf = r["leaf_stats"]
            # Uninterruptible leaf work may still be finishing when counters are read.
            # Accept that only if accounting closes and no granted slot was handed back.
            if (leaf["qlen"] or leaf.get("grant_cancelled", 0)
                    or leaf["busy"] != leaf["started"] - leaf["completed"] - leaf.get("aborted", 0)
                    or any(t["busy"] or t["qlen"] for t in r["mid_stats"].values())):
                raise ValueError("Testbed did not drain")
        arms[arm] = group
    tests = {f"{a} vs {b} [{outcome}]": test_contrast(arms, a, b, outcome)
             for a, b in (("eager50", "lazy50"), ("eager50", "eager25"), ("eager25", "lazy50"))
             for outcome in ("no_recovery", "end")}
    # A later 10 s window below 95% after the first recovery.
    tests["eager25 vs lazy50 [relapse]"] = paired(arms["eager25"], arms["lazy50"],
                                                   lambda r: recovery_profile(r)[0])
    relapsed = {k: sum(recovery_profile(r)[0] for r in v) for k, v in arms.items()}
    still_busy = sorted((r["policy"], r["rep"], r["leaf_stats"]["busy"])
                        for r in rows if r["leaf_stats"]["busy"])
    return dict(arms={k: dict(describe(v), relapsed_after_recovery=relapsed[k]) for k, v in arms.items()},
                tests=tests, all_dispatch=describe(rows)["dispatch"], leaf_busy_at_read=still_busy)


def window_ratios(r, win=10):
    """Goodput in complete windows starting each second after restoration."""
    off, ok, end = r["series"]["offered"], r["series"]["client_ok"], 90
    return [sum(ok[s:s+win]) / sum(off[s:s+win]) for s in range(end, len(off) - win + 1)]


def window_sensitivity(rows):
    """Recompute first recovery on the same fixed-service traces at a 95% target."""
    result = {}
    for win in (5, 10, 20):
        outcomes = []
        for r in rows:
            first = next((t for t, ratio in enumerate(window_ratios(r, win)) if ratio >= .95), None)
            outcomes.append(dict(baseline_success=r["baseline_success"], horizon=len(r["series"]["offered"]),
                                 recovered=first is not None, recovery_s=first))
        km = recovery_times(outcomes, window_s=win)
        result[str(win)] = dict(median_s=km["median"], recovered=km["events"],
                                at_risk=km["at_risk"], cutoff_s=km["cutoff_s"])
    return result


def misses_from(r, start):
    """Requests arriving from `start` to the horizon: failed, and succeeded after 750 ms."""
    s = r["series"]
    n = sum(s["offered"][start:])
    fail = 1 - sum(s["arr_ok"][start:]) / n
    return dict(miss=1 - sum(s["arr_on_time"][start:]) / n, fail=fail,
                late=sum(s["arr_ok"][start:]) / n - sum(s["arr_on_time"][start:]) / n)


def first_recovery_stats():
    """First qualifying window against later windows and post-recovery misses, fixed service, seeds 101-130."""
    arms = defaultdict(list)
    for r in records("results_trajectories"):
        arms[r["arm"]].append(r)
    archive = defaultdict(list)
    for name in ("results_followup", "results_scope"):
        for r in records(name):
            if r["arm"] in arms:
                archive[r["arm"]].append(r)
    order = ["matched_fixed_shared", *(f"matched_fixed_shared{ms}" for ms in SCOPE_MS), "matched_fixed_fresh"]
    if sorted(arms) != sorted(order):
        raise ValueError("Missing or unexpected trajectory arm")
    # New runs: the two long shared deadlines with a retry budget, on the same arrivals.
    budget = [arm for arm, *_ in trajectory_budget_designs()]
    for r in records("results_trajectory_budget"):
        arms[r["arm"]].append(r)
    hashes = {(ms, r["seed"]): r["arrivals_sha256"] for ms in (2250, 3000)
              for r in arms[f"matched_fixed_shared{ms}"]}
    for arm in budget:
        ms = int(arm.rsplit("shared", 1)[1])
        if sorted(r["seed"] for r in arms[arm]) != list(seeds(arm)):
            raise ValueError(f"Bad seeds in {arm}")
        for r in arms[arm]:
            if (r["policy"] != BUDGET or r["client_deadline_ms"] != ms or r["leaf_dist"] != "det"
                    or r["token_ratio"] != .1 or hashes[ms, r["seed"]] != r["arrivals_sha256"]):
                raise ValueError(f"Configuration or arrival mismatch in {arm}")
    prof = {}
    for arm in order + budget:
        if arm in order:
            replay_check(arm, arms[arm], archive[arm])
        for r in arms[arm]:
            w = window_ratios(r)
            first = next((i for i, x in enumerate(w) if x >= .95), None)
            if first != r["recovery_s"] or abs(st.fmean(r["series"]["client_ok"][210:240]) /
                                                 st.fmean(r["series"]["offered"][210:240]) - r["tail_success"]) > 1e-12:
                raise ValueError(f"Series disagree with summary in {arm}, seed {r['seed']}")
            since = w[first:] if first is not None else []  # the first qualifying window and all after it
            later = since[1:]  # windows after the first qualifying one
            prof[arm, r["seed"]] = dict(
                first=first, windows=w, relapsed=any(x < .95 for x in later),
                later_below=sum(x < .95 for x in later) / len(later) if later else None,
                crossings=sum((x >= .95) != (y >= .95) for x, y in zip(since, since[1:])),
                lowest_after=min(later) if later else None,
                own=misses_from(r, 100 + first) if first is not None else None, run=r)
    # Runs below 95% and runs still awaiting a first qualifying window, by window start after restoration.
    trajectories = {arm: [[sum(prof[arm, s]["windows"][t] < .95 for s in seeds(arm)),
                           sum(prof[arm, s]["first"] is None or prof[arm, s]["first"] > t for s in seeds(arm))]
                          for t in range(141)] for arm in order + budget}
    summary = {}
    for arm in order + budget:
        p = [prof[arm, s] for s in seeds(arm)]
        rec = [x for x in p if x["first"] is not None]
        summary[arm] = dict(
            recovery=recovery_times([x["run"] for x in p]),
            relapsed=sum(x["relapsed"] for x in rec), recovered=len(rec),
            lowest_window_after_first=min(x["lowest_after"] for x in rec) if rec else None,
            # Per recovered run: share of later windows below 95% and crossings of the 95% line.
            later_windows_below=st.fmean(x["later_below"] for x in rec) if rec else None,
            threshold_crossings=st.fmean(x["crossings"] for x in rec) if rec else None,
            min_final_goodput=min(x["run"]["tail_success"] for x in p),
            end_below_95=sum(x["run"]["tail_success"] < .95 for x in p),
            end_below_90=sum(x["run"]["tail_success"] < .90 for x in p),
            final_goodput=st.fmean(x["run"]["tail_success"] for x in p),
            missed_750ms=st.fmean(missed(x["run"]) for x in p),
            # Mean over recovered runs of misses among arrivals after its first qualifying window ends.
            missed_after_own_recovery=st.fmean(x["own"]["miss"] for x in rec) if rec else None,
            failed_after_own_recovery=st.fmean(x["own"]["fail"] for x in rec) if rec else None,
            restored_retried_share=st.fmean(x["run"]["restored_retried"] / x["run"]["restored_calls"] for x in p),
            tail_amplification=st.fmean(x["run"]["tail_leaf_amp"] for x in p))
    # The ranking reversal: 2.25 s against 3 s, from the later of the two first recoveries in each pair.
    a, b = "matched_fixed_shared2250", "matched_fixed_shared3000"
    rows = []
    for s in seeds(a):
        # Arrivals after both runs have completed their first qualifying 10 s window.
        start = 100 + max(prof[a, s]["first"], prof[b, s]["first"])
        rows.append((s, prof[a, s]["first"], prof[b, s]["first"], misses_from(prof[a, s]["run"], start),
                     misses_from(prof[b, s]["run"], start)))
    faster = sum(y < x for _, x, y, _, _ in rows)
    slower = sum(y > x for _, x, y, _, _ in rows)
    n = faster + slower
    sign_p = min(1., 2*sum(comb(n, i) for i in range(min(faster, slower)+1)) / 2**n)
    d = [100*(mb["miss"] - ma["miss"]) for *_, ma, mb in rows]
    rng = random.Random(487)
    boot = sorted(st.fmean(rng.choices(d, k=len(d))) for _ in range(10000))
    reversal = dict(
        pairs=len(rows), first_recovery_3s_earlier=faster, first_recovery_3s_later=slower,
        ties=len(rows) - n, sign_test_p=sign_p,
        first_recovery_difference_s=st.fmean(x - y for _, x, y, _, _ in rows),
        both_recovered_from_s=dict(median=st.median(10 + max(x, y) for _, x, y, _, _ in rows)),
        after_both={arm: {k: st.fmean(m[k] for m in ms) for k in ("miss", "fail", "late")}
                    for arm, ms in ((a, [r[3] for r in rows]), (b, [r[4] for r in rows]))},
        miss_increase_pp=dict(mean=st.fmean(d), lo=boot[250], hi=boot[9749]),
        pairs_3s_worse=sum(x > 0 for x in d))
    sensitivity = {arm: window_sensitivity(arms[arm]) for arm in (a, b)}
    # Adding the retry budget at each long deadline, same arrivals.
    budget_tests = {f"{arm} vs budget [{name}]": paired(arms[arm], arms[arm.replace("fixed_", "fixed_budget_")], fn)
                    for arm in (a, b) for name, fn in (("end", lambda r: r["tail_success"] < .95),
                                                        ("later_dip", lambda r: prof[r["arm"], r["seed"]]["relapsed"]))}
    return dict(arms=summary, reversal=reversal, window_sensitivity_s=sensitivity, budget_tests=budget_tests,
                trajectories=trajectories)


def main():
    result = {"simulation": simulation_stats(), "go": serial_stats(),
              "scope": scope_stats(), "eviction": eviction_stats()}
    first = first_recovery_stats()
    (DATA_DIR / "stats_first_recovery.json").write_text(json.dumps(first, indent=2, allow_nan=False)+"\n")
    (DATA_DIR / "stats_followup.json").write_text(json.dumps(result, indent=2, allow_nan=False)+"\n")
    for section in result.values():
        for name, a in section["arms"].items():
            print(name, a["recovery"]["censored"], a["end_below_95"],
                  *(round(a.get(k, 0), 5) for k in ("deficit", "missed_750ms", "amplification")))


if __name__ == "__main__":
    main()
