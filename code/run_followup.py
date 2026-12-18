"""Replay with request cohorts, then vary the client retry policy at depth three.

The observer only reads the event clock and request state. It draws no random
numbers and schedules no events. Use a new OUT path for each rerun.
"""
import hashlib
import json
import os
from dataclasses import replace
from multiprocessing import Pool
from pathlib import Path

from paths import DATA_DIR
from run_controls import BUDGET, DC
from sim3 import make_cfg, run

OUT = DATA_DIR / "results_followup.jsonl"
SCOPE_OUT = DATA_DIR / "results_scope.jsonl"
TRAJ_OUT = DATA_DIR / "results_trajectories.jsonl"
TRAJ_BUDGET_OUT = DATA_DIR / "results_trajectory_budget.jsonl"
TRAJ_SERIES = ("offered", "client_ok", "arr_ok", "arr_on_time")
SCOPE_MS = (1000, 1500, 2250, 3000)  # longer shared client deadlines; 750 ms is in OUT
CONTEXT_MS = (750, 800, 875, 950, 1000, 1500, 2250, 3000)  # tier 2 drops context, both seed sets
X1 = {
    "jitter": "Full jitter",
    "deadline": "Deadline propagation",
    "cancel_only": "Cancellation",
    "cancel_only_nonabort": "Cancellation, leaf cannot abort",
    "dc": DC,
    "dc_nonabort": DC + ", leaf cannot abort",
    "budget": BUDGET,
    "no_retry": "No retries + deadlines + cancellation",
}
WIDTH_MS = 10
NBINS = 25  # [0, 250) ms, fixed service requires at least 50 ms
PHASES = ("trigger", "restored")


class StartTrace:
    """Count starts by time remaining before the leaf attempt expires.

    The denominators include only work that actually enters service. Classify
    the outcome later, even when service spans a phase boundary or the drain.
    """
    def __init__(self, cfg):
        self.cfg = cfg
        self.active = {}
        self.rows = {
            phase: {key: [0] * NBINS for key in
                    ("starts", "aborts", "finished", "fits", "worker_ms")}
            for phase in PHASES
        }

    def start(self, att, now, duration):
        if not self.cfg.out_start <= now < self.cfg.horizon:
            return
        phase = "trigger" if now < self.cfg.out_start + self.cfg.out_len else "restored"
        slack = att.deadline - now
        if not 0 <= slack <= .250000001:
            raise ValueError("Expected a live attempt with at most 250 ms remaining")
        i = min(NBINS - 1, int(slack * 1000 / WIDTH_MS))
        row = self.rows[phase]
        row["starts"][i] += 1
        # Scheduling the response must beat the timeout already on the event heap.
        row["fits"][i] += int(now + duration + self.cfg.net < att.deadline)
        self.active[att] = (row, i, now)

    def finish(self, att, now, aborted):
        item = self.active.pop(att, None)
        if item is None:
            return  # started outside the observation interval
        row, i, start = item
        row["aborts" if aborted else "finished"][i] += 1
        row["worker_ms"][i] += (now - start) * 1000

    def result(self):
        assert not self.active
        for row in self.rows.values():
            for i, n in enumerate(row["starts"]):
                assert row["aborts"][i] + row["finished"][i] == n
                assert 0 <= row["fits"][i] <= n
            row["worker_ms"] = [round(v, 6) for v in row["worker_ms"]]
        return self.rows


def designs():
    # X1 and X8 replays with fresh timeouts. No new seeds are counted here.
    for name, policy in X1.items():
        yield "x1_" + name, policy, {}
    yield "x8_budget", BUDGET, {"refund": .2}
    for cv in (2, 3):
        yield f"cv{cv}", DC, dict(leaf_dist=f"lognormal_cv{cv}")
    for mode in ("fresh", "shared", "one"):
        yield f"fixed_{mode}", DC, dict(leaf_dist="det", mode=mode)
    # Separate streams. Pair to the existing 101--130 arms, including X6.
    for name in ("jitter", "dc", "budget"):
        yield f"matched_{name}", X1[name], dict(mode="shared")
    yield "matched_broken", DC, dict(mode="shared", cancel_ignore_tiers=(2,),
                                    deadline_drop_tiers=(2,))
    for mode in ("fresh", "shared", "one"):
        yield f"matched_fixed_{mode}", DC, dict(leaf_dist="det", mode=mode)


def scope_designs():
    """Shared client deadlines long enough for client retries, same seeds as OUT."""
    for ms in SCOPE_MS:
        yield f"fixed_shared{ms}", DC, dict(leaf_dist="det", mode="shared", deadline_ms=ms)
        yield f"matched_fixed_shared{ms}", DC, dict(leaf_dist="det", mode="shared", deadline_ms=ms)
        yield f"matched_dc_shared{ms}", DC, dict(mode="shared", deadline_ms=ms)
    broken = dict(cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,))
    for prefix in ("", "matched_"):
        # Fresh and 750 ms arms replay earlier runs to add the retry counters.
        yield f"{prefix}broken_fresh", DC, dict(broken)
        for ms in CONTEXT_MS:
            yield f"{prefix}broken_shared{ms}", DC, dict(broken, mode="shared", deadline_ms=ms)


def trajectory_designs():
    """Replay the matched fixed-service arms, keeping per-second series. Arm names match OUT and SCOPE_OUT."""
    yield "matched_fixed_fresh", DC, dict(leaf_dist="det", mode="fresh", trajectory=True)
    for ms in (750,) + SCOPE_MS:
        name = "matched_fixed_shared" + ("" if ms == 750 else str(ms))
        yield name, DC, dict(leaf_dist="det", mode="shared", deadline_ms=ms, trajectory=True)


def trajectory_budget_designs():
    """The two long shared deadlines of RQ3 with a retry budget (r = 0.1) at every caller, same seeds."""
    for ms in (2250, 3000):
        yield f"matched_fixed_budget_shared{ms}", BUDGET, dict(leaf_dist="det", mode="shared", deadline_ms=ms,
                                                               trajectory=True)


def seeds(arm):
    return range(101, 131) if arm.startswith("matched_") else range(1, 31)


def simulate(job):
    arm, policy, options, seed = job
    opts = options.copy()
    mode = opts.pop("mode", "fresh")
    refund = opts.pop("refund", None)
    deadline_ms = opts.pop("deadline_ms", 750)
    keep = opts.pop("trajectory", False)
    split = arm.startswith("matched_")
    if mode == "shared":
        opts["client_deadline"] = deadline_ms / 1000
    cfg = make_cfg(policy, depth=3, seed=seed, split_streams=split, cohort_slo=.750, **opts)
    if mode == "one":
        cfg = replace(cfg, client=replace(cfg.client, max_attempts=1))
    if refund is not None:
        cfg = replace(cfg, client=replace(cfg.client, token_ratio=refund),
                      tier=replace(cfg.tier, token_ratio=refund))

    trace = StartTrace(cfg) if policy == DC and "broken" not in arm else None
    r = run(cfg, keep_series=True, start_trace=trace)
    c = r.pop("counters")
    series = r.pop("series")
    busy = r.pop("busy_end")
    assert not r["pending_events"] and not any(busy.values())
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)
    assert c["cohort"] == sum(series["offered"][int(cfg.out_start):])
    assert c["arr3"] == sum(c.get(k, 0) for k in ("rej3", "start3", "drop3"))
    assert c["start3"] == c.get("done3", 0) + c.get("abort3", 0)
    late = c.get("cohort_success", 0) - c.get("on_time", 0)
    if mode == "one" or (mode == "shared" and deadline_ms <= 750):
        assert late == 0
    if mode == "one":
        assert c["sent0"] == c["offered"] and cfg.tier.max_attempts == 4
    r.update(arm=arm, seed=seed, policy=policy, mode=mode, split_streams=split,
             client_attempt_limit=cfg.client.max_attempts, tier_attempt_limit=cfg.tier.max_attempts,
             token_ratio=cfg.client.token_ratio if cfg.client.budget else None,
             leaf_dist=cfg.leaf_dist, deadline_prop=cfg.deadline_prop, cancel=cfg.cancel,
             cancel_ignore_tiers=list(cfg.cancel_ignore_tiers), deadline_drop_tiers=list(cfg.deadline_drop_tiers),
             client_deadline_ms=deadline_ms if mode == "shared" else None, leaf_abort=cfg.leaf_abort,
             client_sent=c["sent0"], offered=c["offered"], cohort=c["cohort"],
             on_time=c.get("on_time", 0), late_success=late, aborted=c.get("abort3", 0),
             trigger_calls=c.get("trigger_calls", 0), trigger_retried=c.get("trigger_retried", 0),
             restored_calls=c.get("restored_calls", 0), restored_retried=c.get("restored_retried", 0),
             arrivals_sha256=hashlib.sha256(json.dumps(series["offered"]).encode()).hexdigest())
    if trace is not None:
        r["slack_ms"] = trace.result()
    if keep:
        r["series"] = {k: series[k] for k in TRAJ_SERIES}
    return r


def main():
    scope, traj = os.environ.get("SCOPE") == "1", os.environ.get("TRAJ") == "1"
    traj_budget = os.environ.get("TRAJ_BUDGET") == "1"
    plan = (trajectory_budget_designs() if traj_budget else trajectory_designs() if traj
            else scope_designs() if scope else designs())
    jobs = [(name, policy, opts, seed) for name, policy, opts in plan for seed in seeds(name)]
    dest = Path(os.environ.get("OUT", TRAJ_BUDGET_OUT if traj_budget else TRAJ_OUT if traj
                               else SCOPE_OUT if scope else OUT))
    with dest.open("x") as f, Pool(int(os.environ.get("WORKERS", "2"))) as pool:
        for i, r in enumerate(pool.imap(simulate, jobs), 1):
            print(json.dumps(r, allow_nan=False), file=f)
            if i % 30 == 0:
                f.flush()
                print(i, "of", len(jobs), r["arm"], flush=True)


if __name__ == "__main__":
    main()
