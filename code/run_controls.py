"""Targeted deadline and workload controls. Never appends to the original sweeps."""
import hashlib
import json
import os
from dataclasses import replace
from multiprocessing import Pool
from pathlib import Path

from paths import DATA_DIR
from sim3 import make_cfg, run

OUT = DATA_DIR / "results_controls.jsonl"
DC = "Deadlines + cancellation"
BUDGET = DC + " + budget"


def designs():
    # Two rows repeat archived X7 conditions under the original stream, varying only deadline scope.
    yield "replay", DC, dict(leaf_dist="det")
    yield "replay_shared", DC, dict(leaf_dist="det", client_deadline=.75)
    for label, policy in (("jitter", "Full jitter"), ("cancel", DC), ("budget", BUDGET)):
        yield label, policy, {}
    yield "broken", DC, dict(cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,))
    for label, policy in (("fixed", DC), ("fixed_budget", BUDGET)):
        yield label, policy, dict(leaf_dist="det")
    yield "fixed_shared", DC, dict(leaf_dist="det", client_deadline=.75)
    for label, policy in (("slow", DC), ("slow_budget", BUDGET)):
        yield label, policy, dict(leaf_dist="lognormal_cv2", correlated_svc=True)
    # Exploratory comparison at r=.2. The service-start check uses the mean, never the next draw.
    for dist in ("det", "exp"):
        for check in (False, True):
            label = f"explore_{dist}_" + ("check" if check else "base")
            yield label, BUDGET, dict(leaf_dist=dist, client_deadline=.75,
                                      min_leaf_service=.05 if check else 0.)


def simulate(job):
    label, policy, options, seed = job
    cfg = make_cfg(policy, seed=seed, split_streams=not label.startswith("replay"),
                   cohort_slo=.75, **options)
    if label.startswith("explore_"):
        cfg = replace(cfg, client=replace(cfg.client, token_ratio=.2),
                      tier=replace(cfg.tier, token_ratio=.2))
    r = run(cfg, keep_series=True)
    c = r.pop("counters")
    series = r.pop("series")
    assert not r["pending_events"] and not any(r.pop("busy_end").values())
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)
    assert c["arr3"] == sum(c.get(k, 0) for k in ("rej3", "start3", "drop3", "slack_reject"))
    assert c["start3"] == c.get("done3", 0) + c.get("abort3", 0)
    r.update(arm=label, seed=seed, policy=policy, split_streams=cfg.split_streams,
             options=options, token_ratio=cfg.client.token_ratio if cfg.client.budget else None,
             offered=c["offered"], cohort=c["cohort"], on_time=c.get("on_time", 0),
             slack_reject=c.get("slack_reject", 0), aborted=c.get("abort3", 0),
             arrivals_sha256=hashlib.sha256(json.dumps(series["offered"]).encode()).hexdigest())
    return r


def main():
    with open(DATA_DIR / "results_v3_x6_x7.jsonl") as f:
        archive = {r["seed"]: r for r in map(json.loads, f) if r["exp"] == "X7"
                   and r["leaf_dist"] == "det" and r["policy"] == DC}
    designs_list = list(designs())
    jobs = [(label, policy, opts, s) for label, policy, opts in designs_list
            for s in (range(1, 31) if label.startswith("replay") else range(101, 131))]
    traces = {}
    dest = Path(os.environ.get("OUT", OUT))
    with Pool(int(os.environ.get("WORKERS", "2"))) as pool, dest.open("x") as f:
        for i, r in enumerate(pool.imap(simulate, jobs), 1):
            if r["arm"] == "replay":
                for k in ("baseline_success", "recovery_s", "lost_frac", "tail_success", "outage_leaf_amp", "events"):
                    assert archive[r["seed"]][k] == r[k], (r["seed"], k)
            if r["split_streams"]:
                assert traces.setdefault(r["seed"], r["arrivals_sha256"]) == r["arrivals_sha256"]
            print(json.dumps(r, allow_nan=False), file=f)
            if i % 30 == 0:
                f.flush()
                print(i, "of", len(jobs), r["arm"], flush=True)


if __name__ == "__main__":
    main()
