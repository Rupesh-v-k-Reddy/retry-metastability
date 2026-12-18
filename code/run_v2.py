"""Experiment driver for the revised study. Appends one JSON line per run to results_v2.jsonl."""
import json
import os
import sys
import time
from multiprocessing import Pool

from paths import DATA_DIR
from sim2 import POLICIES, make_cfg, run

OUT = os.environ.get("OUT", str(DATA_DIR / "results_v2.jsonl"))
WORKERS = int(os.environ.get("WORKERS", "2"))


def jobs():
    J = []
    S30, S20 = range(1, 31), range(1, 21)
    # E1: policies x depth, 30 seeds (includes the 2x2 ablation and equal-mean backoffs)
    e1 = ["No retries", "Naive", "Exp. backoff", "Exp. backoff, half delay", "Full jitter", "Full jitter, 2x range",
          "Client-only retries", "Retry budget", "Circuit breaker", "Adaptive throttling", "Concurrency limit",
          "Drop expired only", "Budget + drop expired", "No retries + drop expired"]
    for p in e1:
        for d in (1, 2, 3, 4):
            for s in S30:
                J.append(("E1", p, dict(depth=d, seed=s)))
    # E2: backoff shape near the tipping point (short triggers), depth 3
    for p in ("Exp. backoff", "Exp. backoff, half delay", "Full jitter", "Full jitter, 2x range", "Naive"):
        for dur in (0.5, 1.0, 2.0):
            for s in S30:
                J.append(("E2", p, dict(depth=3, out_len=dur, seed=s)))
    # E4: phase diagram, utilization x depth
    for p in ("Full jitter", "Retry budget"):
        for rho in (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9):
            for d in (1, 2, 3, 4):
                for s in (S20 if p == "Full jitter" else range(1, 11)):
                    J.append(("E4", p, dict(depth=d, lam=200 * rho, seed=s)))
    # E5: generalization at depth 3, rho 0.6
    sweeps = [("leaf_q", (10, 25, 50, 100, 200)), ("tau", (0.1, 0.25, 0.5, 1.0)), ("A", (2, 3, 4, 5)),
              ("leaf_workers", (5, 10, 20)), ("mid_workers", (16, 64, 256))]
    for p in ("Full jitter", "Retry budget"):
        for name, vals in sweeps:
            for v in vals:
                for s in S20:
                    J.append(("E5", p, dict(depth=3, seed=s, sweep=name, value=v)))
    # E6: fan-out (leaf utilization held at 0.6)
    for p in ("No retries", "Full jitter", "Client-only retries", "Retry budget", "Budget + drop expired"):
        for f in (2, 3):
            for s in S20:
                J.append(("E6", p, dict(depth=3, fanout=f, lam=120.0 / f ** 2, seed=s)))
    # E7: depth-1 stuck-state lifetime vs load, long runs
    for lam in (110, 120, 130, 140, 150, 160, 170, 180):
        for s in S20:
            J.append(("E7", "Full jitter", dict(depth=1, lam=lam, horizon=600.0, seed=s)))
    # E8: long runs for persistence at depth 2-3
    for d in (2, 3):
        for s in range(1, 11):
            J.append(("E8", "Full jitter", dict(depth=d, horizon=1200.0, seed=s)))
    return J


def materialize(policy, kw):
    kw = dict(kw)
    sweep, value = kw.pop("sweep", None), kw.pop("value", None)
    if sweep == "leaf_q":
        kw["leaf_q"] = value
    elif sweep == "tau":
        kw["tau_leaf"] = value
        kw["tau_step"] = value
    elif sweep == "leaf_workers":
        kw["leaf_workers"] = value
        kw["leaf_svc"] = value / 200.0
    elif sweep == "mid_workers":
        kw["mid_workers"] = value
    cfg = make_cfg(policy, **kw)
    if sweep == "A":
        from dataclasses import replace
        cl = replace(cfg.client, max_attempts=value)
        ti = replace(cfg.tier, max_attempts=value) if cfg.tier.max_attempts > 1 else cfg.tier
        cfg = replace(cfg, client=cl, tier=ti)
    return cfg


def work(job):
    exp, policy, kw = job
    cfg = materialize(policy, kw)
    t0 = time.time()
    r = run(cfg)
    c = r.pop("counters")
    r.update(exp=exp, policy=policy, **{k: v for k, v in kw.items()}, wall=time.time() - t0,
             leaf_arr=c.get("arr%d" % cfg.depth, 0), leaf_work=c.get("leaf_work", 0), offered=c["offered"])
    return r


def main():
    J = jobs()
    done = set()
    if os.path.exists(OUT):
        for line in open(OUT):
            d = json.loads(line)
            done.add(d["key"])
    todo = []
    for j in J:
        key = json.dumps([j[0], j[1], sorted(j[2].items())])
        if key not in done:
            todo.append((key, j))
    print(len(J), "jobs,", len(todo), "to do", flush=True)
    t0 = time.time()
    with Pool(WORKERS) as pool, open(OUT, "a") as f:
        for i, (key, r) in enumerate(pool.imap_unordered(_wrap, todo, chunksize=2)):
            r["key"] = key
            f.write(json.dumps(r) + "\n")
            if i % 100 == 0:
                f.flush()
                print(i, len(todo), f"{time.time() - t0:.0f}s", flush=True)
    print("done", f"{time.time() - t0:.0f}s", flush=True)


def _wrap(item):
    key, j = item
    return key, work(j)


if __name__ == "__main__":
    main()
