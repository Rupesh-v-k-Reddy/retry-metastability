"""Driver for the third round of experiments. Appends to results_v3.jsonl; resumable."""
import json, os, sys, time
from dataclasses import replace
from multiprocessing import Pool
from paths import DATA_DIR
from sim3 import make_cfg, run, Policy

OUT = os.environ.get("OUT", str(DATA_DIR / "results_v3.jsonl"))
WORKERS = int(os.environ.get("WORKERS", "2"))


def jobs(which):
    J = []
    S30, S20 = range(1, 31), range(1, 21)
    if "X1" in which:
        for p in ("Full jitter", "Deadline propagation", "Cancellation", "Cancellation, leaf cannot abort",
                  "Deadlines + cancellation", "Deadlines + cancellation, leaf cannot abort",
                  "Deadlines + cancellation + budget", "No retries + deadlines + cancellation"):
            for d in (1, 2, 3, 4):
                for s in S30:
                    J.append(("X1", p, dict(depth=d, seed=s)))
        for p in ("Deadlines + cancellation", "Cancellation", "Deadline propagation"):
            for rho in (0.4, 0.6, 0.8, 0.9):
                for s in S20:
                    J.append(("X1rho", p, dict(depth=3, lam=200 * rho, seed=s)))
            for s in S20:
                J.append(("X1harsh", p, dict(depth=3, severity=0.3, out_len=60.0, seed=s)))
    if "X2" in which:
        for q in ("lifo", "codel", "codel_lifo"):
            for where in ("mid", "leaf", "both"):
                kw = {"mid": dict(qdisc_mid=q), "leaf": dict(qdisc_leaf=q), "both": dict(qdisc_mid=q, qdisc_leaf=q)}[where]
                for d in (2, 3, 4):
                    for s in S30:
                        J.append(("X2", "Full jitter", dict(depth=d, seed=s, **kw)))
                for s in S20:
                    J.append(("X2rho", "Full jitter", dict(depth=3, lam=160.0, seed=s, **kw)))
    if "X3" in which:
        for p in ("No retries", "Full jitter", "Client-only retries", "Retry budget", "Circuit breaker",
                  "Deadlines + cancellation", "Deadlines + cancellation + budget"):
            for fp in (0.001, 0.01, 0.05, 0.1, 0.2):
                for s in S20:
                    J.append(("X3calm", p, dict(depth=3, fail_prob=fp, severity=1.0, out_len=0.0, horizon=120.0, seed=s)))
                for s in range(1, 11):
                    J.append(("X3outage", p, dict(depth=3, fail_prob=fp, seed=s)))
    if "X5A" in which:
        for d in (2, 3, 4):
            for s in S30:
                J.append(("X5aimd", "AIMD limit", dict(depth=d, seed=s)))
                J.append(("X5aimd", "AIMD limit", dict(depth=d, seed=s, _policy_over={
                    "client": dict(aimd_backoff=0.5, aimd_init=64.0), "tier": dict(aimd_backoff=0.5, aimd_init=64.0)})))
            for s in range(1, 11):
                J.append(("X5aimd_client", "AIMD limit", dict(depth=d, seed=s, _policy_over={
                    "tier": dict(aimd=False)})))
        for rho in (0.8, 0.9):
            for s in range(1, 11):
                J.append(("X5aimd_rho", "AIMD limit", dict(depth=3, lam=200 * rho, seed=s)))
    if "X5" in which:
        for r in (0.05, 0.1, 0.2, 0.5, 1.0):
            ov = {"client": dict(token_ratio=r), "tier": dict(token_ratio=r)}
            for s in S20:
                J.append(("X5budget", "Retry budget", dict(depth=3, seed=s, _policy_over=ov)))
                J.append(("X5budget_fail", "Retry budget", dict(depth=3, fail_prob=0.1, severity=1.0, out_len=0.0,
                                                                horizon=120.0, seed=s, _policy_over=ov)))
        for th in (0.2, 0.5, 0.8):
            for op in (1.0, 5.0, 20.0):
                ov = {"client": dict(br_threshold=th, br_open=op), "tier": dict(br_threshold=th, br_open=op)}
                for s in range(1, 11):
                    J.append(("X5breaker", "Circuit breaker", dict(depth=3, seed=s, _policy_over=ov)))
        for k in (1.1, 1.5, 2.0, 3.0):
            ov = {"client": dict(k=k), "tier": dict(k=k)}
            for s in range(1, 11):
                J.append(("X5throttle", "Adaptive throttling", dict(depth=3, seed=s, _policy_over=ov)))
    if "X4_10x" in which:
        med = dict(leaf_workers=100, leaf_svc=0.05, leaf_q=500, mid_workers=640, mid_q=2560)
        for p in ("Full jitter", "Retry budget", "Deadlines + cancellation"):
            for d, rho in ((1, 0.6), (3, 0.6), (3, 0.4)):
                for s in range(1, 11):
                    J.append(("X4_10x", p, dict(depth=d, lam=2000.0 * rho, seed=s, **med)))
        for s in range(1, 6):
            J.append(("X4_10x_long", "Full jitter", dict(depth=1, lam=1200.0, horizon=600.0, seed=s, **med)))
    if "X4" in which:
        big = dict(leaf_workers=833, leaf_svc=0.05, leaf_q=4167, mid_workers=5333, mid_q=21333,
                   horizon=150.0, out_start=30.0, out_len=30.0)
        for p in ("Full jitter", "Retry budget", "Deadlines + cancellation"):
            for d, rho in ((1, 0.6), (3, 0.6), (3, 0.4)):
                for s in range(1, 6):
                    J.append(("X4", p, dict(depth=d, lam=10000.0 * rho / 0.6, seed=s, **big)))
    if "X6" in which:
        # Partial mid-tier cancellation / context-propagation failure
        d3_cases = [
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(1,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(2,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(1, 2))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(1,), deadline_drop_tiers=(1,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(1, 2), deadline_drop_tiers=(1, 2))),
            ("Deadlines + cancellation + budget", dict(cancel_ignore_tiers=(1, 2), deadline_drop_tiers=(1, 2))),
            ("Cancellation", dict(cancel_ignore_tiers=(1,))),
            ("Cancellation", dict(cancel_ignore_tiers=(2,))),
            ("Cancellation", dict(cancel_ignore_tiers=(1, 2))),
        ]
        for pol, kw in d3_cases:
            for s in S30:
                J.append(("X6", pol, dict(depth=3, seed=s, **kw)))
            for s in S20:
                J.append(("X6rho", pol, dict(depth=3, lam=160.0, seed=s, **kw)))
        d4_cases = [
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(1,), deadline_drop_tiers=(1,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,))),
            ("Deadlines + cancellation", dict(cancel_ignore_tiers=(3,), deadline_drop_tiers=(3,))),
            ("Deadlines + cancellation + budget", dict(cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,))),
        ]
        for pol, kw in d4_cases:
            for s in S30:
                J.append(("X6d4", pol, dict(depth=4, seed=s, **kw)))
    if "X7" in which:
        # Non-exponential leaf service-time distributions (all exact mean 50 ms, depth 3, rho = 0.6)
        dists = ("det", "lognormal_cv2", "lognormal_cv3", "bimodal")
        pols = [
            ("No retries", {}),
            ("Full jitter", {}),
            ("Retry budget", {}),
            ("Circuit breaker", {}),
            ("AIMD limit", {}),
            ("Deadlines + cancellation", {}),
            ("Deadlines + cancellation, leaf cannot abort", {}),
            ("Deadlines + cancellation + budget", {}),
            ("Full jitter", dict(qdisc_mid="lifo", qdisc_leaf="lifo")),
            ("Full jitter", dict(qdisc_mid="codel", qdisc_leaf="codel")),
        ]
        for dist in dists:
            for pol, kw in pols:
                for s in S30:
                    J.append(("X7", pol, dict(depth=3, leaf_dist=dist, seed=s, **kw)))
        ov_r02 = {"client": dict(token_ratio=0.2), "tier": dict(token_ratio=0.2)}
        for dist in ("lognormal_cv2", "lognormal_cv3", "bimodal"):
            for s in S30:
                J.append(("X7", "Retry budget", dict(depth=3, leaf_dist=dist, seed=s, _policy_over=ov_r02)))
    if "X8" in which:
        # Combined defense (Deadlines + cancellation + budget) at refund ratio r = 0.2
        ov_r02 = {"client": dict(token_ratio=0.2), "tier": dict(token_ratio=0.2)}
        pol = "Deadlines + cancellation + budget"
        # Standard outage across depths 1-4 (paired with X1)
        for d in (1, 2, 3, 4):
            for s in S30:
                J.append(("X8_outage", pol, dict(depth=d, seed=s, _policy_over=ov_r02)))
        # High-load and harsh-trigger stress tests at depth 3 (paired with X1rho / X1harsh)
        for rho in (0.8, 0.9):
            for s in S20:
                J.append(("X8_stress", pol, dict(depth=3, lam=200 * rho, seed=s, _policy_over=ov_r02)))
        for s in S20:
            J.append(("X8_stress", pol, dict(depth=3, severity=0.3, out_len=60.0, seed=s, _policy_over=ov_r02)))
        # Broken mid-tier context propagation (paired with X6 / X6rho / X6d4)
        for s in S30:
            J.append(("X8_ctx", pol, dict(depth=3, cancel_ignore_tiers=(1, 2), deadline_drop_tiers=(1, 2),
                                          seed=s, _policy_over=ov_r02)))
        for s in S20:
            J.append(("X8_ctx", pol, dict(depth=3, lam=160.0, cancel_ignore_tiers=(1, 2), deadline_drop_tiers=(1, 2),
                                          seed=s, _policy_over=ov_r02)))
        for s in S30:
            J.append(("X8_ctx", pol, dict(depth=4, cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,),
                                          seed=s, _policy_over=ov_r02)))
        # Non-exponential leaf service times (paired with X7)
        for dist in ("det", "lognormal_cv2", "lognormal_cv3", "bimodal"):
            for s in S30:
                J.append(("X8_dist", pol, dict(depth=3, leaf_dist=dist, seed=s, _policy_over=ov_r02)))
        # Independent random leaf failures: calm + outage (paired with X3calm / X3outage)
        for fp in (0.01, 0.05, 0.1, 0.2):
            for s in S20:
                J.append(("X8_calm", pol, dict(depth=3, fail_prob=fp, severity=1.0, out_len=0.0,
                                               horizon=120.0, seed=s, _policy_over=ov_r02)))
        for s in range(1, 11):
            J.append(("X8_randout", pol, dict(depth=3, fail_prob=0.1, seed=s, _policy_over=ov_r02)))
    if "X7_corr" in which:
        # Correlated slowness control: leaf service time fixed per client request (not resampled on retry)
        dists = ("lognormal_cv2", "lognormal_cv3", "bimodal")
        ov_r02 = {"client": dict(token_ratio=0.2), "tier": dict(token_ratio=0.2)}
        pols = [
            ("Deadlines + cancellation", {}),
            ("Deadlines + cancellation + budget", {}),
            ("Deadlines + cancellation + budget", dict(_policy_over=ov_r02)),
            ("Deadlines + cancellation, leaf cannot abort", {}),
            ("Retry budget", {}),
            ("Full jitter", {}),
        ]
        for dist in dists:
            for pol, kw in pols:
                for s in S30:
                    J.append(("X7_corr", pol, dict(depth=3, leaf_dist=dist, correlated_svc=True, seed=s, **kw)))
    return J


def work(job):
    exp, policy, kw = job
    kw = dict(kw)
    extra = kw.pop("_policy_over", None)
    cfg = make_cfg(policy, **kw)
    if extra:
        cfg = replace(cfg, client=replace(cfg.client, **extra.get("client", {})),
                      tier=replace(cfg.tier, **extra.get("tier", {})))
    t0 = time.time()
    r = run(cfg)
    c = r.pop("counters")
    r.pop("busy_end", None)
    r.update(exp=exp, policy=policy, **{k: v for k, v in job[2].items() if k != "_policy_over"},
             over=json.dumps(extra) if extra else None, wall=time.time() - t0, offered=c["offered"],
             leaf_arr=c.get("arr%d" % cfg.depth, 0), leaf_work=c.get("leaf_work", 0),
             aborts_leaf=c.get("abort%d" % cfg.depth, 0))
    return r


def _wrap(item):
    key, j = item
    return key, work(j)


def main():
    which = sys.argv[1:]
    J = jobs(which)
    done = set()
    if os.path.exists(OUT):
        for line in open(OUT):
            done.add(json.loads(line)["key"])
    todo = [(json.dumps([j[0], j[1], sorted(j[2].items(), key=lambda kv: kv[0])], default=str, sort_keys=True), j) for j in J]
    todo = [t for t in todo if t[0] not in done]
    print(len(J), "jobs,", len(todo), "to do", flush=True)
    t0 = time.time()
    with Pool(WORKERS) as pool, open(OUT, "a") as f:
        for i, (key, r) in enumerate(pool.imap_unordered(_wrap, todo, chunksize=2)):
            r["key"] = key
            f.write(json.dumps(r) + "\n")
            f.flush()
            if i % 100 == 0:
                print(i, len(todo), f"{time.time() - t0:.0f}s", flush=True)
    print("done", f"{time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
