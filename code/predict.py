"""Model predictions for the simulated configurations (phase diagram + sweeps)."""
import json
import math
from dataclasses import replace

from model import M, classify, evaluate, fixed_points, goodput
from paths import DATA_DIR


def analyze(m: M, severity=0.5):
    """Return the model's view of one configuration under the standard trigger."""
    fps, _, _ = fixed_points(m)
    stable = [L for L, st in fps if st]
    unstable = [L for L, st in fps if not st]
    good = [L for L in stable if goodput(L, m) >= 0.95]
    bad = [L for L in stable if goodput(L, m) < 0.95]
    res = dict(n_fp=len(fps), healthy_exists=bool(good), stuck_exists=bool(bad))
    if bad:
        Ls = max(bad)
        res["stuck_rate"] = Ls
        res["stuck_goodput"] = goodput(Ls, m)
        lower_unstable = [u for u in unstable if u < Ls]
        res["tipping_rate"] = min(lower_unstable) if lower_unstable else None
    # reduced-capacity system during the outage
    mo = replace(m, c=max(1, round(m.c * severity)))
    fo, _, _ = fixed_points(mo)
    so = [L for L, st in fo if st]
    good_o = [L for L in so if goodput(L, mo) >= 0.95]
    res["outage_healthy_exists"] = bool(good_o)
    res["outage_rate"] = max(so) if so else None
    # prediction
    reach = (not good_o) and bad and res.get("tipping_rate") is not None and max(so) > res["tipping_rate"]
    res["reachable"] = bool(reach)
    if not good:
        res["pred"] = "overloaded"
    elif not bad or not reach:
        res["pred"] = "transient" if not good_o else "healthy"
    else:
        res["pred"] = "metastable" if res["stuck_goodput"] < 0.05 else "metastable (finite lifetime)"
    return res


def m_for(policy, **kw):
    base = dict(A_client=4, A_tier=4, budget=False, backoff_mean_factor=0.5)
    if policy == "No retries":
        base.update(A_client=1, A_tier=1)
    elif policy == "Client-only retries":
        base.update(A_tier=1)
    elif policy == "Retry budget":
        base.update(budget=True)
    elif policy in ("Exp. backoff", "Full jitter, 2x range"):
        base.update(backoff_mean_factor=1.0)
    elif policy == "Naive":
        base.update(backoff_mean_factor=0.0)
    base.update(kw)
    return M(**base)


if __name__ == "__main__":
    out = []
    for pol in ("Full jitter", "Retry budget"):
        for rho in (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9):
            for d in (1, 2, 3, 4):
                r = analyze(m_for(pol, lam=200 * rho, depth=d))
                r.update(kind="E4", policy=pol, rho=rho, depth=d)
                out.append(r)
                print("E4", pol, rho, d, r["pred"], {k: (round(v, 2) if isinstance(v, float) else v)
                                                      for k, v in r.items() if k in ("stuck_rate", "stuck_goodput", "tipping_rate", "outage_rate")}, flush=True)
    sweeps = [("leaf_q", (10, 25, 50, 100, 200)), ("tau", (0.1, 0.25, 0.5, 1.0)), ("A", (2, 3, 4, 5)),
              ("leaf_workers", (5, 10, 20)), ("mid_workers", (16, 64, 256))]
    for pol in ("Full jitter", "Retry budget"):
        for name, vals in sweeps:
            for v in vals:
                kw = dict(depth=3)
                if name == "leaf_q":
                    kw["K"] = v
                elif name == "tau":
                    kw["tau_leaf"] = v
                    kw["tau_step"] = v
                elif name == "A":
                    kw["A_client"] = v
                    kw["A_tier"] = v
                elif name == "leaf_workers":
                    kw["c"] = v
                    kw["svc"] = v / 200
                elif name == "mid_workers":
                    kw["W"] = v
                r = analyze(m_for(pol, **kw))
                r.update(kind="E5", policy=pol, sweep=name, value=v)
                out.append(r)
                print("E5", pol, name, v, r["pred"], flush=True)
    for d in (1, 2, 3, 4):
        for pol in ("No retries", "Naive", "Exp. backoff", "Full jitter", "Client-only retries", "Retry budget"):
            r = analyze(m_for(pol, depth=d))
            r.update(kind="E1", policy=pol, depth=d)
            out.append(r)
            print("E1", pol, d, r["pred"], flush=True)
    for lam in (110, 120, 130, 140, 150, 160, 170, 180):
        r = analyze(m_for("Full jitter", lam=lam, depth=1))
        r.update(kind="E7", lam=lam)
        out.append(r)
        print("E7", lam, r["pred"], round(r.get("stuck_goodput", -1), 3), flush=True)
    with open(DATA_DIR / "predictions.json", "w") as f:
        json.dump(out, f, default=float)
