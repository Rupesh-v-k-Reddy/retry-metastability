"""Compare stability-model predictions against simulation outcomes and a one-line heuristic.

Writes:
  * data/compare.json         - per-row comparison (all 126 prediction entries)
  * data/compare_summary.json - deduplicated accuracy counts (raw, intra-E5, distinct configs)
                                for both the fixed-point model and the one-line heuristic baseline.
"""
import json
from collections import defaultdict

from paths import DATA_DIR

DEFAULT_SWEEPS = {
    ("leaf_q", 50),
    ("tau", 0.25),
    ("A", 4),
    ("leaf_workers", 10),
    ("mid_workers", 64),
}


def sim_class(rs):
    n = len(rs)
    if sum(r["baseline_success"] < 0.95 for r in rs) > n / 2:
        return "overloaded"
    if sum(not r["recovered"] for r in rs) > n / 2:
        return "metastable"
    return "recovers"


def model_class(pred):
    return {"metastable": "metastable", "overloaded": "overloaded"}.get(pred, "recovers")


def heuristic_class(row):
    """One-line baseline rule from Section 5:
    'Stuck if two or more unbudgeted layers retry, depth >= 2 and load >= 50%; no healthy state at 90%.'
    """
    lam = row["lam"] if row["lam"] is not None else 120.0
    rho = lam / 200.0
    if rho >= 0.9 - 1e-9:
        return "overloaded"
    unbudgeted_multi = row["policy"] in ("Full jitter", "Exp. backoff", "Naive")
    if unbudgeted_multi and row["depth"] >= 2 and rho >= 0.5 - 1e-9:
        return "metastable"
    return "recovers"


def canonical_sweep(sweep, value):
    if (sweep, value) in DEFAULT_SWEEPS:
        return None, None
    return sweep, value


def dedup_rows(rows, mode):
    seen = {}
    for r in rows:
        sw, val = canonical_sweep(r["sweep"], r["value"])
        lam = r["lam"] if r["lam"] is not None else 120.0
        if mode == "all":
            k = (r["kind"], r["policy"], r["depth"], lam, r["sweep"], r["value"])
        elif mode == "e5_dedup":
            # Collapses the 5 repeated default rows inside E5 (126 -> 118)
            k = (r["kind"], r["policy"], r["depth"], lam, sw, val)
        elif mode == "distinct_keep_e7":
            # Collapses all cross-group duplicates while keeping E7 (600 s horizon) separate (126 -> 108)
            horizon_tag = "600s" if r["kind"] == "E7" else "240s"
            k = (horizon_tag, r["policy"], r["depth"], lam, sw, val)
        elif mode == "distinct_pure":
            # Strictly distinct parameter configurations ignoring horizon (126 -> 104)
            k = (r["policy"], r["depth"], lam, sw, val)
        else:
            raise ValueError(mode)
        if k not in seen:
            seen[k] = r
    return list(seen.values())


def main():
    P = json.load(open(DATA_DIR / "predictions.json"))
    R = [json.loads(l) for l in open(DATA_DIR / "results_v2.jsonl")]

    g = defaultdict(list)
    for r in R:
        g[(r["exp"], r["policy"], r.get("depth"), r.get("lam"), r.get("sweep"), r.get("value"))].append(r)

    rows = []
    for p in P:
        if p["kind"] == "E4":
            key = ("E4", p["policy"], p["depth"], 200 * p["rho"], None, None)
        elif p["kind"] == "E5":
            key = ("E5", p["policy"], 3, None, p["sweep"], p["value"])
        elif p["kind"] == "E1":
            key = ("E1", p["policy"], p["depth"], None, None, None)
        elif p["kind"] == "E7":
            key = ("E7", "Full jitter", 1, p["lam"], None, None)
        else:
            continue

        rs = []
        for k, v in g.items():
            if (
                k[0] == key[0]
                and k[1] == key[1]
                and (key[2] is None or k[2] == key[2])
                and (key[3] is None or abs((k[3] or 0) - key[3]) < 1e-6)
                and k[4] == key[4]
                and (key[5] is None or k[5] == key[5])
            ):
                rs += v
        if not rs:
            print("missing", key)
            continue

        sc = sim_class(rs)
        mc = model_class(p["pred"])
        row = dict(
            kind=p["kind"], policy=key[1], depth=key[2], lam=key[3], sweep=key[4], value=key[5],
            model=p["pred"], model_c=mc, sim=sc, agree=sc == mc,
            meta=sum(not r["recovered"] for r in rs), n=len(rs),
            stuck_goodput=p.get("stuck_goodput"), stuck_rate=p.get("stuck_rate"),
            tail_amp=sum(r["tail_leaf_amp"] for r in rs) / len(rs),
        )
        hc = heuristic_class(row)
        row["heuristic_c"] = hc
        row["heuristic_agree"] = sc == hc
        rows.append(row)

    summary = {}
    for mode in ("all", "e5_dedup", "distinct_keep_e7", "distinct_pure"):
        subset = dedup_rows(rows, mode)
        m_ok = sum(r["agree"] for r in subset)
        h_ok = sum(r["heuristic_agree"] for r in subset)
        summary[mode] = {
            "n": len(subset),
            "model_correct": m_ok,
            "model_pct": round(100.0 * m_ok / len(subset), 1),
            "heuristic_correct": h_ok,
            "heuristic_pct": round(100.0 * h_ok / len(subset), 1),
        }

    by_kind = defaultdict(lambda: [0, 0, 0])
    for r in rows:
        by_kind[r["kind"]][0] += int(r["agree"])
        by_kind[r["kind"]][1] += int(r["heuristic_agree"])
        by_kind[r["kind"]][2] += 1
        if not r["agree"]:
            print(
                "MISS", r["kind"], r["policy"], r["depth"], r["lam"], r["sweep"], r["value"],
                "model", r["model"], "sim", r["sim"], f"{r['meta']}/{r['n']}",
            )

    summary["by_kind"] = {
        k: {"model": f"{m}/{n}", "heuristic": f"{h}/{n}"} for k, (m, h, n) in by_kind.items()
    }
    print("By kind:", summary["by_kind"])
    for mode in ("all", "e5_dedup", "distinct_keep_e7", "distinct_pure"):
        s = summary[mode]
        print(
            f"{mode:18s}: model={s['model_correct']}/{s['n']} ({s['model_pct']}%) | "
            f"heuristic={s['heuristic_correct']}/{s['n']} ({s['heuristic_pct']}%)"
        )

    with open(DATA_DIR / "compare.json", "w") as f:
        json.dump(rows, f, default=float)
    with open(DATA_DIR / "compare_summary.json", "w") as f:
        json.dump(summary, f, indent=2)


if __name__ == "__main__":
    main()
