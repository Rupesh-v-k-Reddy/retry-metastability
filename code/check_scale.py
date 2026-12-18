"""Evaluate the original model at the archived base and larger depth-1 scales.

This is a retrospective check. The original 104-configuration denominator is
deliberately unchanged. The 600 s rows reuse the first five 10x seeds.
"""
import json
from collections import defaultdict

from analyze_controls import records
from compare import model_class, sim_class
from paths import DATA_DIR
from predict import analyze, m_for
from recovery import recovery_times


def main():
    groups = defaultdict(list)
    for filename in ("results_v3", "results_v3_10x"):
        for row in records(filename):
            if (row["exp"] in ("X1", "X4", "X4_10x", "X4_10x_long")
                    and row["depth"] == 1 and row["policy"] == "Full jitter"):
                groups[row["exp"]].append(row)
    output = []
    cache = {}
    for exp, n in (("X1", 30), ("X4_10x", 10), ("X4_10x_long", 5), ("X4", 5)):
        rows = groups[exp]
        if sorted(r["seed"] for r in rows) != list(range(1, n+1)):
            raise ValueError(f"Bad seed set in {exp}")
        row = rows[0]
        m = m_for("Full jitter", depth=1, lam=row.get("lam", 120),
                  c=row.get("leaf_workers", 10), K=row.get("leaf_q", 50),
                  svc=row.get("leaf_svc", .05))
        key = (m.c, m.K, m.lam, m.svc)
        if key not in cache:
            cache[key] = analyze(m)
        pred = cache[key]
        entry = dict(exp=exp, workers=m.c, queue=m.K, rate=m.lam,
                     horizon=row.get("horizon", 240), recovery=recovery_times(rows),
                     prediction=pred, mapped=model_class(pred["pred"]),
                     observed=sim_class(rows))
        entry["matched"] = entry["mapped"] == entry["observed"]
        output.append(entry)
        print(exp, pred["pred"], pred.get("stuck_goodput"), entry["observed"], flush=True)
    with (DATA_DIR/"scale_check.json").open("w") as f:
        json.dump(output, f, indent=2, allow_nan=False, default=float)
        f.write("\n")


if __name__ == "__main__":
    main()
