"""Paired binary outcomes and time to the first qualifying window."""
from collections import Counter
from math import ceil, comb


def recovery_times(rows, *, window_s=10):
    """Kaplan–Meier quantiles, conditional on a healthy baseline.

    Each cell has a single administrative censoring time. Up to that time
    the KM cumulative recovery probability is exactly events so far / n,
    including ties at the final possible window start before censoring.
    """
    cutoffs = {int(r.get("horizon", 240)) - int(r.get("out_start", 60) + r.get("out_len", 30)) - window_s
               for r in rows}
    if len(cutoffs) != 1:
        raise ValueError("Expected a nonempty group with one follow-up horizon")
    cutoff = cutoffs.pop()
    if cutoff < 0:
        raise ValueError("No complete recovery window")
    healthy = [r for r in rows if r["baseline_success"] >= .95]
    if any(r["recovered"] != (r["recovery_s"] is not None) for r in healthy):
        raise ValueError("Inconsistent recovery indicator and time")
    times = sorted(r["recovery_s"] for r in healthy if r["recovered"])
    if any(t < 0 or t > cutoff for t in times):
        raise ValueError("Event outside the observable interval")
    n = len(healthy)

    def quantile(p):
        rank = ceil(p * n)
        return times[rank-1] if 0 < rank <= len(times) else None

    return dict(at_risk=n, excluded_pre=len(rows)-n, events=len(times),
                censored=n-len(times), cutoff_s=cutoff,
                q25=quantile(.25), median=quantile(.5), q75=quantile(.75),
                p90=quantile(.90), maximum=quantile(1))


def paired(a, b, outcome):
    """Exact two-sided McNemar test. Both arms must have the same unique IDs."""
    def index(rows):
        data = {r.get("rep", r.get("seed")): r for r in rows}
        if None in data or not data or len(data) != len(rows):
            raise ValueError("Required one record per seed or repetition")
        return data

    left, right = index(a), index(b)
    if left.keys() != right.keys():
        raise ValueError("Mismatched pair IDs")
    pairs = [(left[k], right[k]) for k in sorted(left)]
    if any(x.get("arrivals_sha256") != y.get("arrivals_sha256") for x,y in pairs if x.get("split_streams")):
        raise ValueError("Matched-stream arrival bins differ")
    if any(x["offered"] != y["offered"] for x,y in pairs if isinstance(x.get("offered"), list)):
        raise ValueError("Go repetitions have different offered arrivals")
    cells = Counter((bool(outcome(x)), bool(outcome(y))) for x,y in pairs)
    l, r = cells[True, False], cells[False, True]
    n = l + r
    p = min(1., 2*sum(comb(n, i) for i in range(min(l,r)+1)) / (2 ** n))
    return dict(pairs=len(pairs), left_only=l, right_only=r, both=cells[True,True],
                neither=cells[False,False], exact_p=p)
