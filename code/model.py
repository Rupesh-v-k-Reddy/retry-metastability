"""Mean-field stability model of retry-induced metastability.

State variable: Lambda, the attempt arrival rate at the leaf.
Map:  Lambda -> leaf outcome mix (M/M/c/K with a timeout) -> per-layer outcome mix
      (enumerating retry sequences with mean durations) -> attempts per logical call
      at every layer -> worker-pool caps at mid tiers -> Phi(Lambda) = lambda * prod N_j.
Fixed points Lambda* = Phi(Lambda*). A stable fixed point with low goodput coexisting
with the healthy one marks a bistable (metastable-capable) configuration.
"""
import itertools
import math
from dataclasses import dataclass

import numpy as np


@dataclass
class M:
    lam: float = 120.0
    depth: int = 3
    A_client: int = 4
    A_tier: int = 4
    budget: bool = False
    token_ratio: float = 0.1
    c: int = 10
    svc: float = 0.05
    K: int = 50
    W: int = 64            # mid-tier workers
    mid_svc: float = 0.002
    tau_leaf: float = 0.25
    tau_step: float = 0.25
    net: float = 0.001
    base: float = 0.025
    backoff_mean_factor: float = 0.5   # E[delay] = factor * base * 2^(k-1); 0.5 = full jitter, 1 = exp, 0 = none
    fanout: int = 1

    def tau(self, j):
        """timeout used by caller layer j (0 = client); layer depth-1 calls the leaf."""
        return self.tau_leaf + self.tau_step * (self.depth - 1 - j)

    def attempts(self, j):
        return self.A_client if j == 0 else self.A_tier


def leaf_outcomes(Lam, m: M):
    """Stationary M/M/c/K with arrival rate Lam. Returns (s, r, t, Es):
    P(in-time success), P(reject), P(timeout), mean sojourn of in-time successes."""
    c, K, nu = m.c, m.K, 1.0 / m.svc
    a = Lam / nu
    logw = []
    for n in range(c + K + 1):
        if n <= c:
            logw.append(n * math.log(a) - math.lgamma(n + 1))
        else:
            logw.append(c * math.log(a) - math.lgamma(c + 1) + (n - c) * math.log(a / c))
    mx = max(logw)
    w = np.exp(np.array(logw) - mx)
    pi = w / w.sum()
    T = m.tau_leaf - 2 * m.net
    s = 0.0
    es = 0.0
    for n in range(c + K):          # admitted states
        if n < c:
            p = 1 - math.exp(-nu * T)
            # E[S | S<=T] for exponential
            e = (1 / nu - (T + 1 / nu) * math.exp(-nu * T)) / max(p, 1e-12)
        else:
            k = n - c + 1           # Erlang(k, c*nu) wait + Exp(nu) service
            p, e = _erlang_plus_exp(k, c * nu, nu, T)
        s += pi[n] * p
        es += pi[n] * p * e
    r = float(pi[c + K])
    s = min(max(s, 0.0), 1.0 - r)
    return s, r, max(0.0, 1 - s - r), (es / s if s > 0 else T) + 2 * m.net


_EP_CACHE = {}


def _erlang_plus_exp(k, mu, nu, T, n=4000):
    key = (k, mu, nu, T)
    if key in _EP_CACHE:
        return _EP_CACHE[key]
    # numerical: density of W ~ Erlang(k, mu) on a grid, then P(W+S<=T)
    x = np.linspace(0, T, n)
    dx = x[1] - x[0]
    logf = k * math.log(mu) + (k - 1) * np.log(np.maximum(x, 1e-300)) - mu * x - math.lgamma(k)
    f = np.exp(logf)
    tail = 1 - np.exp(-nu * (T - x))                   # P(S <= T - w)
    p = min(1.0, float(np.sum(f * tail) * dx))
    # E[W+S | W+S<=T] approx
    es_inner = (1 / nu - ((T - x) + 1 / nu) * np.exp(-nu * (T - x)))   # E[S;S<=T-w]
    e = float(np.sum(f * (x * tail + es_inner)) * dx) / max(p, 1e-12)
    _EP_CACHE[key] = (p, e)
    return p, e


def layer_step(s, r, d_s, d_r, d_t, A, tau_up, m: M, delay_k):
    """Given per-attempt outcome probabilities (success s with duration d_s, fast fail r with
    duration d_r, timeout t with duration d_t) at a caller with attempt limit A, return:
    N (mean attempts per logical call), and the logical call's outcome as seen by an upper caller
    whose timeout is tau_up: (s_up, r_up, d_s_up, d_r_up, hold) where hold is the mean
    duration of the logical call (time a worker is held)."""
    t = max(0.0, 1 - s - r)
    N = sum((1 - s) ** k for k in range(A))
    s_up = r_up = 0.0
    ds_acc = dr_acc = hold = 0.0
    for L in range(1, A + 1):
        for fails in itertools.product((0, 1), repeat=L - 1):    # 0 = fast fail, 1 = timeout
            p_f = 1.0
            dur = 0.0
            for i, f in enumerate(fails):
                p_f *= (t if f else r)
                dur += (d_t if f else d_r) + delay_k(i + 1)
            # outcome of attempt L: success, or (if L == A) a final failure
            p_succ = p_f * s
            d_succ = dur + d_s
            hold += p_succ * d_succ
            if d_succ <= tau_up:
                s_up += p_succ
                ds_acc += p_succ * d_succ
            if L == A:
                for f in (0, 1):
                    p = p_f * (t if f else r)
                    d = dur + (d_t if f else d_r)
                    hold += p * d
                    if d <= tau_up:
                        r_up += p
                        dr_acc += p * d
    return (N, s_up, r_up, ds_acc / s_up if s_up else tau_up, dr_acc / r_up if r_up else 0.0, hold)


def evaluate(Lam, m: M, iters=40):
    """Return (implied leaf attempt rate, client success probability, details) assuming leaf
    attempt rate Lam. Mid tiers saturate when offered concurrency exceeds W workers; a saturated
    tier rejects the excess and serves only stale requests (queue wait >> timeouts), which it still
    processes because callers do not cancel downstream work."""
    D = m.depth
    delay = lambda k: m.backoff_mean_factor * m.base * 2 ** (k - 1)
    leaf = leaf_outcomes(Lam, m)
    p = [0.0] * (D + 1)          # p[i] = reject prob at mid tier i (1..D-1)
    for _ in range(iters):
        s, r, t, d_s = leaf
        d_r = 2 * m.net
        N = [0.0] * D
        hold = [0.0] * D
        As = [0] * D
        for j in range(D - 1, -1, -1):
            A = m.attempts(j)
            if m.budget and A > 1 and s < 1.0 / (1.0 + m.token_ratio):
                A = 1
            As[j] = A
            tau_up = m.tau(j - 1) - 2 * m.net - m.mid_svc if j > 0 else math.inf
            N[j], s_up, r_up, ds_up, dr_up, hold[j] = layer_step(s, r, d_s, d_r, m.tau(j), A, tau_up, m, delay)
            if j > 0:
                if m.fanout > 1:
                    s_up, r_up = s_up ** m.fanout, 1 - (1 - r_up) ** m.fanout
                if p[j] > 0.01:                      # tier j saturated: admitted requests are stale
                    s, r = 0.0, p[j]
                else:
                    s, r = s_up, r_up
                d_s, d_r = ds_up + m.mid_svc + 2 * m.net, (dr_up + m.mid_svc + 2 * m.net) if p[j] <= 0.01 else 2 * m.net
            else:
                client_success = s_up
        # top-down rates
        rate = m.lam * N[0]          # attempts into tier 1 (or the leaf if D == 1)
        newp = [0.0] * (D + 1)
        for i in range(1, D):        # mid tier i receives `rate`
            H = m.mid_svc + m.fanout * hold[i]
            cap = m.W / max(H, 1e-9)
            adm = min(rate, cap)
            newp[i] = 1 - adm / rate if rate > 0 else 0.0
            rate = adm * m.fanout * N[i]
        delta = max(abs(a - b) for a, b in zip(p, newp))
        p = [0.5 * a + 0.5 * b for a, b in zip(p, newp)]
        if delta < 1e-4:
            break
    return rate, client_success, dict(s_leaf=leaf[0], r_leaf=leaf[1], N=N, p=p, A=As)


def phi(Lam, m: M):
    return evaluate(Lam, m)[0]


def goodput(Lam, m: M):
    return evaluate(Lam, m)[1]


def fixed_points(m: M, n=400):
    mu = m.c / m.svc
    lo, hi = m.lam * m.fanout ** (m.depth - 1) * 0.98, max(m.lam * 4 ** m.depth * 1.01, 3 * mu)
    grid = np.unique(np.concatenate([np.linspace(lo, 3 * mu, n), np.geomspace(3 * mu, hi, n // 2)]))
    g = np.array([phi(L, m) - L for L in grid])
    fps = []
    for i in range(len(grid) - 1):
        if g[i] == 0 or g[i] * g[i + 1] < 0:
            # linear interpolation for the root
            L = grid[i] - g[i] * (grid[i + 1] - grid[i]) / (g[i + 1] - g[i])
            stable = g[i] > g[i + 1]           # phi - L crosses from + to -
            fps.append((float(L), bool(stable)))
    return fps, grid, g


def classify(m: M):
    """Return 'healthy' (only a good stable state), 'bistable', or 'overloaded' (no good state)."""
    fps, _, _ = fixed_points(m)
    stable = [L for L, st in fps if st]
    good = [L for L in stable if goodput(L, m) >= 0.95]
    bad = [L for L in stable if goodput(L, m) < 0.95]
    if good and bad:
        return "bistable", fps
    if good:
        return "healthy", fps
    return "overloaded", fps


if __name__ == "__main__":
    for lam in (60, 80, 100, 120, 150, 170):
        for D in (1, 2, 3):
            m = M(lam=lam, depth=D)
            cls, fps = classify(m)
            print(lam, D, cls, [(round(L), st, round(goodput(L, m), 2)) for L, st in fps])


def barrier(m: M):
    """Barrier protecting the stuck state: integral of (phi(L) - L) from the unstable fixed
    point to the stuck stable point, in units of (attempts/s)^2, plus normalized forms."""
    fps, _, _ = fixed_points(m)
    stable = [L for L, st in fps if st]
    unstable = [L for L, st in fps if not st]
    bad = [L for L in stable if goodput(L, m) < 0.95]
    if not bad or not unstable:
        return None
    Ls = max(bad)
    Lu = max([u for u in unstable if u < Ls] or [None])
    if Lu is None:
        return None
    xs = np.linspace(Lu, Ls, 200)
    g = np.array([phi(x, m) - x for x in xs])
    B = float(np.trapezoid(g, xs))
    return dict(Lu=Lu, Ls=Ls, B=B, B_norm=B / Ls)
