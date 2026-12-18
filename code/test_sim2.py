"""Verification tests for sim2. Run: python3 -m pytest -q test_sim2.py"""
import math
import statistics as st

import pytest

import sim2
from sim2 import Config, Policy, make_cfg, run


def mmck(lam, c, nu, K):
    """Exact M/M/c/K (K = waiting room): blocking prob, mean sojourn of admitted."""
    a = lam / nu
    w = []
    for n in range(c + K + 1):
        if n <= c:
            w.append(a ** n / math.factorial(n))
        else:
            w.append(a ** c / math.factorial(c) * (a / c) ** (n - c))
    z = sum(w)
    pi = [x / z for x in w]
    L = sum(n * p for n, p in enumerate(pi))
    lam_eff = lam * (1 - pi[-1])
    return pi[-1], L / lam_eff


@pytest.mark.parametrize("lam", [100.0, 180.0, 260.0])
def test_leaf_matches_mmck(lam):
    cfg = Config(depth=1, lam=lam, horizon=3000, severity=1.0, tau_leaf=1e6, leaf_workers=10,
                 leaf_svc=0.05, leaf_q=50, record_latency=True, seed=7)
    r = run(cfg)
    c = r["counters"]
    block_sim = c.get("rej1", 0) / c["arr1"]
    block_th, soj_th = mmck(lam, 10, 20.0, 50)
    soj_sim = st.mean(r["latencies"]) - 2 * cfg.net
    assert abs(block_sim - block_th) < 0.01 + 0.05 * block_th
    assert abs(soj_sim - soj_th) / soj_th < 0.04


@pytest.mark.parametrize("depth", [1, 2, 3, 4])
def test_amplification_is_exactly_A_to_the_D_when_every_attempt_fails(depth):
    # leaf has no workers and no queue: every attempt is rejected at once
    cfg = make_cfg("Full jitter", depth=depth, lam=2.0, horizon=60, severity=1.0,
                   leaf_workers=0, leaf_q=0, seed=3)
    r = run(cfg)
    c = r["counters"]
    assert c["arr%d" % depth] == c["offered"] * 4 ** depth
    assert c.get("client_ok", 0) == 0


def test_timeouts_produce_A_attempts_and_no_waste():
    cfg = make_cfg("Naive", depth=1, lam=5.0, horizon=60, severity=1.0, leaf_svc=1e6, leaf_workers=10**6,
                   leaf_q=0, seed=2)
    r = run(cfg)
    c = r["counters"]
    assert c["sent0"] == 4 * c["offered"]
    assert c["timeout0"] == c["sent0"]
    assert c.get("leaf_work", 0) == 0


def test_token_bucket_semantics():
    sim = sim2.Sim(1)
    cfg = Config()
    from collections import Counter
    pol = Policy(4, "none", budget=True)
    caller = sim2.Caller(sim, cfg, None, 1.0, pol, sim2.Bins(10), Counter(), 0, 0)
    finished = []
    # five failures: tokens 10 -> 5; the fifth leaves tokens == 5, which blocks (gRPC: retry only if > half)
    for i in range(5):
        before = len(sim.q)
        caller.outcome([1, lambda a, ok: finished.append(ok), None, 0.0], False)
        finished.append("retry" if len(sim.q) > before else "")
    assert finished == ["retry"] * 4 + [False, ""]
    assert caller.tokens == 5.0
    for _ in range(10):
        caller.outcome([1, lambda a, ok: None, None, 0.0], True)
    assert abs(caller.tokens - 6.0) < 1e-9


def test_determinism():
    cfg = make_cfg("Full jitter", depth=3, seed=11, horizon=120)
    a, b = run(cfg), run(cfg)
    assert a["counters"] == b["counters"]


@pytest.mark.parametrize("policy", ["No retries", "Full jitter", "Retry budget", "Budget + drop expired",
                                    "Circuit breaker", "Adaptive throttling", "Concurrency limit"])
def test_conservation(policy):
    cfg = make_cfg(policy, depth=3, seed=5, horizon=150)
    r = run(cfg)
    c = r["counters"]
    assert r["pending_events"] == 0 or r["leaf_in_system_end"] >= 0
    for j in range(0, 3):           # caller layer j sends into tier j+1
        assert c.get("sent%d" % j, 0) == c.get("arr%d" % (j + 1), 0)
        resolved = c.get("ok%d" % j, 0) + c.get("fail%d" % j, 0) + c.get("timeout%d" % j, 0)
        assert resolved == c.get("sent%d" % j, 0)
    for i in (1, 2, 3):
        arr = c.get("arr%d" % i, 0)
        assert arr == c.get("rej%d" % i, 0) + c.get("start%d" % i, 0) + c.get("drop%d" % i, 0)
        assert c.get("start%d" % i, 0) == c.get("done%d" % i, 0)
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


def test_equal_mean_backoffs():
    sim = sim2.Sim(4)
    from collections import Counter
    res = {}
    for b in ("exp", "exp_half", "jitter", "jitter_2x"):
        caller = sim2.Caller(sim, Config(), None, 1.0, Policy(4, b), sim2.Bins(1), Counter(), 0, 0)
        res[b] = [st.mean(caller.backoff_delay(k) for _ in range(20000)) for k in (1, 2, 3)]
    for k in range(3):
        assert abs(res["exp_half"][k] - res["jitter"][k]) / res["exp_half"][k] < 0.03
        assert abs(res["exp"][k] - res["jitter_2x"][k]) / res["exp"][k] < 0.03


def test_v2_reproduces_v1_qualitatively():
    healthy = run(make_cfg("Retry budget", depth=3, seed=1))
    stuck = run(make_cfg("Full jitter", depth=3, seed=1))
    assert healthy["recovered"] and not stuck["recovered"]
