"""Tests for sim3. Run: python3 -m pytest -q test_sim3.py"""
import pytest

import sim2
import sim3


@pytest.mark.parametrize("policy", ["No retries", "Full jitter", "Retry budget", "Budget + drop expired",
                                    "Circuit breaker", "Adaptive throttling", "Concurrency limit",
                                    "Client-only retries"])
@pytest.mark.parametrize("depth", [1, 3])
def test_identical_to_sim2_when_new_options_off(policy, depth):
    a = sim2.run(sim2.make_cfg(policy, depth=depth, seed=9, horizon=120))
    b = sim3.run(sim3.make_cfg(policy, depth=depth, seed=9, horizon=120))
    ca = {k: v for k, v in a["counters"].items()}
    cb = {k: v for k, v in b["counters"].items()}
    assert ca == cb
    assert a["recovery_s"] == b["recovery_s"]


NEW = ["Deadline propagation", "Cancellation", "Deadlines + cancellation",
       "Deadlines + cancellation, leaf cannot abort", "Deadlines + cancellation + budget",
       "No retries + deadlines + cancellation", "AIMD limit"]


@pytest.mark.parametrize("policy", NEW)
def test_conservation_and_drain(policy):
    cfg = sim3.make_cfg(policy, depth=3, seed=5, horizon=150)
    r = sim3.run(cfg)
    c = r["counters"]
    assert r["pending_events"] == 0
    for i in (1, 2, 3):
        arr = c.get(f"arr{i}", 0)
        assert arr == c.get(f"rej{i}", 0) + c.get(f"start{i}", 0) + c.get(f"drop{i}", 0) + c.get(f"codel_drop{i}", 0)
        assert c.get(f"start{i}", 0) == c.get(f"done{i}", 0) + c.get(f"abort{i}", 0)
    assert all(b == 0 for b in r["busy_end"].values())
    for j in range(3):
        assert c.get(f"sent{j}", 0) == c.get(f"arr{j + 1}", 0)
        resolved = (c.get(f"ok{j}", 0) + c.get(f"fail{j}", 0) + c.get(f"timeout{j}", 0)
                    + c.get(f"cancel_sent{j}", 0))
        assert resolved == c.get(f"sent{j}", 0)
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


@pytest.mark.parametrize("q", ["lifo", "codel", "codel_lifo"])
def test_queue_disciplines_conserve(q):
    cfg = sim3.make_cfg("Full jitter", depth=3, seed=5, horizon=150, qdisc_mid=q, qdisc_leaf=q)
    r = sim3.run(cfg)
    c = r["counters"]
    assert r["pending_events"] == 0
    for i in (1, 2, 3):
        assert c.get(f"arr{i}", 0) == (c.get(f"rej{i}", 0) + c.get(f"start{i}", 0) + c.get(f"drop{i}", 0)
                                       + c.get(f"codel_drop{i}", 0))
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


def test_cancellation_stops_downstream_work_for_abandoned_calls():
    # leaf never answers in time; with cancellation, leaf work for abandoned attempts is aborted
    base = dict(depth=2, lam=5.0, horizon=60, severity=1.0, leaf_svc=10.0, leaf_workers=10000, leaf_q=0, seed=2)
    off = sim3.run(sim3.make_cfg("Full jitter", **base))
    on = sim3.run(sim3.make_cfg("Deadlines + cancellation", **base))
    assert off["counters"].get("abort2", 0) == 0
    c = on["counters"]
    assert c.get("abort2", 0) + c.get("done2", 0) == c["start2"] and c.get("abort2", 0) > 0.9 * c["start2"]
    # without cancellation the mid tier keeps retrying after its caller gave up (4 x 4 leaf attempts);
    # with deadline propagation it stops when the client's deadline passes
    assert on["counters"]["arr2"] < off["counters"]["arr2"]


def test_deadline_propagation_shrinks_timeouts():
    cfg = sim3.make_cfg("Deadline propagation", depth=3, lam=5.0, horizon=40, severity=1.0, leaf_svc=10.0,
                        leaf_workers=10000, leaf_q=0, seed=1)
    r = sim3.run(cfg)
    c = r["counters"]
    # the tier above the leaf can never make more attempts than fit inside its caller's deadline
    assert c.get("deadline_stop2", 0) + c.get("deadline_skip2", 0) > 0


def test_independent_failures_rate():
    cfg = sim3.make_cfg("No retries", depth=1, lam=100.0, horizon=200, severity=1.0, fail_prob=0.05,
                        tau_leaf=10.0, seed=3)
    r = sim3.run(cfg)
    c = r["counters"]
    rate = c["leaf_random_fail"] / c["leaf_work"]
    assert abs(rate - 0.05) < 0.006


@pytest.mark.parametrize("broken", [(1,), (2,), (1, 2)])
def test_partial_cancel_ignores_broken_tier_and_conserves(broken):
    cfg = sim3.make_cfg("Deadlines + cancellation", depth=3, seed=5, horizon=150,
                        cancel_ignore_tiers=broken, deadline_drop_tiers=broken)
    r = sim3.run(cfg)
    c = r["counters"]
    assert r["pending_events"] == 0
    assert all(b == 0 for b in r["busy_end"].values())
    for i in broken:
        assert c.get(f"abort{i}", 0) == 0
        assert c.get(f"cancel_ignored{i}", 0) > 0
    for i in (1, 2, 3):
        arr = c.get(f"arr{i}", 0)
        assert arr == c.get(f"rej{i}", 0) + c.get(f"start{i}", 0) + c.get(f"drop{i}", 0) + c.get(f"codel_drop{i}", 0)
        assert c.get(f"start{i}", 0) == c.get(f"done{i}", 0) + c.get(f"abort{i}", 0)
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


@pytest.mark.parametrize("dist", ["det", "lognormal_cv2", "lognormal_cv3", "bimodal"])
def test_leaf_distributions_mean_and_conservation(dist):
    import statistics as st
    # Check mean service time matches 50 ms on an uncongested single-tier leaf
    cfg_mean = sim3.make_cfg("No retries", depth=1, lam=50.0, horizon=600, severity=1.0,
                             tau_leaf=1e6, leaf_workers=1000, leaf_q=0, leaf_dist=dist,
                             record_latency=True, seed=7)
    rm = sim3.run(cfg_mean)
    mean_svc = st.mean(rm["latencies"]) - 2 * cfg_mean.net
    assert abs(mean_svc - cfg_mean.leaf_svc) / cfg_mean.leaf_svc < 0.06
    # Check exact conservation at depth 3 under outage
    cfg = sim3.make_cfg("Deadlines + cancellation", depth=3, seed=5, horizon=150, leaf_dist=dist)
    r = sim3.run(cfg)
    c = r["counters"]
    assert r["pending_events"] == 0
    assert all(b == 0 for b in r["busy_end"].values())
    for i in (1, 2, 3):
        arr = c.get(f"arr{i}", 0)
        assert arr == c.get(f"rej{i}", 0) + c.get(f"start{i}", 0) + c.get(f"drop{i}", 0) + c.get(f"codel_drop{i}", 0)
        assert c.get(f"start{i}", 0) == c.get(f"done{i}", 0) + c.get(f"abort{i}", 0)
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


def test_correlated_svc_prevents_tail_truncation_and_conserves():
    # With bimodal service (5% slow tail, mean 525 ms), ~3.1% of requests exceed tau_leaf = 0.25 s.
    # Under correlated_svc=True, retries keep the same intrinsic leaf service time and cannot
    # complete within 0.25 s, so calm baseline success must stay below 98% (unlike independent resampling).
    indep = sim3.run(sim3.make_cfg("Deadlines + cancellation", depth=3, seed=5, horizon=120,
                                   severity=1.0, out_len=0.0, leaf_dist="bimodal", correlated_svc=False))
    corr = sim3.run(sim3.make_cfg("Deadlines + cancellation", depth=3, seed=5, horizon=120,
                                  severity=1.0, out_len=0.0, leaf_dist="bimodal", correlated_svc=True))
    assert indep["baseline_success"] > 0.99
    assert corr["baseline_success"] < 0.98
    c = corr["counters"]
    assert corr["pending_events"] == 0
    assert all(b == 0 for b in corr["busy_end"].values())
    for i in (1, 2, 3):
        arr = c.get(f"arr{i}", 0)
        assert arr == c.get(f"rej{i}", 0) + c.get(f"start{i}", 0) + c.get(f"drop{i}", 0) + c.get(f"codel_drop{i}", 0)
        assert c.get(f"start{i}", 0) == c.get(f"done{i}", 0) + c.get(f"abort{i}", 0)
    assert c["offered"] == c.get("client_ok", 0) + c.get("client_fail", 0)


def test_split_arrivals_survive_policy_change():
    args = dict(seed=105, horizon=55, out_start=20, out_len=10, split_streams=True)
    a, b = [sim3.run(sim3.make_cfg(p, **args), keep_series=True)
            for p in ("Full jitter", "Deadlines + cancellation")]
    assert a["series"]["offered"] == b["series"]["offered"]
    assert a["series"]["leaf_arrivals"] != b["series"]["leaf_arrivals"]


def test_client_deadline_covers_all_attempts():
    args = dict(seed=102, horizon=55, out_start=20, out_len=10, split_streams=True,
                leaf_dist="det", record_latency=True, cohort_slo=.75)
    def experiment(**kw):
        return sim3.run(sim3.make_cfg("Deadlines + cancellation", **args, **kw), keep_series=True)
    fresh = experiment()
    shared = experiment(client_deadline=.75)
    assert max(fresh["latencies"]) > .75
    assert max(shared["latencies"]) <= .75 + 1e-9
    assert shared["counters"]["cohort"] == sum(shared["series"]["offered"][20:])


def test_longer_shared_budget_allows_client_retries():
    args = dict(seed=102, horizon=55, out_start=20, out_len=10, split_streams=True,
                leaf_dist="det", record_latency=True, cohort_slo=.75)
    r = sim3.run(sim3.make_cfg("Deadlines + cancellation", client_deadline=2.25, **args))
    c = r["counters"]
    assert max(r["latencies"]) <= 2.25 + 1e-9
    assert c["sent0"] > c["offered"]  # the budget leaves room for a second client attempt
    assert c.get("cohort_success", 0) > c.get("on_time", 0)  # some successes exceed 750 ms


def test_retry_counters_are_observational():
    args = dict(seed=103, horizon=55, out_start=20, out_len=10, split_streams=True,
                cancel_ignore_tiers=(2,), deadline_drop_tiers=(2,), client_deadline=.875)
    plain = sim3.run(sim3.make_cfg("Deadlines + cancellation", **args))
    traced = sim3.run(sim3.make_cfg("Deadlines + cancellation", cohort_slo=.75, **args))
    c = traced["counters"]
    assert traced["events"] == plain["events"] and traced["lost_frac"] == plain["lost_frac"]
    assert c["trigger_calls"] + c["restored_calls"] == c["cohort"]
    assert 0 < c["trigger_retried"] <= c["trigger_calls"]
    assert 0 <= c["restored_retried"] <= c["restored_calls"]


def test_arrival_second_bins_match_cohort_counters():
    args = dict(seed=102, horizon=55, out_start=20, out_len=10, split_streams=True,
                leaf_dist="det", client_deadline=2.25)
    plain = sim3.run(sim3.make_cfg("Deadlines + cancellation", **args))
    r = sim3.run(sim3.make_cfg("Deadlines + cancellation", cohort_slo=.75, **args), keep_series=True)
    c, s = r["counters"], r["series"]
    assert r["events"] == plain["events"] and r["lost_frac"] == plain["lost_frac"]
    assert sum(s["arr_on_time"]) == c["on_time"] and sum(s["arr_ok"]) == c["cohort_success"]
    assert sum(s["arr_ok"][:20]) == 0 and c["cohort_success"] > c["on_time"]


def test_service_start_rejection_conserves_work():
    cfg = sim3.make_cfg("Deadlines + cancellation + budget", horizon=55, out_start=20,
                        out_len=10, client_deadline=.75, min_leaf_service=.05,
                        leaf_dist="det", seed=105, split_streams=True)
    r = sim3.run(cfg)
    c = r["counters"]
    assert c["slack_reject"] > 0
    assert c["arr3"] == sum(c.get(k, 0) for k in ("rej3", "start3", "drop3", "slack_reject"))
    assert c["start3"] == c.get("done3", 0) + c.get("abort3", 0)
    assert r["pending_events"] == r["leaf_in_system_end"] == 0


def test_application_clock_does_not_enable_server_controls():
    # Force fast rejections and a tiny client timeout. Retrying beyond the
    # total deadline is impossible, but servers still ignore the parent clock.
    cfg = sim3.make_cfg("Full jitter", leaf_workers=0, leaf_q=0, out_len=0,
                        client_deadline=.004, split_streams=True, horizon=2)
    assert not cfg.deadline_prop and not cfg.cancel
    _, _, _, leaf, tiers, client = sim3.build(cfg)
    assert client.honor_deadline and not tiers[1].caller.honor_deadline
    assert not leaf.cfg.deadline_prop
    c = sim3.run(cfg)["counters"]
    assert c["sent0"] == c["offered"] and c["deadline_stop0"] > 0
    assert c["sent2"] > c["sent0"] and c.get("abort3", 0) == 0


def test_start_trace_is_observational():
    from run_followup import StartTrace
    cfg = sim3.make_cfg("Deadlines + cancellation", seed=4, horizon=35,
                        out_start=12, out_len=8, leaf_dist="det")
    tracer = StartTrace(cfg)
    plain = sim3.run(cfg)
    observed = sim3.run(cfg, start_trace=tracer)
    assert plain == observed
    profile = tracer.result()
    assert sum(profile["trigger"]["starts"][:5]) > 0
    assert sum(profile["trigger"]["fits"][:5]) == 0
    assert sum(profile["restored"]["starts"]) > 0


def test_histogram_uses_start_phase_and_strict_threshold():
    from run_followup import StartTrace
    observer = StartTrace(sim3.make_cfg(out_start=0, out_len=.025, horizon=1))
    class Attempt:
        pass
    for slack in (.049999, .050, .0505, .052):
        att = Attempt()
        att.deadline = slack
        observer.start(att, 0, .05)
        observer.finish(att, .05, aborted=slack < .05)
    bins = observer.result()
    assert bins["trigger"]["starts"][4:6] == [1, 3]
    assert bins["trigger"]["fits"][4:6] == [0, 1]
    assert sum(bins["restored"]["starts"]) == 0
