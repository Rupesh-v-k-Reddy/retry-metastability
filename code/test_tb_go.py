"""Regression checks for the Go gRPC testbed sweep and analysis (no testbed run needed)."""
import json
import tempfile
from pathlib import Path

from analyze_tb_go import group_name, recovery_profile
from run_grpc_sweep import DEPTH, LAM, OUT_LEN, OUT_START, load_done, run_identity


def _rec(horizon=90, recovered=True, recovery_s=0, ok=None, tail=1.0):
    off = [100] * horizon
    return dict(policy="Full jitter", rep=1, depth=DEPTH, lam=LAM, horizon=horizon,
                out_start=OUT_START, out_len=OUT_LEN, recovered=recovered, recovery_s=recovery_s,
                offered=off, ok=ok if ok is not None else list(off), tail_success=tail,
                key="Full jitter|3|1")  # v4.1-style key without the run length


def test_resume_does_not_reuse_other_horizon():
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "tb.jsonl"
        path.write_text(json.dumps(_rec(horizon=90)) + "\n")
        done = load_done(path)
        assert run_identity("Full jitter", 1, DEPTH, LAM, 90, OUT_START, OUT_LEN) in done
        assert run_identity("Full jitter", 1, DEPTH, LAM, 600, OUT_START, OUT_LEN) not in done


def test_analysis_keeps_horizons_apart():
    assert group_name(_rec(horizon=90)) == "Full jitter"
    assert group_name(_rec(horizon=600)) != "Full jitter"


def test_recovery_profile_separates_relapse_from_final_state():
    end = OUT_START + OUT_LEN
    ok = [100] * 90
    for s in range(end + 20, end + 25):  # a 5 s dip after first recovery, then healthy again
        ok[s] = 0
    assert recovery_profile(_rec(ok=ok, tail=1.0)) == (True, True)
    assert recovery_profile(_rec(tail=1.0)) == (False, True)
    assert recovery_profile(_rec(recovered=False, recovery_s=None, ok=[0] * 90, tail=0.0)) == (False, False)


def test_recovery_risk_set_and_boundary():
    from recovery import recovery_times
    def row(t, baseline=1):
        return dict(baseline_success=baseline, recovered=t is not None, recovery_s=t,
                    horizon=90, out_start=20, out_len=15)
    records = [row(0), row(45), row(None), row(None), row(1, .94)]
    result = recovery_times(records)
    assert result["at_risk"] == 4 and result["censored"] == 2 and result["excluded_pre"] == 1
    assert result["median"] == result["cutoff_s"] == 45 and result["p90"] is None
    assert recovery_times(records + [row(None)])["median"] is None
    assert recovery_times([row(1, .94)])["median"] is None


def test_window_sensitivity_uses_complete_windows_and_same_eligible_runs():
    from analyze_followup import window_sensitivity

    def row(ok, baseline=1):
        return dict(baseline_success=baseline,
                    series=dict(offered=[100] * 110, client_ok=[100] * 90 + ok))

    # Only the final five seconds qualify. A second run is excluded by its baseline.
    result = window_sensitivity([row([0] * 15 + [95] * 5), row([100] * 20, .94)])
    assert result["5"] == dict(median_s=15, recovered=1, at_risk=1, cutoff_s=15)
    assert result["10"] == dict(median_s=None, recovered=0, at_risk=1, cutoff_s=10)
    assert result["20"] == dict(median_s=None, recovered=0, at_risk=1, cutoff_s=0)


def test_exact_paired_discordance():
    from recovery import paired
    a = [dict(seed=i, bad=i < 5) for i in range(30)]
    b = [dict(seed=i, bad=5 <= i < 13) for i in reversed(range(30))]
    result = paired(a, b, lambda r: r["bad"])
    assert (result["left_only"], result["right_only"]) == (5, 8)
    assert result["exact_p"] == .5810546875
    assert paired(a, a, lambda r: r["bad"])["exact_p"] == 1
    for mismatch in (b[1:], b + [b[0]]):
        try:
            paired(a, mismatch, lambda r: r["bad"])
        except ValueError:
            continue
        raise AssertionError("Accepted incomplete or duplicate pair IDs")


def test_start_histogram_weights_runs_and_checks_accounting():
    from analyze_followup import NBINS, trace_summary

    def row(late, early):
        starts = [late] + [0] * (NBINS - 2) + [early]
        return {"slack_ms": {"trigger": dict(starts=starts, finished=starts.copy(),
                                             aborts=[0]*NBINS, fits=[0]*NBINS, worker_ms=starts)}}

    rows = [row(1, 9), row(90, 10)]
    result = trace_summary(rows, "trigger")
    assert result["under_50_share"] == .5 and result["under_50_count"] == 91
    rows[0]["slack_ms"]["trigger"]["finished"][0] = 0
    try:
        trace_summary(rows, "trigger")
    except ValueError:
        return
    raise AssertionError("Ignored an unaccounted start")


def test_replay_check_requires_matching_outcomes_and_complete_seeds():
    from analyze_followup import replay_check

    rows = [dict(seed=i, lost_frac=.1) for i in range(1, 31)]
    replay_check("control", list(reversed(rows)), rows)
    for bad in (rows[:-1], rows[:-1] + [rows[0]], rows[:-1] + [dict(seed=30, lost_frac=.2)]):
        try:
            replay_check("control", bad, rows)
        except ValueError:
            continue
        raise AssertionError("Accepted an inconsistent replay")
