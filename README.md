# Retry-Induced Metastability: Code, Model, Testbed, and Artifact

Artifact for **When Retries Prevent Recovery — An Empirical Study of Metastability in Multi-Tier Services** (Rupesh Vyshnav Kumar Reddy Thanakanti).

The version used for Paper 1 is tagged `paper-1-v1`. [Download the artifact](https://github.com/Rupesh-v-k-Reddy/retry-metastability/archive/refs/tags/paper-1-v1.zip) or clone that tag. Start with [Quick verification](#quick-verification) to check the archived results without rerunning the experiments. The manuscript is distributed separately.

The original sweeps contain 11,030 simulations. The follow-ups add 450, 630 and 900 records, a trajectory replay adds 180, and a retry-budget comparison adds 60 new runs. Of the 13,250 records, 750 replay earlier settings and seeds. The 235 gRPC runs comprise 140 original Go runs, 20 concurrent Go deadline controls, two serial batches of 30 Go controls and 15 Python runs. The archived buggy and superseded runs are excluded.

## Deadline comparison

With fixed 50 ms service, FIFO, cancellation and up to four client attempts, the application either renews 750 ms for each attempt or shares 750 ms across attempts and backoff. The endpoint is no qualifying 10 s goodput window before follow-up ends.

| Paired runs | Fresh | Shared | Fresh only / shared only | Exact two-sided McNemar p |
|---|---:|---:|---:|---:|
| X7 original-seed replay | 17/30 | 0/30 | 17 / 0 | 0.0000153 |
| Separate streams, seeds 101–130 | 13/30 | 0/30 | 13 / 0 | 0.000244 |
| Go, up to four simultaneous testbeds | 8/10 | 0/10 | 8 / 0 | 0.00781 |
| Go, one testbed at a time | 10/10 | 0/10 | 10 / 0 | 0.00195 |

In the original-seed replay, allowing just one client attempt left 0/30 runs without recovery and gave an 11.71% goodput deficit, close to 11.63% with the shared deadline. Both mid tiers still allowed four attempts. After capacity returned, the mean fraction of fixed-service starts with less than 50 ms remaining was 82.8% under fresh timeouts and 0.2% under a shared deadline on matched arrivals.

The original Go batch had 10/10 runs with no recovery under fresh timeouts and no shared arm. Both fresh-timeout runs with an early recovery in the concurrent follow-up ended below threshold. The serial batch showed the same 7/7 versus 0/7 split after dropping repetitions 3, 7 and 8 because at least one wall interval between consecutive run completions exceeded 100 s. This sensitivity check was chosen after seeing the timing logs. The full 10 pairs are primary. Both testbeds use timer-based service on one host.

## First recovery against sustained recovery

The 180 replays in `results_trajectories.jsonl` reproduce the archived results for six matched fixed-service configurations. Their per-second counts underpin `stats_first_recovery.json` and [Figure 3](figures/fig8_trajectories.svg) in the paper. The figure retains its historical filename.

`results_trajectory_budget.jsonl` adds 60 new runs: the 2.25 and 3 s shared deadlines with a retry budget (r = 0.1) at every caller, on the same arrivals. With the budget no request arriving after restoration started a second client attempt, every run qualified in the first window, none dipped again (against 28/30 at 3 s and 23/30 at 2.25 s) and none ended below 95% (against 16/30 at 3 s). The budget also limits retries during the outage, so this comparison cannot isolate the effect of post-restoration retries alone. For requests arriving from trigger onset to the simulation horizon (60 to 240 s, excluding 240 s), the budget reduced 750 ms misses from 26.4% to 8.9% at 2.25 s and from 43.6% to 8.9% at 3 s.

The primary analysis uses the first 10 s window reaching 95% goodput. The following exploratory check varies only the window length on the same 30 pairs. All runs qualified at every length. Times are Kaplan–Meier medians measured from capacity restoration to the start of the qualifying window.

| Goodput window | Shared 2.25 s deadline | Shared 3 s deadline |
|---|---:|---:|
| 5 s | 2 s | 3 s |
| 10 s (primary) | 8 s | 4 s |
| 20 s | 31 s | 6 s |

With 10 s windows, the 3 s deadline qualified earlier in 18 pairs and later in 11, with one tie (sign test p = 0.26). For requests arriving after **both** runs in a pair completed their first qualifying window, misses averaged 32.1% at 3 s and 9.4% at 2.25 s. The paired increase was 22.8 percentage points (95% interval 17.5–27.8). The 3 s deadline had more misses in 27/30 pairs. Table 8 and Figure 3 use each run's **own** first qualifying window for the per-run miss rates.

`python3 code/analyze_followup.py` writes the comparison to `window_sensitivity_s` in `data/stats_first_recovery.json`. For the depth-one E7 example, `python3 code/analyze_v2.py` records `eligible_end_below_95` in `data/stats_v2.json`. At 170 requests/s all seven runs with healthy baselines qualified at least once, and six of those seven ended below target.

## Shared budget length

A 750 ms shared budget left almost no room for a client retry (1.01 client attempts per arrival). `results_scope.jsonl` lengthens it on the same seeds, keeping four client attempts. Renewed timeouts allow up to 3 s of attempts plus at most 175 ms of backoff.

| Fixed service, seeds 101–130 | 750 ms | 1 s | 1.5 s | 2.25 s | 3 s | Renewed |
|---|---:|---:|---:|---:|---:|---:|
| Final 30 s below 95% | 0/30 | 0/30 | 0/30 | 1/30 | 16/30 | 20/30 |
| Mean final goodput | 100.0% | 100.0% | 100.0% | 99.8% | 95.9% | 58.7% |
| 750 ms misses | 11.7% | 10.7% | 14.6% | 26.4% | 43.6% | 81.5% |
| No first recovery | 0/30 | 0/30 | 0/30 | 0/30 | 0/30 | 13/30 |

A 3 s shared budget is not equivalent to renewal. Against renewal it lowered the deficit by 50.8 percentage points (paired 95% interval 41.8–59.5) and misses by 37.9 points (30.8–44.6). Only the share ending below 95% was similar (9 versus 5 discordant runs, p = 0.42), which cannot establish equivalence.

With tier 2 discarding context, the budget was varied in finer steps on both seed sets (60 runs per row). The 800–950 ms budgets were added after seeing the 750 ms and 1 s results.

| Context lost | 750 ms | 800 ms | 875 ms | 950 ms | 1 s | ≥1.5 s | Renewed |
|---|---:|---:|---:|---:|---:|---:|---:|
| No recovery (of 60) | 0 | 0 | 0 | 11 | 54 | 60 | 60 |
| Trigger arrivals that retried | 18.4% | 92.9% | 93.2% | 93.5% | 93.5% | 93.6% | 93.6% |
| Restored arrivals that retried | 0.1% | 6.1% | 7.6% | 48.2% | 93.1% | 100.0% | 100.0% |
| Final 30 s leaf attempts per arrival | 1.01 | 1.01 | 1.01 | 1.44 | 3.03 | 3.24 | 3.24 |

Retrying during the outage did not prevent recovery. Runs failed when requests arriving after restoration kept retrying. The retry counters in `sim3.py` only record which client requests started a second attempt; the replayed fresh and 750 ms arms reproduce the archived runs exactly.

## Queue eviction in Go

One serial batch, `tb_go_eviction.jsonl`, ran an uninterruptible leaf with eager K=50, lazy K=50 and eager K=25, alternating order by repetition.

| Leaf queue | No recovery | Later dip below 95% | 750 ms misses | Deficit |
|---|---:|---:|---:|---:|
| Eager K=50 | 10/10 | — | 84.5% | 58.4% |
| Lazy K=50 | 0/10 | 7/10 | 45.3% | 18.9% |
| Eager K=25 | 0/10 | 0/10 | 19.4% | 10.6% |

Both interventions restored recovery, and the smaller queue gave better client outcomes (later dips 0 versus 7 of 10, p = 0.0156). Delaying eviction was not necessary for recovery, but the batch does not separate eviction timing from queue capacity as the reason lazy eviction helped. In five runs one to three uninterruptible leaf services were still finishing when the counters were read. The analysis accepts this only when leaf accounting closes and no granted slot was returned.

## Other controls

- With exponential service at depth three and a shared deadline, full jitter alone left 30/30 runs without recovery. All recovered with propagated deadlines and cancellation. Adding the budget reduced attempts per arrival from 2.14 to 1.03. With context discarded at tier two, the shared deadline restored recovery in 30/30 runs but left a 20.1% deficit.
- At the default load with fresh timeouts and exponential service, deadline propagation alone restored recovery in all 30 three-tier runs. Adding cancellation reduced the mean deficit from 14.2% to 2.8% and 750 ms misses from 26.3% to 10.1%. The budget moved these to 2.9% and 2.9%. A late success can improve the windowed deficit while still missing 750 ms.
- The fixed-point classifier maps finite life to recovery. That prediction failed at 10× scale and with 256 mid-tier workers. At 83× the model predicted no recovery and matched all five runs. The original 104 configurations include model development data and exclude the scale checks.

## Repository Layout

```text
.
├── code/                    # Version-tracked simulators, model, drivers, analysis, figures, and tests
│   ├── paths.py             # Shared data/figure/paper path resolution
│   ├── sim2.py              # Audited discrete-event simulator (v2 baseline)
│   ├── sim3.py              # Extended simulator: deadlines, cancellation, CoDel/LIFO, random failures, AIMD
│   ├── test_sim2.py         # 19 verification tests (exact M/M/c/K, A^D amplification, token bucket, conservation)
│   ├── test_sim3.py         # 46 simulator and control tests
│   ├── test_tb_go.py        # Eight sweep and statistical checks
│   ├── recovery.py          # Censored recovery quantiles and exact paired tests
│   ├── run_controls.py      # X7 replay, separate random streams and exploratory service-start check
│   ├── analyze_controls.py  # Paired results and bootstrap contrasts
│   ├── run_followup.py      # Per-request cohorts, service-start histograms, client retry controls
│   ├── analyze_followup.py  # Validates traces, seeds, replays, serial Go records and paired contrasts
│   ├── check_scale.py       # Retrospective depth-one model checks at three scales
│   ├── run_tests.py         # Zero-dependency test runner (uses pytest if installed, stdlib shim otherwise)
│   ├── model.py             # Mean-field fixed-point stability model
│   ├── predict.py           # Generates data/predictions.json
│   ├── compare.py           # Model vs. simulation & one-line heuristic comparison (data/compare*.json)
│   ├── run_v2.py            # Experiment driver for E1-E8 (4,110 runs -> data/results_v2.jsonl)
│   ├── run_v3.py            # Experiment driver for X1-X8, X5A (AIMD), X4_10x (10x), X4 (83x)
│   ├── analyze_v2.py        # Wilson / bootstrap stats for v2 (-> data/stats_v2.json)
│   ├── analyze_v3.py        # Wilson / bootstrap stats for all v3 datasets (-> data/stats_v3.json)
│   ├── make_figures.py      # Pure-Python SVG generator for the eight figures (-> figures/)
│   ├── grpc_testbed/        # Real 4-process Go HTTP/2 gRPC testbed (main.go, main_test.go, go.mod)
│   ├── run_grpc_sweep.py    # Original 14-policy Go gRPC sweep and separate deadline and serial studies
│   ├── analyze_tb_go.py     # Wilson/bootstrap stats for Go gRPC testbed (-> data/stats_tb_go.json)
│   ├── testbed.py           # Secondary 4-process Python gRPC testbed
│   └── run_tb.sh            # Portable runner for the Python gRPC testbed
├── data/                    # Raw JSONL simulation/testbed runs and derived summary JSON files
│   ├── results_v2.jsonl     # 4,110 runs (E1, E2, E4, E5, E6, E7, E8)
│   ├── results_v3.jsonl     # 3,675 runs (X1, X2, X3, X4 83x, X5 budget/breaker/throttle)
│   ├── results_v3_aimd.jsonl# 230 runs (X5A corrected AIMD)
│   ├── results_v3_10x.jsonl # 95 runs (X4_10x reproducible 10x scale + 600 s depth-1 persistence)
│   ├── results_v3_x6_x7.jsonl # 1,910 runs (X6 partial cancellation + X7 non-exponential distributions)
│   ├── results_v3_x7_corr.jsonl # 540 runs (X7_corr correlated per-request heavy-tail control)
│   ├── results_v3_r02.jsonl # 470 runs (X8 combined defense at refund ratio r = 0.2)
│   ├── results_controls.jsonl # 450 records, 15 arms of 30
│   ├── stats_controls.json  # Paired endpoints, recovery estimates, exploratory bootstrap
│   ├── results_followup.jsonl # 630 records, 21 arms of 30 including 450 replays
│   ├── results_scope.jsonl  # 900 records, shared budget lengths for fixed, exponential and context-loss arms
│   ├── stats_followup.json  # Cohorts, histograms, replay checks, budget lengths and serial Go controls
│   ├── results_trajectories.jsonl # 180 replays of the matched fixed-service arms with per-second series
│   ├── results_trajectory_budget.jsonl # 60 runs: 2.25 and 3 s shared deadlines with a retry budget
│   ├── stats_first_recovery.json  # First recovery against later dips, misses after recovery, trajectories
│   ├── scale_check.json     # Depth-one scale predictions and observed recovery
│   ├── tb_go_deadlines.jsonl # 20 fixed-service runs, up to four testbeds at once
│   ├── tb_go_serial.jsonl   # 20 fixed-service and ten smaller-queue controls, one at a time
│   ├── tb_go_serial_timing.json # Rounded cumulative sweep times and source file digest
│   ├── tb_go_eviction.jsonl # 30 serial runs, eager K=50, lazy K=50 and eager K=25
│   ├── tb_go_eviction_progress.txt # Driver log with cumulative completion times (local path removed)
│   ├── results_v3_aimd_buggy.jsonl  # 180 runs from initial buggy AIMD (archived for transparency; unused)
│   ├── tb_go.jsonl          # 140 real Go HTTP/2 gRPC runs (14 policy configurations x 10 reps)
│   ├── tb_go_v4.0_prefix.jsonl # 130 runs from the pre-race-fix testbed (archived for transparency; unused)
│   ├── stats_tb_go.json     # Wilson/bootstrap statistics for Go gRPC testbed
│   ├── sim3_matched_go.json # Matched 90 s sim3 baselines (the lazy-leaf-queue variant uses sim3's leaf-cannot-abort run)
│   ├── tb.jsonl             # 15 real Python gRPC testbed runs
│   ├── predictions.json     # Model predictions
│   ├── stats_v2.json        # Grouped statistics for results_v2.jsonl
│   ├── stats_v3.json        # Grouped statistics across all v3 datasets
│   ├── compare.json         # Row-level model vs. simulation results
│   └── compare_summary.json # Deduplicated model and one-line heuristic accuracy
├── figures/                 # Eight generated SVG figures and their PDF copies
├── CHANGELOG.md             # Study history and audit corrections (includes manuscript revisions)
├── requirements.txt         # Optional Python dependencies (core sim & analysis use stdlib only)
└── LICENSE                  # MIT License
```

## Quick verification

Run the following from the repository root with Python 3.10 or later. The Python tests and analysis use the standard library. Regenerating the model predictions and scale checks separately requires NumPy. The PDF figures also require `rsvg-convert` from librsvg.

```bash
# Run 73 Python tests including 65 simulator checks
python3 code/run_tests.py

# Run eight Go gRPC unit tests (requires Go 1.22+)
go -C code/grpc_testbed test -v ./...

# Recompute all statistics, deduplicated model/heuristic scores, and all eight figures
python3 code/analyze_v2.py
python3 code/analyze_v3.py
python3 code/analyze_tb_go.py
python3 code/analyze_controls.py
python3 code/analyze_followup.py
python3 code/compare.py
python3 code/make_figures.py
```

## Full Reproduction

Install optional dependencies for the analytical model and gRPC testbed:

```bash
pip install -r requirements.txt
```

The original sweep drivers resume from existing results. To run the follow-up in fresh files, use new output paths as shown below. The analysis scripts read the supplied files under `data/`. Use a separate copy of the artifact to analyze replacement runs.

```bash
# Round 1 / v2 sweep: 4,110 runs (~36 min on 2 cores)
python3 code/run_v2.py

# Round 2 / v3 sweeps: X1, X2, X3, X5 (3,630 runs, ~45 min on 2 cores)
python3 code/run_v3.py X1 X2 X3 X5

# Corrected AIMD sweep: 230 runs (~3 min)
OUT=data/results_v3_aimd.jsonl python3 code/run_v3.py X5A

# 10x scale sweep: 95 runs (~1 min on 8 cores)
WORKERS=8 OUT=data/results_v3_10x.jsonl python3 code/run_v3.py X4_10x

# Partial cancellation (X6) + non-exponential distributions (X7): 1,910 runs (~4 min on 8 cores)
WORKERS=8 OUT=data/results_v3_x6_x7.jsonl python3 code/run_v3.py X6 X7

# Correlated per-request slowness control (X7_corr): 540 runs (~1.5 min on 8 cores)
WORKERS=8 OUT=data/results_v3_x7_corr.jsonl python3 code/run_v3.py X7_corr

# Combined defense (Deadlines + cancellation + budget) at r = 0.2 (X8): 470 runs (~30 s on 8 cores)
WORKERS=8 OUT=data/results_v3_r02.jsonl python3 code/run_v3.py X8

# 83x scale (10,000 req/s) sweep: 45 runs (~65 min on 2 cores)
python3 code/run_v3.py X4

# Analytical model predictions
python3 code/predict.py && python3 code/compare.py
python3 code/check_scale.py

# Real Go HTTP/2 gRPC testbed: 140 runs (14 policy configurations x 10 reps, ~110 min on 2 workers)
go -C code/grpc_testbed test -race ./...
go -C code/grpc_testbed build -o grpc_testbed .
python3 code/run_grpc_sweep.py --reps 10 --workers 2
python3 code/analyze_tb_go.py

# Follow-up controls. The simulator requires a new file and checks against the archived X7 data.
WORKERS=4 OUT=data/controls_rerun.jsonl python3 code/run_controls.py
python3 code/run_grpc_sweep.py --deadline-study --workers 4 --reps 10 --out data/go_deadlines_rerun.jsonl

# Serial controls, one four-process testbed at a time, about 46–55 minutes.
# Run separately from other experiments. Order reverses on even repetitions.
python3 code/run_grpc_sweep.py --serial-controls --reps 10 --out data/go_serial_rerun.jsonl

# Additional simulation controls, 21 groups of 30. Choose a new output path.
WORKERS=6 OUT=data/followup_rerun.jsonl python3 code/run_followup.py

# Shared client budgets, 30 groups of 30 including 3 replays (~2 min on 8 cores)
SCOPE=1 WORKERS=8 OUT=data/scope_rerun.jsonl python3 code/run_followup.py

# Trajectory replay of the six matched fixed-service arms, 180 runs with per-second series (~1 min on 6 cores)
TRAJ=1 WORKERS=6 OUT=data/trajectories_rerun.jsonl python3 code/run_followup.py

# The same two long deadlines with a retry budget, 60 new runs (~20 s on 6 cores)
TRAJ_BUDGET=1 WORKERS=6 OUT=data/trajectory_budget_rerun.jsonl python3 code/run_followup.py

# Serial eviction controls: eager K=50, lazy K=50, eager K=25, about 46 minutes.
# Run alone on the host. Order reverses on even repetitions.
python3 code/run_grpc_sweep.py --eviction-controls --reps 10 --out data/go_eviction_rerun.jsonl

# Secondary Python gRPC testbed: 15 runs (~40 min)
./code/run_tb.sh
```

## Reading the statistics

The original simulator consumes one random stream. Reusing the seed repeats a given configuration but does not guarantee identical arrivals or service across policies. The follow-up checks six archived fields on 30 original seeds, changes deadline scope on those seeds, and runs 13 arms on 30 new seeds with streams separated by arrival process, service tier and retry layer. Per-second offered counts match within each new seed. Service draws can attach to different requests. The service-start experiment was chosen after observing the fixed-service failures. Its metric follows arrivals through the drain and counts failures or completion after 750 ms.

The `recovery` object in the statistics gives eligible runs, excluded baselines, events, censoring and Kaplan–Meier quantiles. A null quantile is unreached or has no eligible runs. Recovery starts at the first complete 10 s window with at least 95% goodput. The last possible window starts 140 s after restoration in the standard simulator or 45 s in Go. Final goodput uses the last 30 s in simulation or 20 s in Go. The original v2 `meta` field includes runs with poor baselines for the original model comparison. Use `recovery.censored` for unresolved runs that began healthy. The field `lost_frac` is a windowed goodput deficit. In no-outage cells `calm_goodput` weights the two archived time intervals by duration. The second ratio uses one minus the clipped deficit. Per-second counts were not archived, so exact combined goodput is unavailable.

The second follow-up replays 15 groups of 30 to add measurements. It checks the archived outcomes before using the added counters. The six other groups cover a single top-level attempt on two seed sets, plus shared-clock full jitter, cancellation, cancellation with a budget and a broken hop using seeds 101–130. The shared client clock works independently of downstream propagation. The single-attempt control leaves both mid-tier limits at four.

`missed_750ms` is the share of arrivals from trigger onset to the horizon that fail or finish late, followed through the drain. It includes backoffs and uses scheduled arrival time in Go. Go starts the shared clock inside the client goroutine. The serial records report launch-loop delay before dispatch, which excludes subsequent scheduling and service delay. The retrospective timing check only runs for the archived file matching the SHA-256 digest in the timing log. For a new run, keep the driver's cumulative progress times separately.

`slack_ms` counts leaf service starts by time remaining on the leaf RPC in 10 ms bins. The two periods are [60, 90) and [90, 240) seconds, classified by start time. The trace follows each start to completion or abort. `fits` requires the sampled service and a 1 ms reply to beat the timeout. The histogram in `fig7_start_slack.svg` uses the mean of per-run start shares. A run with more retries has the same weight as any other run.

`scale_check.json` applies the original classifier to full jitter at depth one using each archive's worker count, queue size and offered rate. The 600 s checks reuse five seeds from the 10× sweep. These retrospective checks are separate from the 104 configurations in `compare_summary.json`.

When librsvg is installed, the figure generator also creates PDF copies in `paper/figures/`. The eight figure filenames retain their historical numbers. The manuscript numbers figures in order of appearance.
