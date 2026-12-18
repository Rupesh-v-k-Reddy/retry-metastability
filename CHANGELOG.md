# Changelog

Revision history of the study and artifact across versions.

## Sharpened framing and retry-budget intervention, 14 December 2026

- Stated one claim in the abstract, introduction and conclusion: how the client bounds a logical request, and whether requests keep retrying after capacity returns, decide both whether a chain recovers and whether the recovery lasts. Each research question now opens with its answer.
- Rewrote RQ3 around a fragile metric (time to first recovery: not significant, ordering flips with the window) and a robust one (misses after recovery: 32.1% against 9.4%, 27 of 30 pairs), moved the evidence from other settings forward, and explained the disagreement arithmetically: after recovery 94.7% of requests at 3 s eventually succeeded, just below the 95% target.
- Added 60 new runs (`data/results_trajectory_budget.jsonl`): the 2.25 and 3 s shared deadlines with a retry budget on the same arrivals. The budget removed post-restoration retries, every later dip and every run ending below 95%. It also limits retries during the outage, which the text states.
- Moved correlated slowness and the service-start check to the appendix, merged the implications into one section, and shortened the conclusion.
- Used "shared deadline" for the client clock and kept "retry budget" for tokens throughout. Labelled the two miss-rate alignments in RQ3.

## First recovery against sustained recovery, 14 December 2026

- Organized the paper around when retries prevent recovery (RQ1), when cancellation fails to restore useful service (RQ2) and whether first recovery implies sustained recovery (RQ3, Figure 3).
- Reported recovery at the tested deadlines and kept the E7 comparison at 170 requests/s within the seven runs that began healthy. All seven reached the target and six ended below it.
- Added an exploratory check of 5, 10 and 20 s recovery windows on the same 30 matched pairs, with 10 s as the primary definition. The observed ordering of median first recovery times reversed at 5 s. The analysis uses the last complete window for each length as its censoring time.
- Added observer-only `arr_ok` and `arr_on_time` bins to `sim3.py`, indexed by arrival second, with a test that they leave runs unchanged and sum to the cohort counters.
- Replayed the six matched fixed-service arms with per-second series (`data/results_trajectories.jsonl`, 180 records, no new runs). Every replay reproduces its archived summary, and the series reproduce each first recovery and final goodput.
- A 3 s shared budget reached a first qualifying window sooner than 2.25 s by median (4 against 8 s), but the paired evidence is inconclusive (sign test p = 0.26). After both runs of a pair had recovered, misses were 32.1% against 9.4% (+22.8 points, 17.5–27.8). The 3 s runs kept 33.9% of post-restoration requests retrying and crossed the 95% line 27.4 times per run. No run of either arm ended below 90%, so the dips are reported as degraded service, not a second collapse.
- The post-recovery measures were defined after inspecting the trajectories; the threats section says so.

## Shared budget length and same-batch eviction, 14 December 2026

- Added shared client budgets of 1, 1.5, 2.25 and 3 s for fixed and exponential service, and 750 ms to 3 s in finer steps (including 800, 875 and 950 ms) with tier 2 discarding context, on both seed sets. The 900-record file includes 90 replays that reproduce the archived fresh and 750 ms context-loss runs.
- Corrected two claims from the first draft of this revision. A 3 s shared budget is not equivalent to renewal: it cut the fixed-service deficit by 50.8 points and misses by 37.9 points, and only the share of runs ending below 95% was similar. With context lost, recovery did not require suppressing client retries: at 800 and 875 ms about 93% of trigger arrivals retried and all 60 runs recovered. Runs failed from about 950 ms, when requests arriving after restoration kept retrying.
- Added observational counters to `sim3.py` for client requests that started a second attempt, split by arrival during the trigger or after restoration, with a test that they leave runs unchanged.
- Reported final 30 s leaf traffic. With context lost it was 3.25 attempts per arrival under renewal and 1.01 with the 750 ms budget.
- Ran eager K=50, lazy K=50 and eager K=25 in one serial Go batch of 30. Both interventions restored recovery. The smaller queue avoided later dips (0/10 against 7/10) and cut misses from 45.3% to 19.4%. The batch does not separate eviction timing from queue capacity. Five runs with uninterruptible service still had leaf work finishing when counters were read; the analysis checks that leaf accounting closes and no granted slot was returned.
- Reframed the abstract, introduction and conclusion around how the client bounds a logical request, stated findings in the contributions, explained the identical full-jitter rows, clarified the Go timing exclusion and removed the page break after the introduction.

## Deadline scope and queue controls, 14 December 2026

- Measured remaining time at leaf service start, aborts and worker occupancy. The trace separates starts during the trigger from those after capacity returned. Renamed the observed cycle late-start livelock. Cancellation reduced the frequency of no recovery with fixed service.
- Added 630 simulation records, including 450 verified replays for additional measurements. Reported 750 ms request misses alongside windowed deficits. Compared a shared deadline with a single top-level attempt and retained four attempts at each mid tier.
- Repeated the depth-three exponential comparisons on matched arrival streams. A shared deadline preserved the main recovery contrast but changed the broken-hop result from 30/30 runs without recovery to 0/30.
- Added 30 serial Go controls, including 20 fixed-service runs and ten with a smaller eager queue. All shared-deadline and smaller-queue runs recovered. No fixed-service run with fresh timeouts recovered. Recorded dispatch delay and checked sensitivity to long wall-clock intervals.
- Moved detailed policy and RPC comparisons to the appendix. Removed the backoff prediction and software citation, distinguished prior multi-tier and emulation studies, and added retrospective model checks at scale. The finite-life label missed the 10× result.

## Empirical revision, 14 December 2026

- Scoped recovery to a finite window and separated first recovery, final goodput, pre-trigger failure and the goodput deficit. Moved the model and secondary sweeps to appendices.
- Added the shared 750 ms client deadline comparison to the simulator and Go testbed. The fixed-service replay reproduced all 30 original seeds. No-recovery counts changed from 17/30 to 0/30 on replay, 13/30 to 0/30 with separate streams, and 8/10 to 0/10 in the new Go batch. The original Go fixed-service batch remains separate.
- Retained the original 11,030 simulation records. Added 450 control records, including 30 replays, and 20 Go runs. A shared seed in the original simulator does not guarantee matching workloads. The separate-stream controls check offered arrivals by second.
- Added exact paired McNemar contrasts, discordant counts and recovery quantiles with administrative right censoring. Figure data now exclude pre-trigger failures from recovery times. The no-outage summary uses the duration-weighted ratios available in the archived data.
- Kept the service-start check exploratory and reported both fixed and exponential results. Updated related work from the Arolla authors and USENIX record, the original Explorer project and the gRPC retry specification. The refund ratio 0.1 is a study setting. Earlier references to a gRPC default in this history are superseded.

## v4.2 (Run identity, recovery profile, metric definitions)

- **Fixed a sweep resume bug:** resume and analysis deduplicated on `policy|depth|rep`, so a request for 600 s runs could be satisfied by finished 90 s runs and the analysis could pool them. Both now use `run_identity` (policy, rep, depth, load, horizon, trigger start and length) from `code/run_grpc_sweep.py`; non-standard settings are analysed as separate groups. The Go record `key` now names every setting. Existing records need no change.
- **Recovery profile:** `code/analyze_tb_go.py` reports, per policy, runs that fell below 95% in a later 10 s window after first recovering and runs that ended healthy (final 20 s goodput >= 95%). It changes no classification: `leaf cannot abort` 1 relapse, 0/10 end healthy; lazy leaf queue 6/10 brief dips (lowest window 85-93%), 10/10 end healthy; every other policy 0 relapses.
- **Added `code/test_tb_go.py`** (3 checks, run by `code/run_tests.py`); the resume check fails under the old key logic.
- **Added `X8` combined-defense $r = 0.2$ sweep (`data/results_v3_r02.jsonl`, 470 runs):** tested `Deadlines + cancellation + budget` with `token_ratio = 0.2` across standard outages (depths 1--4, 0/30 stuck each, 2.9--3.0% lost), high load ($\rho = 0.8, 0.9$) and harsh triggers (0/20 each, 6.5--17.3% lost), broken mid-tier context propagation (0/30 at d=3/4, 3.0--3.1% lost; 0/20 at $\rho = 0.8$, 6.5% lost), deterministic and heavy-tailed/bimodal leaf service (0/30 stuck, 9.4% lost on deterministic, 0.0--0.4% on heavy-tailed), calm independent random failures (100.0% success at 10% failure vs. 92.7% at $r = 0.1$, 83.1% at 20%), and 10% random failure + 30 s outage (0/10 stuck, 4.3% lost vs. 10.2% at $r = 0.1$).
- **Added `correlated_svc` and `X7_corr` correlated-slowness control (`data/results_v3_x7_corr.jsonl`, 540 runs; total 11,030 simulation runs; +1 test in `code/test_sim3.py`):** fixes each client request's intrinsic leaf service time across retries across lognormal ($\text{CV} = 2, 3$) and bimodal distributions. Standalone `Retry budget` collapses pre-trigger (30/30 pre, 42.7--52.2% lost) despite 1.05--1.06x attempt amplification because retries concentrate on the 2.9--3.5% heaviest queries carrying 27--48% of leaf work; standalone `Deadlines + cancellation` degrades below 95% baseline (11--30/30 pre, 5.9--15.8% lost) from repeated 250 ms aborted retries; only `Deadlines + cancellation + budget` stays healthy (0/30 stuck, 0/30 pre, 3.6--4.6% lost at $r = 0.1$ and 4.0--5.6% at $r = 0.2$).
- **Paper:** defines recovery operationally and "lost requests" as a goodput deficit over a window (identical in simulators and testbeds); reports final state for the testbeds; adds `X8` and `X7_corr` results across Tables `tab:exp2`, `tab:cancel`, `tab:partialcancel`, `tab:randfail`, and `tab:dists` to back the $r = 0.2$ combined-defense recommendation empirically; test counts updated (56 simulator + 3 analysis + 6 Go = 65 total).

## v4.1 (Testbed race fix, per-tier slot audit, divergence test)

- **Fixed a worker-slot leak race in `code/grpc_testbed/main.go` (`workerPool.acquire`):** a slot granted to a waiter whose context expired before it observed the grant was never released (the hand-back sat inside `if !it.dead`, which `dispatchLocked` had already set). Hand-back now runs unconditionally and is counted as `grant_cancelled` (no phantom `started`).
- **Added `stress_test.go`:** `TestAcquireCancelRaceNoSlotLeak` (64 goroutines x 3,000 acquires on a 2-worker pool; fails on the v4.0 code with both slots leaked, passes on the fix) and `TestLazyCancelKeepsQueueSlot`. All 6 Go tests pass under `go test -race`.
- **Per-tier slot audit:** mid tiers now serve the control `Stats` endpoint (port + 7); every run records `leaf_stats` and `mid_stats` with `busy`, `qlen` and `grant_cancelled`. `code/analyze_tb_go.py` reports the audit per policy.
- **New policy `Deadlines + cancellation, leaf cannot abort, lazy leaf queue`** (`-lazy-cancel`): the leaf keeps cancelled waiters queued until dequeue, as `sim3.py` does.
- **Reran the 6 cancellation policies plus the new policy with the fixed binary (70 runs, 0 failures, 54 min).** `data/tb_go.jsonl` now holds 140 runs (70 unaffected v4.0 runs + 70 new); all 130 v4.0 runs are archived unchanged in `data/tb_go_v4.0_prefix.jsonl` and are not used.
  - The race never fired in the real testbed (`grant_cancelled = 0` at every tier in all 70 runs), and every rerun policy matches its v4.0 result within 0.7 points (e.g. `leaf cannot abort` 9/10, 57.2% -> 9/10, 57.3%).
  - **Divergence explained:** with lazy leaf-queue removal, `leaf cannot abort` recovers in 10/10 runs (17.8% lost), matching `sim3` (0/10 stuck, 21.1%), against 9/10 stuck (57.3%) with Go's eager removal.
- **Paper, figure and README updated:** `paper/main.tex` (abstract, run and test counts, Go table with the lazy-queue row and rerun numbers, new "Testbed audit" paragraph, divergence paragraph rewritten around the lazy-eviction experiment, stale `sim3` table caption fixed), `figures/fig6_grpc_go.svg`/`.pdf` (lazy-queue row, height sized to rows), `README.md` (140-run dataset, archive file, `go test -race` step).

## v4.0 (Real 4-Process Go HTTP/2 gRPC Validation)

- **Figures embedded in the paper:** `paper/main.tex` now includes Figures 1–5 as `figure` environments with captions and `\ref` cross-references, replacing the bare `figures/*.svg` path mentions.
- `code/make_figures.py` also writes `figures/fig*.pdf` (via `rsvg-convert` from librsvg, when installed) for LaTeX to include.

- **Built real Go HTTP/2 gRPC testbed (`code/grpc_testbed/main.go`, 4 unit tests in `main_test.go`, `code/run_grpc_sweep.py`, `code/analyze_tb_go.py`):**
  - Matches `sim3.py` parameters 1:1 (`c=10`, 50 ms leaf, `W=64` mid tiers, `120 req/s`, 4 separate OS processes over HTTP/2 gRPC with `MaxConcurrentStreams=10000` and isolated control port).
  - Supports real HTTP/2 `context.Context` deadline & `RST_STREAM` cancellation, broken mid-tier context (`context.Background()`), token-bucket retry budget, Netflix AIMD, Adaptive LIFO, CoDel, and deterministic leaf service.
  - Hardened with dynamic free-port allocation (`findFreePortBlock`), child-exit monitoring, signal cleanup, and refusal to record runs with `baseline < 5%` or `leaf_arr == 0`.
- **Executed 130 clean Go gRPC runs (`data/tb_go.jsonl`, 13 policies x 10 reps, 0 failures, 98.5--100.2% baseline across all runs):**
  - 12 of 13 policies match the matched 90 s `sim3` baseline (`data/sim3_matched_go.json`) within 0.0--1.4 percentage points, confirming end-to-end cancellation (0/10 stuck, 1.6% lost vs. 10/10, 98.9% for full jitter), single-hop context drop (10/10, 97.0%; rescued to 0/10, 3.5% by adding a budget), AIMD (0/10, 8.4%), whole-path vs. leaf-only Adaptive LIFO (0/10, 3.6% vs. 10/10, 91.6%), CoDel (0/10, 6.4%), and deterministic cancellation livelock (10/10, 89.9%; rescued to 0/10, 11.0% by adding a budget).
  - Uncovered a real-system divergence for `Deadlines + cancellation, leaf cannot abort` (9/10 stuck, 57.2% lost in Go vs. 0/10, 21.1% in `sim3`) driven by eager queue eviction on `<-ctx.Done()` without leaf-side work abortion.
- **Added `figures/fig6_grpc_go.svg`, updated `paper/main.tex` and `README.md`.**

## v3.2 (Partial Cancellation & Non-Exponential Service Times)

- **Extended `code/sim3.py` (preserving exact backward compatibility):**
  - Added `cancel_ignore_tiers` and `deadline_drop_tiers` to model partial mid-tier cancellation and context-propagation failures.
  - Added `leaf_dist` (`exp`, `det`, `lognormal_cv2`, `lognormal_cv3`, `bimodal`, all exact 50 ms mean).
- **Added 7 new automated tests in `code/test_sim3.py`** (total **55/55** passing).
- **Ran 1,910 new simulations (`data/results_v3_x6_x7.jsonl`; total 10,020 simulation runs):**
  - **X6 (620 runs, partial mid-tier cancellation):** One mid tier dropping request context (cancel + deadline) breaks end-to-end cancellation back to 30/30 stuck (98.4--99.0% lost) at depths 3 and 4; forwarding deadlines rescues dropped cancel RPCs (0/30 stuck); pairing `Deadlines + cancellation + budget` survives even when every mid tier drops full context (0/30 stuck, 2.9% lost at rho=0.6; 0/20, 6.5% lost at rho=0.8).
  - **X7 (1,290 runs, non-exponential service times):** Heavy tails/bimodal cause unprotected `Full jitter` (up to 7/30) and `Circuit breaker` (13/30 bimodal) to collapse pre-trigger; deterministic 50 ms service exposes a FIFO cancellation livelock under `Deadlines + cancellation` alone (17/30 stuck, 70.9% lost), which `Deadlines + cancellation + budget` (0/30, 9.0% lost), whole-path CoDel/LIFO (0/30, 2.9--5.4%), and AIMD (0/30, 6.6%) eliminate.
- **Updated `code/make_figures.py` (`figures/fig5_x6_x7.svg`), `paper/main.tex`, and `README.md`.**

## v3.1 (Tier 1 Publication & Artifact Cleanup)

- **Repository structure & version tracking:** Organized all Python/shell code under `code/`, raw and derived datasets under `data/`, vector figures under `figures/`, and LaTeX source under `paper/`. Initialized Git with baseline tag `v3.0-original`.
- **Reproducible 10x scale sweep (`X4_10x`):** Added a balanced 10x scale driver to `code/run_v3.py` (10 seeds per cell across `Full jitter`, `Retry budget`, and `Deadlines + cancellation` at depths 1 & 3 and utilizations 0.4 & 0.6, plus five 600 s depth-1 persistence runs; 95 runs total) archived in `data/results_v3_10x.jsonl`.
- **Artifact bug fixes:**
  - Removed a hardcoded local path in `code/run_tb.sh`.
  - Updated `code/analyze_v3.py` to ingest `results_v3.jsonl`, `results_v3_aimd.jsonl`, and `results_v3_10x.jsonl` and write `data/stats_v3.json`.
  - Removed duplicate `X5aimd` jobs from `X5` in `code/run_v3.py` (kept in `X5A`).
  - Updated `code/compare.py` to compute exact deduplicated accuracy across all views (`116/126`, `108/118`, `98/108`, `94/104`) alongside the one-line heuristic baseline (`113/126`, `105/118`, `95/108`, `91/104`) and write `data/compare_summary.json`.
  - Added `code/make_figures.py` (zero-dependency SVG figure generator for Figures 1–4), `code/run_tests.py`, `requirements.txt`, and `LICENSE`.
  - Updated `README.md` to reflect v3 title, layout, and files.
- **Manuscript fixes (`paper/main.tex`, `paper/references.bib`):**
  - Properly typeset all 5 display equations and inline math in LaTeX.
  - Completed missing authors, venues, years, and URLs in references `[3]`, `[6]`, `[8]`, and `[10]`.
  - Fixed stale section reference (`Section 7.5` -> `Section 7.9`) and group count (`eight` -> `seven`).
  - Aligned 10x scale counts across Abstract, Section 6, Section 7.6, and Section 9 with `data/results_v3_10x.jsonl`.
  - Reported both intra-E5 (`108/118` vs `105/118`) and strictly distinct (`94/104` vs `91/104`) model accuracy.

## v3.0 (Third Round — Cancellation, Queue Disciplines, Random Failures, Scale, AIMD)

- Added `sim3.py` and 29 verification tests (exact equivalence to `sim2.py` when new options are off; 48 tests total).
- Showed that end-to-end cancellation removes the stuck state at every tested depth/load and cuts lost requests to the outage capacity floor (2.8% vs. 16.2% for a retry budget).
- Showed CoDel and adaptive LIFO break metastability only when deployed at every tier; deadline propagation alone fails at 80% load.
- Showed depth-1 recovery is a small-system finite-size artifact that disappears at 10x and 83x scale (10,000 req/s).
- Evaluated independent random failures (showing gRPC's default `r = 0.1` budget disables retries above 9.1% failure rate, while `r >= 0.2` preserves retries at 10% failure).
- Added AIMD adaptive concurrency limiter (and documented/fixed a bug where measuring in-flight after decrement prevented growth from limit 1).
- Documented limits of the fixed-point model (stuck rate is a worker-pool cap; structure was tuned on depth-3 counters; one-line heuristic baseline).
- Withdrew untested v2 claim that budgets remain protective under autoscaling and LIFO queues.

## v2.0 (Second Round — Audit, Fixed-Point Model, gRPC Testbed)

- Audited and rewrote simulator (`sim2.py`, 19 automated tests including exact M/M/c/K agreement).
- Corrected v1 arithmetic error on depth-1 recovery (`4 x 120 = 480 > 200`); explained finite-lifetime stuck states via positive stuck goodput `g*`.
- Separated backoff randomness from mean delay using equal-mean pairs (showing randomness has <1% effect on amplification).
- Ran full 2x2 factorial ablation separating retry budgets (prevent stuck state) from dropping expired work (cuts loss by 6.4 points).
- Separated distinct control types (attempt limit, retry budget, concurrency limit, worker pool).
- Removed non-binding `"cap 1 s"` description; expanded seed counts from 5 to 20–30 with Wilson and bootstrap intervals.
- Added mean-field fixed-point stability model (`model.py`) and 4-process Python gRPC testbed (`testbed.py`).
- Expanded related work to cite Mehan & Saluja (2026) and single-server analytic models.

## v1.0 (Initial Simulation Study)

- Initial 690-run discrete-event simulation across 9 retry policies, depths 1–4, 3 outage severities, and 5 seeds.
