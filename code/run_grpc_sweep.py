"""Resumable orchestrator for the real Go gRPC testbed sweep.

Runs 4-process Go gRPC experiments across up to `workers` isolated port ranges
with GOMAXPROCS=2 and nice priority so the host machine stays responsive.

Usage:
  python3 code/run_grpc_sweep.py --smoke
  python3 code/run_grpc_sweep.py --reps 10 --workers 2
  python3 code/run_grpc_sweep.py --policies "Deadlines + cancellation" "AIMD limit"
"""
import argparse
import json
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

from paths import CODE_DIR, DATA_DIR

BIN = CODE_DIR / "grpc_testbed" / "grpc_testbed"
DEFAULT_OUT = DATA_DIR / "tb_go.jsonl"
DEADLINE_OUT = DATA_DIR / "tb_go_deadlines.jsonl"
SERIAL_OUT = DATA_DIR / "tb_go_serial.jsonl"
EVICTION_OUT = DATA_DIR / "tb_go_eviction.jsonl"
SMALL_QUEUE = "Deadlines + cancellation, leaf cannot abort, eager K=25"
DEADLINE_POLICIES = ["Deadlines + cancellation (det)", "Deadlines + cancellation (det, shared deadline)"]
# Uninterruptible leaf: eager K=50, lazy K=50 and eager K=25 in one serial batch.
EVICTION_POLICIES = ["Deadlines + cancellation, leaf cannot abort",
                     "Deadlines + cancellation, leaf cannot abort, lazy leaf queue", SMALL_QUEUE]

SMOKE_POLICIES = [
    "Full jitter",
    "Deadlines + cancellation",
]

ALL_POLICIES = [
    "Full jitter",
    "Deadlines + cancellation",
    "Retry budget",
    "No retries",
    "Deadlines + cancellation, leaf cannot abort",
    "Deadlines + cancellation, leaf cannot abort, lazy leaf queue",
    "Deadlines + cancellation, tier 2 drops ctx",
    "Deadlines + cancellation + budget, tier 2 drops ctx",
    "AIMD limit",
    "Adaptive LIFO, every tier",
    "Adaptive LIFO, leaf only",
    "CoDel, every tier",
    "Deadlines + cancellation (det)",
    "Deadlines + cancellation + budget (det)",
]


# Fixed experiment settings passed to every run (the sweep varies only policy, rep and horizon).
DEPTH, LAM, OUT_START, OUT_LEN = 3, 120.0, 20, 15


def run_identity(policy, rep, depth, lam, horizon, out_start, out_len):
    """Every setting that makes two runs the same experiment. Resume and analysis dedupe on this,
    so a 600 s request can never be satisfied by (or merged with) a finished 90 s run."""
    return (policy, int(rep), int(depth), float(lam), int(horizon), int(out_start), int(out_len))


def record_identity(r):
    return run_identity(r["policy"], r["rep"], r["depth"], r["lam"], r["horizon"], r["out_start"], r["out_len"])


def load_done(out_path: Path):
    done = set()
    if out_path.exists():
        with open(out_path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                    done.add(record_identity(d))
                except json.JSONDecodeError:
                    pass
    return done


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--smoke", action="store_true", help="Run 1 rep of Full jitter + Deadlines+cancellation")
    ap.add_argument("--reps", type=int, default=10)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--horizon", type=int, default=90)
    ap.add_argument("--out")
    ap.add_argument("--deadline-study", action="store_true",
                    help="Run both fixed-service timeout scopes in a separate dataset")
    ap.add_argument("--serial-controls", action="store_true",
                    help="One testbed at a time, paired deadline scopes plus eager K=25")
    ap.add_argument("--eviction-controls", action="store_true",
                    help="One testbed at a time: eager K=50, lazy K=50 and eager K=25")
    ap.add_argument("--policies", nargs="+", metavar="NAME",
                    help="Run only these policies (exact names from ALL_POLICIES)")
    args = ap.parse_args()

    if not BIN.exists():
        print(f"ERROR: binary not found at {BIN}. Build it first with `go build`.", file=sys.stderr)
        sys.exit(1)

    if args.deadline_study and (args.smoke or args.policies):
        ap.error("--deadline-study runs the two matched policies together")
    out_path = Path(args.out or (DEADLINE_OUT if args.deadline_study else DEFAULT_OUT))
    if args.serial_controls and args.eviction_controls:
        ap.error("Run the serial and eviction controls separately")
    if args.serial_controls or args.eviction_controls:
        if args.deadline_study or args.smoke or args.policies or args.horizon != 90:
            ap.error("Serial controls require the standard 90 s horizon and their own policies")
        args.workers = 1
        out_path = Path(args.out or (SERIAL_OUT if args.serial_controls else EVICTION_OUT))
        others = {DEFAULT_OUT, DEADLINE_OUT, EVICTION_OUT if args.serial_controls else SERIAL_OUT}
        if out_path.resolve() in {o.resolve() for o in others}:
            ap.error("Serial controls must be recorded separately")
    elif out_path.resolve() in (SERIAL_OUT.resolve(), EVICTION_OUT.resolve()):
        ap.error("Use --serial-controls or --eviction-controls to write a serial dataset")
    if args.deadline_study and out_path.resolve() == DEFAULT_OUT.resolve():
        ap.error("Keep the matched deadline experiment separate from the original sweep")
    policies = SMOKE_POLICIES if args.smoke else ALL_POLICIES
    if args.deadline_study:
        policies = DEADLINE_POLICIES
    if args.serial_controls:
        policies = DEADLINE_POLICIES + [SMALL_QUEUE]
    if args.eviction_controls:
        policies = EVICTION_POLICIES
    if args.policies:
        unknown = [p for p in args.policies if p not in ALL_POLICIES]
        if unknown:
            sys.exit(f"unknown policies: {unknown}")
        policies = args.policies
    reps = 1 if args.smoke else args.reps
    done = load_done(out_path)

    jobs = queue.Queue()
    total = 0
    for rep in range(1, reps + 1):
        # Alternate deadline order between successive repetitions.
        reverse = (args.deadline_study or args.serial_controls or args.eviction_controls) and rep % 2 == 0
        for pol in (policies[::-1] if reverse else policies):
            if run_identity(pol, rep, DEPTH, LAM, args.horizon, OUT_START, OUT_LEN) not in done:
                jobs.put((pol, rep))
                total += 1

    print(f"gRPC Go sweep: {total} jobs to run ({len(done)} already done) -> {out_path}", flush=True)
    if total == 0:
        return

    t0 = time.time()
    completed = [0]
    lock = threading.Lock()
    failed = []

    def worker(wid):
        base_port = 52000 + wid * 200
        env = dict(os.environ)
        env["GOMAXPROCS"] = "2"
        while True:
            try:
                pol, rep = jobs.get_nowait()
            except queue.Empty:
                return
            cmd = [
                "nice", "-n", "15",
                str(BIN), "experiment",
                f"-policy={pol}",
                f"-rep={rep}",
                f"-depth={DEPTH}",
                f"-lam={LAM:g}",
                f"-base-port={base_port}",
                f"-horizon={args.horizon}",
                f"-out-start={OUT_START}",
                f"-out-len={OUT_LEN}",
                f"-out={out_path}",
            ]
            try:
                res = subprocess.run(cmd, env=env, timeout=args.horizon + 60, capture_output=True, text=True)
                with lock:
                    completed[0] += 1
                    elapsed = time.time() - t0
                    if res.returncode != 0:
                        failed.append((pol, rep, res.stderr.strip()))
                        print(f"[{completed[0]}/{total} {elapsed:.0f}s] FAIL {pol} rep={rep}: {res.stderr.strip()}", flush=True)
                    else:
                        line = res.stdout.strip().splitlines()[-1] if res.stdout.strip() else f"{pol} rep={rep}"
                        print(f"[{completed[0]}/{total} {elapsed:.0f}s] {line}", flush=True)
            except subprocess.TimeoutExpired:
                with lock:
                    completed[0] += 1
                    failed.append((pol, rep, "timeout"))
                    print(f"[{completed[0]}/{total}] TIMEOUT {pol} rep={rep}", flush=True)
            finally:
                jobs.task_done()
                time.sleep(1.0)

    n_workers = min(args.workers, total)
    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n_workers)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    print(f"Finished {completed[0]}/{total} jobs in {(time.time() - t0)/60:.1f} min ({len(failed)} failures)", flush=True)
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
