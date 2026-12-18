"""Real gRPC testbed: client -> tier1 -> tier2 -> leaf, each a separate OS process.

Leaf: c workers (capacity gate), FIFO wait, bounded admission (maximum_concurrent_rpcs = c + K).
Mid tiers: W worker threads, bounded admission (W + Q), synchronous downstream calls with
per-attempt deadlines and application-level retry policies. gRPC does not cancel a handler
thread when its caller's deadline passes, so abandoned work continues (as in the simulator).

Usage: python3 testbed.py experiment --policy "Full jitter" --rep 1 --out tb.jsonl
"""
import argparse
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from concurrent import futures

import grpc
from paths import DATA_DIR

IDENT = None  # bytes in, bytes out


class Retry:
    def __init__(self, attempts, backoff_base, jitter, budget, drop_expired):
        self.attempts = attempts
        self.base = backoff_base
        self.jitter = jitter
        self.budget = budget
        self.drop = drop_expired
        self.tokens = 10.0
        self.lock = threading.Lock()

    def _record(self, ok):
        if not self.budget:
            return
        with self.lock:
            self.tokens = min(10.0, self.tokens + 0.1) if ok else max(0.0, self.tokens - 1.0)

    def _may_retry(self):
        if not self.budget:
            return True
        with self.lock:
            return self.tokens > 5.0

    def call(self, stub, timeout, payload=b"x"):
        for k in range(1, self.attempts + 1):
            try:
                stub(payload, timeout=timeout)
                self._record(True)
                return True
            except grpc.RpcError:
                self._record(False)
            if k == self.attempts or not self._may_retry():
                return False
            d = self.base * 2 ** (k - 1)
            time.sleep(random.uniform(0, d) if self.jitter else d)
        return False


def serve_leaf(port, workers, queue, svc, drop):
    state = {"cap": workers, "busy": 0}
    cond = threading.Condition()

    def handle(req, ctx):
        with cond:
            while state["busy"] >= state["cap"]:
                cond.wait()
            state["busy"] += 1
        try:
            if drop and ctx.time_remaining() is not None and ctx.time_remaining() <= 0:
                ctx.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "expired before start")
            time.sleep(random.expovariate(1.0 / svc))
            return b"ok"
        finally:
            with cond:
                state["busy"] -= 1
                cond.notify()

    def setcap(req, ctx):
        with cond:
            state["cap"] = int(req.decode())
            cond.notify_all()
        return b"ok"

    h = grpc.method_handlers_generic_handler("svc", {"Call": grpc.unary_unary_rpc_method_handler(handle)})
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers + queue + 4),
                         maximum_concurrent_rpcs=workers + queue, handlers=[h])
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    # control plane on its own port and thread pool, so the storm cannot block it
    hc = grpc.method_handlers_generic_handler("svc", {"SetCap": grpc.unary_unary_rpc_method_handler(setcap)})
    ctl = grpc.server(futures.ThreadPoolExecutor(max_workers=2), handlers=[hc])
    ctl.add_insecure_port(f"127.0.0.1:{port + 7}")
    ctl.start()
    server.wait_for_termination()


def serve_mid(port, down_port, workers, queue, timeout_down, retry):
    ch = grpc.insecure_channel(f"127.0.0.1:{down_port}")
    stub = ch.unary_unary("/svc/Call")

    def handle(req, ctx):
        if retry.drop and ctx.time_remaining() is not None and ctx.time_remaining() <= 0:
            ctx.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "expired before start")
        if retry.call(stub, timeout_down):
            return b"ok"
        ctx.abort(grpc.StatusCode.UNAVAILABLE, "downstream failed")

    h = grpc.method_handlers_generic_handler("svc", {"Call": grpc.unary_unary_rpc_method_handler(handle)})
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers),
                         maximum_concurrent_rpcs=workers + queue, handlers=[h])
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    server.wait_for_termination()


POLICIES = {
    "No retries": dict(attempts=1, tier_attempts=1, budget=False, drop=False),
    "Full jitter": dict(attempts=4, tier_attempts=4, budget=False, drop=False),
    "Client-only retries": dict(attempts=4, tier_attempts=1, budget=False, drop=False),
    "Retry budget": dict(attempts=4, tier_attempts=4, budget=True, drop=False),
    "Drop expired only": dict(attempts=4, tier_attempts=4, budget=False, drop=True),
    "Budget + drop expired": dict(attempts=4, tier_attempts=4, budget=True, drop=True),
}

P = dict(c=4, K=20, svc=0.1, W=32, Q=128, tau=0.5, base=0.05, lam=24.0,
         horizon=90.0, out_start=20.0, out_len=15.0, out_cap=2, depth=3)


def experiment(policy, rep, out, depth, lam):
    pol = POLICIES[policy]
    random.seed(rep)
    base_port = 50100 + 10 * (rep % 50)
    procs = []
    me = os.path.abspath(__file__)
    leaf_port = base_port
    procs.append(subprocess.Popen([sys.executable, me, "leaf", str(leaf_port), str(P["c"]), str(P["K"]),
                                   str(P["svc"]), str(int(pol["drop"]))]))
    down = leaf_port
    # mid tiers from the bottom up; calls into tier i time out after tau * (depth - i + 1)
    for i in range(depth - 1, 0, -1):
        port = base_port + i
        t_down = P["tau"] * (depth - (i + 1) + 1)
        procs.append(subprocess.Popen([sys.executable, me, "mid", str(port), str(down), str(P["W"]), str(P["Q"]),
                                       str(t_down), str(pol["tier_attempts"]), str(P["base"]),
                                       str(int(pol["budget"])), str(int(pol["drop"]))]))
        down = port
    top = down
    time.sleep(2.0)
    ch = grpc.insecure_channel(f"127.0.0.1:{top}")
    stub = ch.unary_unary("/svc/Call")
    ctl = grpc.insecure_channel(f"127.0.0.1:{leaf_port + 7}").unary_unary("/svc/SetCap")
    retry = Retry(pol["attempts"], P["base"], True, pol["budget"], pol["drop"])
    t_client = P["tau"] * depth
    results = []
    lock = threading.Lock()
    pool = futures.ThreadPoolExecutor(max_workers=3000)

    def one(t0):
        ok = retry.call(stub, t_client)
        with lock:
            results.append((t0, time.time() - T0, ok))

    T0 = time.time()
    state = {"out": False, "back": False}
    t = 0.0
    while t < P["horizon"]:
        t += random.expovariate(lam)
        now = time.time() - T0
        if t > now:
            time.sleep(t - now)
        if not state["out"] and t >= P["out_start"]:
            ctl(str(P["out_cap"]).encode(), timeout=2)
            state["out"] = True
        if not state["back"] and t >= P["out_start"] + P["out_len"]:
            ctl(str(P["c"]).encode(), timeout=2)
            state["back"] = True
        pool.submit(one, t)
    time.sleep(t_client * 4 + 3)
    for p in procs:
        p.send_signal(signal.SIGKILL)
    n = int(P["horizon"])
    off = [0] * n
    okb = [0] * n
    with lock:
        for t0, t1, ok in results:
            if int(t0) < n:
                off[int(t0)] += 1
            if ok and int(t1) < n:
                okb[int(t1)] += 1
    e = int(P["out_start"] + P["out_len"])
    rec = None
    for s in range(e, n - 10 + 1):
        if sum(off[s:s + 10]) and sum(okb[s:s + 10]) >= 0.95 * sum(off[s:s + 10]):
            rec = s - e
            break
    a = int(P["out_start"])
    rec_d = dict(policy=policy, rep=rep, depth=depth, lam=lam, recovery_s=rec, recovered=rec is not None,
                 baseline_success=sum(okb[5:a]) / max(1, sum(off[5:a])),
                 lost_frac=max(0, sum(off[a:n]) - sum(okb[a:n])) / max(1, sum(off[a:n])),
                 tail_success=sum(okb[n - 20:n]) / max(1, sum(off[n - 20:n])), ok=okb, offered=off)
    with open(out, "a") as f:
        f.write(json.dumps(rec_d) + "\n")
    print(policy, rep, depth, "recovered" if rec is not None else "STUCK", rec,
          round(rec_d["lost_frac"], 3), round(rec_d["tail_success"], 2), flush=True)
    os._exit(0)


if __name__ == "__main__":
    role = sys.argv[1]
    if role == "leaf":
        serve_leaf(int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]), bool(int(sys.argv[6])))
    elif role == "mid":
        port, down, W, Q, t_down, att, base, budget, drop = sys.argv[2:11]
        serve_mid(int(port), int(down), int(W), int(Q), float(t_down),
                  Retry(int(att), float(base), True, bool(int(budget)), bool(int(drop))))
    elif role == "experiment":
        ap = argparse.ArgumentParser()
        ap.add_argument("role")
        ap.add_argument("--policy")
        ap.add_argument("--rep", type=int)
        ap.add_argument("--out", default=str(DATA_DIR / "tb.jsonl"))
        ap.add_argument("--depth", type=int, default=3)
        ap.add_argument("--lam", type=float, default=P["lam"])
        a = ap.parse_args()
        experiment(a.policy, a.rep, a.out, a.depth, a.lam)
