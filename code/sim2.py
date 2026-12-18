"""Retry-storm simulator, version 2 (audited).

Topology: open-loop client -> tier 1 -> ... -> tier D (leaf, shared dependency).
Tiers 1..D-1 are thread-per-request: a worker is held for its local step AND for
all downstream logical calls (with retries). Every tier has a bounded FIFO queue;
a full queue rejects immediately. By default callers do not cancel downstream work
when they time out; work completed for an abandoned attempt is "wasted".

Retry controls are kept distinct (see the paper's terminology section):
  * attempt limit      -- max attempts per logical call (Policy.max_attempts)
  * retry budget       -- per-caller token bucket shared by all calls (Policy.budget)
  * concurrency limit  -- per-caller cap on attempts in flight (Policy.max_inflight)
  * worker pool        -- per-tier server concurrency (Config.*_workers)
"""
import heapq
import math
import random
from collections import deque
from dataclasses import dataclass, field, replace


# ----------------------------------------------------------------------------- engine
class Sim:
    __slots__ = ("t", "q", "seq", "rng", "events")

    def __init__(self, seed):
        self.t = 0.0
        self.q = []
        self.seq = 0
        self.rng = random.Random(seed)
        self.events = 0

    def at(self, t, fn, *args):
        assert t >= self.t - 1e-12, "event scheduled in the past"
        self.seq += 1
        heapq.heappush(self.q, (t, self.seq, fn, args))

    def run(self, until):
        q = self.q
        while q and q[0][0] <= until:
            t, _, fn, args = heapq.heappop(q)
            self.t = t
            self.events += 1
            fn(*args)


# ----------------------------------------------------------------------------- config
@dataclass(frozen=True)
class Policy:
    max_attempts: int = 1           # attempt limit per logical call (1 = no retries)
    backoff: str = "none"           # none | exp | exp_half | jitter | jitter_2x
    base: float = 0.025             # first backoff step (s)
    cap: float = 1.0                # cap on a single backoff step (s)
    budget: bool = False            # gRPC-style retry throttling token bucket
    max_tokens: float = 10.0
    token_ratio: float = 0.1
    breaker: bool = False           # consecutive-window circuit breaker
    br_window: int = 20
    br_threshold: float = 0.5
    br_open: float = 5.0
    throttle: bool = False          # SRE client-side adaptive throttling
    k: float = 2.0
    thr_window: int = 120
    max_inflight: int = 0           # concurrency limit per caller (0 = none)


@dataclass(frozen=True)
class Config:
    depth: int = 3
    fanout: int = 1                 # sequential downstream calls per request at tiers < D
    lam: float = 120.0              # client arrival rate (req/s), Poisson
    horizon: float = 240.0
    out_start: float = 60.0
    out_len: float = 30.0
    severity: float = 0.5           # share of leaf workers that remain during the outage
    leaf_workers: int = 10
    leaf_svc: float = 0.05
    leaf_q: int = 50
    mid_workers: int = 64
    mid_svc: float = 0.002
    mid_q: int = 256
    tau_leaf: float = 0.25          # timeout for calls into the leaf
    tau_step: float = 0.25          # each layer up waits this much longer
    net: float = 0.001
    client: Policy = Policy()
    tier: Policy = Policy()
    drop_expired: bool = False      # servers skip queued work whose caller already timed out
    warm_throttle: bool = True
    record_latency: bool = False
    seed: int = 1

    def timeout_into(self, i):
        """Timeout used by callers of tier i (1..depth)."""
        return self.tau_leaf + self.tau_step * (self.depth - i)


# ----------------------------------------------------------------------------- stats
class Bins:
    def __init__(self, n):
        self.n = n
        self.d = {}

    def add(self, key, t, v=1):
        arr = self.d.get(key)
        if arr is None:
            arr = self.d[key] = [0] * (self.n + 1)
        i = int(t)
        if 0 <= i <= self.n:
            arr[i] += v

    def get(self, key):
        return self.d.get(key, [0] * (self.n + 1))


class Attempt:
    __slots__ = ("cancelled", "resolved", "ctx", "caller", "sent")

    def __init__(self, ctx, caller, sent):
        self.cancelled = False
        self.resolved = False
        self.ctx = ctx
        self.caller = caller
        self.sent = sent


# ----------------------------------------------------------------------------- servers
class Tier:
    def __init__(self, sim, cfg, idx, workers, svc_mean, qcap, caller, bins, counters):
        self.sim, self.cfg, self.idx = sim, cfg, idx
        self.cap = workers
        self.svc_mean = svc_mean
        self.qcap = qcap
        self.caller = caller
        self.is_leaf = caller is None
        self.queue = deque()
        self.busy = 0
        self.bins = bins
        self.c = counters
        self.qarea = 0.0            # integral of queue length over time
        self.qlast = 0.0

    def _qtrack(self):
        t = self.sim.t
        self.qarea += len(self.queue) * (t - self.qlast)
        self.qlast = t

    def set_capacity(self, workers):
        self.cap = workers
        self.pull()

    def arrive(self, att):
        t = self.sim.t
        self.c[f"arr{self.idx}"] += 1
        if self.is_leaf:
            self.bins.add("leaf_arrivals", t)
        if self.busy < self.cap and not self.queue:
            self.start(att)
        elif len(self.queue) < self.qcap:
            self._qtrack()
            self.queue.append(att)
        else:
            self.c[f"rej{self.idx}"] += 1
            if self.is_leaf:
                self.bins.add("leaf_rejects", t)
            self.respond(att, False)

    def start(self, att):
        self.busy += 1
        self.c[f"start{self.idx}"] += 1
        self.sim.at(self.sim.t + self.sim.rng.expovariate(1.0 / self.svc_mean), self.finish_local, att, 0)

    def finish_local(self, att, done_calls):
        """Local step finished (done_calls == 0) or a downstream call returned ok."""
        if self.is_leaf:
            self.c["leaf_work"] += 1
            self.bins.add("leaf_work", self.sim.t)
            if att.cancelled:
                self.c["leaf_wasted"] += 1
                self.bins.add("leaf_wasted", self.sim.t)
            self.complete(att, True)
            return
        self.caller.call(self.after_call, (att, done_calls))

    def after_call(self, arg, ok):
        att, done_calls = arg
        done_calls += 1
        if ok and done_calls < self.cfg.fanout:
            self.finish_local(att, done_calls)
        else:
            self.complete(att, ok)

    def complete(self, att, ok):
        self.c[f"done{self.idx}"] += 1
        self.respond(att, ok)
        self.busy -= 1
        self.pull()

    def pull(self):
        while self.busy < self.cap and self.queue:
            self._qtrack()
            a = self.queue.popleft()
            if self.cfg.drop_expired and a.cancelled:
                self.c[f"drop{self.idx}"] += 1
                continue
            self.start(a)

    def respond(self, att, ok):
        self.sim.at(self.sim.t + self.cfg.net, att.caller.on_resp, att, ok)


# ----------------------------------------------------------------------------- callers
class Caller:
    def __init__(self, sim, cfg, target, timeout, policy, bins, counters, layer, warm):
        self.sim, self.cfg, self.target = sim, cfg, target
        self.timeout = timeout
        self.p = policy
        self.bins = bins
        self.c = counters
        self.layer = layer          # 0 = client, j = caller inside tier j
        self.tokens = policy.max_tokens
        self.br_hist = deque(maxlen=policy.br_window)
        self.br_open_until = -1.0
        self.inflight = 0
        if policy.throttle:
            w = policy.thr_window
            self.thr_req = [warm] * w
            self.thr_acc = [warm] * w
            self.req_sum = warm * w
            self.acc_sum = warm * w
            self.thr_sec = 0

    def _thr_roll(self):
        s = int(self.sim.t)
        w = self.p.thr_window
        while self.thr_sec < s:
            self.thr_sec += 1
            i = self.thr_sec % w
            self.req_sum -= self.thr_req[i]
            self.acc_sum -= self.thr_acc[i]
            self.thr_req[i] = 0
            self.thr_acc[i] = 0

    def call(self, cb, arg):
        ctx = [0, cb, arg, self.sim.t]
        self.c[f"calls{self.layer}"] += 1
        self.attempt(ctx)

    def attempt(self, ctx):
        p, t = self.p, self.sim.t
        if p.breaker and t < self.br_open_until:
            self.c[f"breaker_reject{self.layer}"] += 1
            self.finish(ctx, False)
            return
        if p.max_inflight and self.inflight >= p.max_inflight:
            self.c[f"conc_reject{self.layer}"] += 1
            self.finish(ctx, False)
            return
        if p.throttle:
            self._thr_roll()
            i = self.thr_sec % p.thr_window
            self.thr_req[i] += 1
            self.req_sum += 1
            pr = max(0.0, (self.req_sum - p.k * self.acc_sum) / (self.req_sum + 1))
            if self.sim.rng.random() < pr:
                self.c[f"throttle_reject{self.layer}"] += 1
                self.finish(ctx, False)
                return
        ctx[0] += 1
        self.inflight += 1
        self.c[f"sent{self.layer}"] += 1
        att = Attempt(ctx, self, t)
        self.sim.at(t + self.cfg.net, self.target.arrive, att)
        self.sim.at(t + self.timeout, self.on_timeout, att)

    def on_resp(self, att, ok):
        if att.resolved:
            return
        att.resolved = True
        self.inflight -= 1
        self.c[f"{'ok' if ok else 'fail'}{self.layer}"] += 1
        self.outcome(att.ctx, ok)

    def on_timeout(self, att):
        if att.resolved:
            return
        att.cancelled = True
        att.resolved = True
        self.inflight -= 1
        self.c[f"timeout{self.layer}"] += 1
        self.outcome(att.ctx, False)

    def outcome(self, ctx, ok):
        p = self.p
        if p.budget:
            self.tokens = min(p.max_tokens, self.tokens + p.token_ratio) if ok else max(0.0, self.tokens - 1.0)
        if p.breaker:
            self.br_hist.append(ok)
            if len(self.br_hist) == p.br_window and self.br_hist.count(False) >= p.br_threshold * p.br_window:
                self.br_open_until = self.sim.t + p.br_open
                self.br_hist.clear()
        if p.throttle and ok:
            self._thr_roll()
            self.thr_acc[self.thr_sec % p.thr_window] += 1
            self.acc_sum += 1
        if ok:
            self.finish(ctx, True)
        else:
            self.after_failure(ctx)

    def backoff_delay(self, k):
        p = self.p
        d = min(p.cap, p.base * (2 ** (k - 1)))      # k = attempts made so far (>= 1)
        b = p.backoff
        if b == "none":
            return 0.0
        if b == "exp":
            return d
        if b == "exp_half":                           # deterministic, same mean as full jitter
            return d / 2
        if b == "jitter":                             # full jitter U(0, d): mean d/2
            return self.sim.rng.uniform(0, d)
        if b == "jitter_2x":                          # full jitter U(0, 2d): mean d, same as exp
            return self.sim.rng.uniform(0, 2 * d)
        raise ValueError(b)

    def after_failure(self, ctx):
        p = self.p
        k = ctx[0]
        if k >= p.max_attempts:
            self.finish(ctx, False)
            return
        if p.budget and self.tokens <= p.max_tokens / 2:
            self.c[f"budget_block{self.layer}"] += 1
            self.finish(ctx, False)
            return
        self.c[f"retries{self.layer}"] += 1
        self.sim.at(self.sim.t + self.backoff_delay(k), self.attempt, ctx)

    def finish(self, ctx, ok):
        ctx[1](ctx[2], ok)


# ----------------------------------------------------------------------------- run
POLICIES = {
    "No retries": dict(client=Policy(), tier=Policy()),
    "Naive": dict(client=Policy(4, "none"), tier=Policy(4, "none")),
    "Exp. backoff": dict(client=Policy(4, "exp"), tier=Policy(4, "exp")),
    "Exp. backoff, half delay": dict(client=Policy(4, "exp_half"), tier=Policy(4, "exp_half")),
    "Full jitter": dict(client=Policy(4, "jitter"), tier=Policy(4, "jitter")),
    "Full jitter, 2x range": dict(client=Policy(4, "jitter_2x"), tier=Policy(4, "jitter_2x")),
    "Client-only retries": dict(client=Policy(4, "jitter"), tier=Policy()),
    "Retry budget": dict(client=Policy(4, "jitter", budget=True), tier=Policy(4, "jitter", budget=True)),
    "Circuit breaker": dict(client=Policy(4, "jitter", breaker=True), tier=Policy(4, "jitter", breaker=True)),
    "Adaptive throttling": dict(client=Policy(4, "jitter", throttle=True), tier=Policy(4, "jitter", throttle=True)),
    "Drop expired only": dict(client=Policy(4, "jitter"), tier=Policy(4, "jitter"), drop_expired=True),
    "Budget + drop expired": dict(client=Policy(4, "jitter", budget=True), tier=Policy(4, "jitter", budget=True),
                                  drop_expired=True),
    "No retries + drop expired": dict(client=Policy(), tier=Policy(), drop_expired=True),
    "Concurrency limit": dict(client=Policy(4, "jitter", max_inflight=64), tier=Policy(4, "jitter", max_inflight=64)),
}


def make_cfg(policy=None, **kw):
    if policy is not None:
        kw = {**POLICIES[policy], **kw}
    return Config(**kw)


def build(cfg):
    sim = Sim(cfg.seed)
    bins = Bins(int(cfg.horizon))
    from collections import Counter
    counters = Counter()
    warm = int(cfg.lam * cfg.fanout ** 0) if cfg.warm_throttle else 0
    D = cfg.depth
    leaf = Tier(sim, cfg, D, cfg.leaf_workers, cfg.leaf_svc, cfg.leaf_q, None, bins, counters)
    tiers = {D: leaf}
    below = leaf
    for i in range(D - 1, 0, -1):
        c = Caller(sim, cfg, below, cfg.timeout_into(i + 1), cfg.tier, bins, counters, i, warm)
        below = Tier(sim, cfg, i, cfg.mid_workers, cfg.mid_svc, cfg.mid_q, c, bins, counters)
        tiers[i] = below
    client = Caller(sim, cfg, below, cfg.timeout_into(1), cfg.client, bins, counters, 0, warm)
    return sim, bins, counters, leaf, tiers, client


def run(cfg, keep_series=False):
    sim, bins, counters, leaf, tiers, client = build(cfg)
    lat = [] if cfg.record_latency else None

    def done(t0, ok):
        bins.add("client_ok" if ok else "client_fail", sim.t)
        counters["client_ok" if ok else "client_fail"] += 1
        if ok and lat is not None:
            lat.append(sim.t - t0)

    def arrival():
        bins.add("offered", sim.t)
        counters["offered"] += 1
        client.call(done, sim.t)
        nt = sim.t + sim.rng.expovariate(cfg.lam)
        if nt < cfg.horizon:
            sim.at(nt, arrival)

    def sample():
        bins.add("leaf_q", sim.t, len(leaf.queue))
        bins.add("leaf_busy", sim.t, leaf.busy)
        if sim.t + 0.1 < cfg.horizon:
            sim.at(sim.t + 0.1, sample)

    sim.at(sim.rng.expovariate(cfg.lam), arrival)
    sim.at(0.05, sample)
    if cfg.out_len > 0 and cfg.severity < 1.0:
        reduced = max(1, round(cfg.leaf_workers * cfg.severity))
        sim.at(cfg.out_start, leaf.set_capacity, reduced)
        sim.at(cfg.out_start + cfg.out_len, leaf.set_capacity, cfg.leaf_workers)
    drain = 30.0
    sim.run(cfg.horizon + drain)
    out = summarize(cfg, bins)
    out["counters"] = dict(counters)
    out["events"] = sim.events
    out["pending_events"] = len(sim.q)
    out["leaf_in_system_end"] = len(leaf.queue) + leaf.busy
    if lat is not None:
        out["latencies"] = lat
    if keep_series:
        n = int(cfg.horizon)
        out["series"] = {k: bins.get(k)[:n] for k in ("offered", "client_ok", "leaf_arrivals", "leaf_work",
                                                        "leaf_wasted", "leaf_q", "leaf_busy")}
    return out


def summarize(cfg, bins, win=10, thresh=0.95):
    n = int(cfg.horizon)
    ok, off = bins.get("client_ok"), bins.get("offered")
    arr, work, wasted = bins.get("leaf_arrivals"), bins.get("leaf_work"), bins.get("leaf_wasted")
    a, e = int(cfg.out_start), int(cfg.out_start + cfg.out_len)
    rec = None
    for s in range(e, n - win + 1):
        o = sum(off[s:s + win])
        if o and sum(ok[s:s + win]) >= thresh * o:
            rec = s - e
            break
    tail = slice(n - 30, n)
    return {
        "baseline_success": sum(ok[10:a]) / max(1, sum(off[10:a])),
        "lost_frac": max(0, sum(off[a:n]) - sum(ok[a:n])) / max(1, sum(off[a:n])),
        "outage_leaf_amp": sum(arr[a:e]) / max(1, sum(off[a:e])),
        "tail_leaf_amp": sum(arr[tail]) / max(1, sum(off[tail])),
        "tail_success": sum(ok[tail]) / max(1, sum(off[tail])),
        "wasted_frac": sum(wasted[a:n]) / max(1, sum(work[a:n])),
        "recovery_s": rec,
        "recovered": rec is not None,
    }
