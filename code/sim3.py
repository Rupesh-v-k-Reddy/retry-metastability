"""Retry-storm simulator, version 3.

Extends sim2 (identical behaviour when every new option is off; see test_sim3.py) with:
  * end-to-end deadline propagation  (Config.deadline_prop)
  * cancellation of abandoned work   (Config.cancel, Config.leaf_abort)
  * queue disciplines at mid tiers / leaf: fifo | lifo (adaptive LIFO) | codel | codel_lifo
  * independent per-attempt failures at the leaf (Config.fail_prob)
  * an AIMD adaptive concurrency limiter per caller (Policy.aimd)
"""
import heapq
import math
import random
from collections import Counter, deque
from dataclasses import dataclass, replace

INF = float("inf")


class Sim:
    __slots__ = ("t", "q", "seq", "rng", "events")

    def __init__(self, seed):
        self.t = 0.0
        self.q = []
        self.seq = 0
        self.rng = random.Random(seed)
        self.events = 0

    def at(self, t, fn, *args):
        self.seq += 1
        heapq.heappush(self.q, (t, self.seq, fn, args))

    def run(self, until):
        q = self.q
        while q and q[0][0] <= until:
            t, _, fn, args = heapq.heappop(q)
            self.t = t
            self.events += 1
            fn(*args)


@dataclass(frozen=True)
class Policy:
    max_attempts: int = 1
    backoff: str = "none"           # none | exp | exp_half | jitter | jitter_2x
    base: float = 0.025
    cap: float = 1.0
    budget: bool = False
    max_tokens: float = 10.0
    token_ratio: float = 0.1
    breaker: bool = False
    br_window: int = 20
    br_threshold: float = 0.5
    br_open: float = 5.0
    throttle: bool = False
    k: float = 2.0
    thr_window: int = 120
    max_inflight: int = 0           # fixed concurrency limit (0 = none)
    aimd: bool = False              # adaptive concurrency limit (AIMD, Netflix concurrency-limits style)
    aimd_init: float = 20.0
    aimd_min: float = 1.0
    aimd_max: float = 1000.0
    aimd_backoff: float = 0.9


@dataclass(frozen=True)
class Config:
    depth: int = 3
    fanout: int = 1
    lam: float = 120.0
    horizon: float = 240.0
    out_start: float = 60.0
    out_len: float = 30.0
    severity: float = 0.5
    leaf_workers: int = 10
    leaf_svc: float = 0.05
    leaf_q: int = 50
    mid_workers: int = 64
    mid_svc: float = 0.002
    mid_q: int = 256
    tau_leaf: float = 0.25
    tau_step: float = 0.25
    net: float = 0.001
    client: Policy = Policy()
    tier: Policy = Policy()
    drop_expired: bool = False      # v2 semantics: skip queued work whose immediate caller timed out
    deadline_prop: bool = False     # carry the caller's deadline; shrink timeouts; stop retries past it
    cancel: bool = False            # caller timeouts/cancellations propagate downstream and free workers
    leaf_abort: bool = True         # with cancel: the leaf can abort work in service
    cancel_ignore_tiers: tuple = () # tier indices (1..D) that ignore incoming cancellation signals
    deadline_drop_tiers: tuple = () # tier indices (1..D) that drop incoming propagated deadlines
    leaf_dist: str = "exp"          # exp | det | lognormal_cv2 | lognormal_cv3 | bimodal
    correlated_svc: bool = False    # if True, sample leaf service time once per client request (fixed across retries)
    qdisc_mid: str = "fifo"         # fifo | lifo | codel | codel_lifo
    qdisc_leaf: str = "fifo"
    codel_target: float = 0.005     # Facebook-style CoDel: max queue wait when the queue has not drained
    codel_interval: float = 0.1     #   ... within this interval; otherwise allow `interval` of wait
    lifo_after: float = 0.05        # adaptive LIFO: serve newest when the oldest has waited this long
    fail_prob: float = 0.0          # independent per-attempt failure probability at the leaf
    warm_throttle: bool = True
    record_latency: bool = False
    seed: int = 1

    # Opt-in controls. Defaults preserve the original random stream and attempt semantics.
    client_deadline: float = INF   # total from arrival, independent of downstream propagation
    split_streams: bool = False    # isolate arrivals, service by tier, and backoff by caller
    min_leaf_service: float = 0.0  # exploratory minimum slack before starting leaf service
    cohort_slo: float = 0.0        # optional per-request timeliness measure from trigger start

    def timeout_into(self, i):
        return self.tau_leaf + self.tau_step * (self.depth - i)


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


class Call:
    """One logical call made by a caller (with its retries)."""
    __slots__ = ("k", "cb", "arg", "t0", "deadline", "cancelled", "cur", "svc")

    def __init__(self, cb, arg, t0, deadline, svc=None):
        self.k = 0
        self.cb, self.arg, self.t0, self.deadline = cb, arg, t0, deadline
        self.cancelled = False
        self.cur = None
        self.svc = svc


class Attempt:
    __slots__ = ("cancelled", "resolved", "ctx", "caller", "sent", "deadline", "state", "down", "enq", "infl", "svc")

    def __init__(self, ctx, caller, sent, deadline, svc=None):
        self.cancelled = False
        self.resolved = False
        self.ctx = ctx
        self.caller = caller
        self.sent = sent
        self.deadline = deadline
        self.state = "new"          # new | q | svc | down | done | aborted | dropped
        self.down = None
        self.enq = 0.0
        self.infl = 0
        self.svc = svc


class Tier:
    def __init__(self, sim, cfg, idx, workers, svc_mean, qcap, caller, bins, counters, qdisc):
        self.sim, self.cfg, self.idx = sim, cfg, idx
        self.cap = workers
        self.svc_mean = svc_mean
        self.service_rng = random.Random(20000 + 1000 * idx + cfg.seed) if cfg.split_streams else sim.rng
        self.qcap = qcap
        self.caller = caller
        self.is_leaf = caller is None
        self.start_trace = None    # optional observer, only installed at the leaf
        self.queue = deque()
        self.busy = 0
        self.bins = bins
        self.c = counters
        self.qdisc = qdisc
        self.last_empty = 0.0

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
            att.state = "q"
            att.enq = t
            self.queue.append(att)
        else:
            self.c[f"rej{self.idx}"] += 1
            if self.is_leaf:
                self.bins.add("leaf_rejects", t)
            att.state = "done"
            self.respond(att, False)

    def _sample_svc(self):
        m = self.svc_mean
        if not self.is_leaf or self.cfg.leaf_dist == "exp":
            return self.service_rng.expovariate(1.0 / m)
        dist = self.cfg.leaf_dist
        if dist == "det":
            return m
        if dist == "lognormal_cv2":
            # CV = 2 => sigma^2 = ln(1 + 4) = ln(5)
            s2 = math.log(5.0)
            return self.service_rng.lognormvariate(math.log(m) - 0.5 * s2, math.sqrt(s2))
        if dist == "lognormal_cv3":
            # CV = 3 => sigma^2 = ln(1 + 9) = ln(10)
            s2 = math.log(10.0)
            return self.service_rng.lognormvariate(math.log(m) - 0.5 * s2, math.sqrt(s2))
        if dist == "bimodal":
            # 95% fast (Exp mean 0.5*m), 5% slow tail (Exp mean 10.5*m) => exact mean m, CV ~= 3.24
            if self.service_rng.random() < 0.05:
                return self.service_rng.expovariate(1.0 / (10.5 * m))
            return self.service_rng.expovariate(1.0 / (0.5 * m))
        raise ValueError(dist)

    def start(self, att):
        if (self.is_leaf and self.cfg.min_leaf_service > 0 and
                att.deadline - self.sim.t - self.cfg.net <= self.cfg.min_leaf_service):
            # A retryable rejection before drawing service, including on dequeue.
            self.c["slack_reject"] += 1
            att.state = "done"
            self.respond(att, False)
            return
        self.busy += 1
        att.state = "svc"
        self.c[f"start{self.idx}"] += 1
        dur = att.svc if (self.is_leaf and att.svc is not None) else self._sample_svc()
        if self.start_trace is not None:
            self.start_trace.start(att, self.sim.t, dur)
        self.sim.at(self.sim.t + dur, self.finish_local, att, 0)

    def finish_local(self, att, done_calls):
        if att.state == "aborted":
            return
        if self.is_leaf:
            if self.start_trace is not None:
                self.start_trace.finish(att, self.sim.t, aborted=False)
            self.c["leaf_work"] += 1
            self.bins.add("leaf_work", self.sim.t)
            if att.cancelled:
                self.c["leaf_wasted"] += 1
                self.bins.add("leaf_wasted", self.sim.t)
            ok = True
            if self.cfg.fail_prob > 0 and self.sim.rng.random() < self.cfg.fail_prob:
                ok = False
                self.c["leaf_random_fail"] += 1
            self.complete(att, ok)
            return
        att.state = "down"
        if self.cfg.deadline_prop and self.idx not in self.cfg.deadline_drop_tiers:
            dl = att.deadline
        else:
            dl = INF
        att.down = self.caller.call(self.after_call, (att, done_calls), dl, att.svc)

    def after_call(self, arg, ok):
        att, done_calls = arg
        if att.state == "aborted":
            return
        done_calls += 1
        if ok and done_calls < self.cfg.fanout:
            att.state = "svc"
            self.finish_local(att, done_calls)
        else:
            self.complete(att, ok)

    def complete(self, att, ok):
        self.c[f"done{self.idx}"] += 1
        att.state = "done"
        self.respond(att, ok)
        self.busy -= 1
        self.pull()

    def cancel(self, att):
        """Cancellation message from the caller (cfg.cancel)."""
        if self.idx in self.cfg.cancel_ignore_tiers:
            self.c[f"cancel_ignored{self.idx}"] += 1
            return
        if att.state == "q":
            att.cancelled = True          # removed lazily at dequeue
        elif att.state == "svc" and (not self.is_leaf or self.cfg.leaf_abort):
            self._abort(att)
        elif att.state == "down":
            self.caller.cancel_call(att.down)
            self._abort(att)

    def _abort(self, att):
        if self.start_trace is not None:
            self.start_trace.finish(att, self.sim.t, aborted=True)
        att.state = "aborted"
        self.c[f"abort{self.idx}"] += 1
        self.busy -= 1
        self.pull()

    def _dead(self, a, t):
        cfg = self.cfg
        honors_cancel = cfg.cancel and (self.idx not in cfg.cancel_ignore_tiers)
        if (cfg.drop_expired or honors_cancel) and a.cancelled:
            return True
        if cfg.deadline_prop and (self.idx not in cfg.deadline_drop_tiers) and t >= a.deadline:
            return True
        return False

    def _next(self):
        """Pop the next request according to the queue discipline (None if a drop happened)."""
        q = self.queue
        t = self.sim.t
        disc = self.qdisc
        if disc == "fifo":
            return q.popleft()
        if disc in ("codel", "codel_lifo"):
            # Facebook-style CoDel: if the queue has not been empty within the last interval,
            # requests that waited longer than `target` are failed fast.
            limit = self.cfg.codel_target if t - self.last_empty > self.cfg.codel_interval else self.cfg.codel_interval
            while q and t - q[0].enq > limit:
                a = q.popleft()
                a.state = "done"
                self.c[f"codel_drop{self.idx}"] += 1
                if not self._dead(a, t):
                    self.respond(a, False)
            if not q:
                return None
        if disc in ("lifo", "codel_lifo") and t - q[0].enq > self.cfg.lifo_after:
            return q.pop()
        return q.popleft()

    def pull(self):
        t = self.sim.t
        while self.busy < self.cap and self.queue:
            a = self._next()
            if not self.queue:
                self.last_empty = t
            if a is None:
                continue
            if self._dead(a, t):
                a.state = "dropped"
                self.c[f"drop{self.idx}"] += 1
                continue
            self.start(a)
        if not self.queue:
            self.last_empty = t

    def respond(self, att, ok):
        self.sim.at(self.sim.t + self.cfg.net, att.caller.on_resp, att, ok)


class Caller:
    def __init__(self, sim, cfg, target, timeout, policy, bins, counters, layer, warm):
        self.sim, self.cfg, self.target = sim, cfg, target
        self.timeout = timeout
        self.p = policy
        self.bins = bins
        self.c = counters
        self.layer = layer
        # A total client timeout may be local to the application. Do not turn on
        # cancellation, queue expiry, or inherited deadlines in the other tiers.
        self.honor_deadline = cfg.deadline_prop or (layer == 0 and cfg.client_deadline != INF)
        self.backoff_rng = random.Random(30000 + 1000 * layer + cfg.seed) if cfg.split_streams else sim.rng
        self.tokens = policy.max_tokens
        self.br_hist = deque(maxlen=policy.br_window)
        self.br_open_until = -1.0
        self.inflight = 0
        self.limit = policy.aimd_init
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

    def call(self, cb, arg, deadline=INF, svc=None):
        call = Call(cb, arg, self.sim.t, deadline, svc)
        self.c[f"calls{self.layer}"] += 1
        self.attempt(call)
        return call

    def cancel_call(self, call):
        call.cancelled = True
        att = call.cur
        if att is not None and not att.resolved:
            att.resolved = True
            att.cancelled = True
            self.inflight -= 1
            self.c[f"cancel_sent{self.layer}"] += 1
            self.sim.at(self.sim.t + self.cfg.net, self.target.cancel, att)

    def attempt(self, call):
        if call.cancelled:
            return
        p, t = self.p, self.sim.t
        timeout = self.timeout
        if self.honor_deadline:
            rem = call.deadline - t
            if rem <= 2 * self.cfg.net:
                self.c[f"deadline_skip{self.layer}"] += 1
                self.finish(call, False)
                return
            timeout = min(timeout, rem)
        if p.breaker and t < self.br_open_until:
            self.c[f"breaker_reject{self.layer}"] += 1
            self.finish(call, False)
            return
        if p.max_inflight and self.inflight >= p.max_inflight:
            self.c[f"conc_reject{self.layer}"] += 1
            self.finish(call, False)
            return
        if p.aimd and self.inflight >= int(self.limit):
            self.c[f"conc_reject{self.layer}"] += 1
            self.finish(call, False)
            return
        if p.throttle:
            self._thr_roll()
            i = self.thr_sec % p.thr_window
            self.thr_req[i] += 1
            self.req_sum += 1
            pr = max(0.0, (self.req_sum - p.k * self.acc_sum) / (self.req_sum + 1))
            if self.sim.rng.random() < pr:
                self.c[f"throttle_reject{self.layer}"] += 1
                self.finish(call, False)
                return
        call.k += 1
        self.inflight += 1
        self.c[f"sent{self.layer}"] += 1
        att = Attempt(call, self, t, t + timeout, call.svc)
        att.infl = self.inflight          # in-flight count when this attempt started (AIMD sample)
        call.cur = att
        self.sim.at(t + self.cfg.net, self.target.arrive, att)
        self.sim.at(t + timeout, self.on_timeout, att)

    def on_resp(self, att, ok):
        if att.resolved:
            return
        att.resolved = True
        self.inflight -= 1
        self.c[f"{'ok' if ok else 'fail'}{self.layer}"] += 1
        self.outcome(att.ctx, ok, att.infl)

    def on_timeout(self, att):
        if att.resolved:
            return
        att.cancelled = True
        att.resolved = True
        self.inflight -= 1
        self.c[f"timeout{self.layer}"] += 1
        if self.cfg.cancel:
            self.sim.at(self.sim.t + self.cfg.net, self.target.cancel, att)
        self.outcome(att.ctx, False, att.infl)

    def outcome(self, call, ok, infl=0):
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
        if p.aimd:
            if ok:
                # Netflix AIMDLimit: grow when the request's in-flight count at start was >= limit / 2
                if infl * 2 >= self.limit:
                    self.limit = min(p.aimd_max, self.limit + 1.0)
            else:
                self.limit = max(p.aimd_min, self.limit * p.aimd_backoff)
        if ok:
            self.finish(call, True)
        else:
            self.after_failure(call)

    def backoff_delay(self, k):
        p = self.p
        d = min(p.cap, p.base * (2 ** (k - 1)))
        b = p.backoff
        if b == "none":
            return 0.0
        if b == "exp":
            return d
        if b == "exp_half":
            return d / 2
        if b == "jitter":
            return self.backoff_rng.uniform(0, d)
        if b == "jitter_2x":
            return self.backoff_rng.uniform(0, 2 * d)
        raise ValueError(b)

    def after_failure(self, call):
        p = self.p
        k = call.k
        if call.cancelled:
            return
        if k >= p.max_attempts:
            self.finish(call, False)
            return
        if p.budget and self.tokens <= p.max_tokens / 2:
            self.c[f"budget_block{self.layer}"] += 1
            self.finish(call, False)
            return
        delay = self.backoff_delay(k)
        if self.honor_deadline and call.deadline - (self.sim.t + delay) <= 2 * self.cfg.net:
            self.c[f"deadline_stop{self.layer}"] += 1
            self.finish(call, False)
            return
        self.c[f"retries{self.layer}"] += 1
        self.sim.at(self.sim.t + delay, self.attempt, call)

    def finish(self, call, ok):
        if call.cancelled:
            return
        if self.layer == 0 and self.cfg.cohort_slo:
            # Observational only: which client requests started a second attempt, by arrival period.
            end = self.cfg.out_start + self.cfg.out_len
            period = ("trigger" if self.cfg.out_start <= call.t0 < end
                      else "restored" if end <= call.t0 < self.cfg.horizon else None)
            if period:
                self.c[f"{period}_calls"] += 1
                self.c[f"{period}_retried"] += call.k > 1
        call.cb(call.arg, ok)


J = dict(max_attempts=4, backoff="jitter")
POLICIES = {
    "No retries": dict(client=Policy(), tier=Policy()),
    "Naive": dict(client=Policy(4, "none"), tier=Policy(4, "none")),
    "Exp. backoff": dict(client=Policy(4, "exp"), tier=Policy(4, "exp")),
    "Full jitter": dict(client=Policy(**J), tier=Policy(**J)),
    "Client-only retries": dict(client=Policy(**J), tier=Policy()),
    "Retry budget": dict(client=Policy(**J, budget=True), tier=Policy(**J, budget=True)),
    "Circuit breaker": dict(client=Policy(**J, breaker=True), tier=Policy(**J, breaker=True)),
    "Adaptive throttling": dict(client=Policy(**J, throttle=True), tier=Policy(**J, throttle=True)),
    "Concurrency limit": dict(client=Policy(**J, max_inflight=64), tier=Policy(**J, max_inflight=64)),
    "AIMD limit": dict(client=Policy(**J, aimd=True), tier=Policy(**J, aimd=True)),
    "Drop expired only": dict(client=Policy(**J), tier=Policy(**J), drop_expired=True),
    "Budget + drop expired": dict(client=Policy(**J, budget=True), tier=Policy(**J, budget=True), drop_expired=True),
    "No retries + drop expired": dict(client=Policy(), tier=Policy(), drop_expired=True),
    # experiment 1
    "Deadline propagation": dict(client=Policy(**J), tier=Policy(**J), deadline_prop=True),
    "Cancellation": dict(client=Policy(**J), tier=Policy(**J), cancel=True),
    "Deadlines + cancellation": dict(client=Policy(**J), tier=Policy(**J), deadline_prop=True, cancel=True),
    "Deadlines + cancellation, leaf cannot abort": dict(client=Policy(**J), tier=Policy(**J), deadline_prop=True,
                                                        cancel=True, leaf_abort=False),
    "Cancellation, leaf cannot abort": dict(client=Policy(**J), tier=Policy(**J), cancel=True, leaf_abort=False),
    "Deadlines + cancellation + budget": dict(client=Policy(**J, budget=True), tier=Policy(**J, budget=True),
                                              deadline_prop=True, cancel=True),
    "No retries + deadlines + cancellation": dict(client=Policy(), tier=Policy(), deadline_prop=True, cancel=True),
}


def make_cfg(policy=None, **kw):
    if policy is not None:
        kw = {**POLICIES[policy], **kw}
    return Config(**kw)


def build(cfg):
    if cfg.min_leaf_service > 0 and not cfg.deadline_prop:
        raise ValueError("The service-start check requires deadline propagation")
    if not cfg.client_deadline > 0:
        raise ValueError("The total client deadline must be positive")
    sim = Sim(cfg.seed)
    bins = Bins(int(cfg.horizon))
    counters = Counter()
    warm = int(cfg.lam) if cfg.warm_throttle else 0
    D = cfg.depth
    leaf = Tier(sim, cfg, D, cfg.leaf_workers, cfg.leaf_svc, cfg.leaf_q, None, bins, counters, cfg.qdisc_leaf)
    tiers = {D: leaf}
    below = leaf
    for i in range(D - 1, 0, -1):
        c = Caller(sim, cfg, below, cfg.timeout_into(i + 1), cfg.tier, bins, counters, i, warm)
        below = Tier(sim, cfg, i, cfg.mid_workers, cfg.mid_svc, cfg.mid_q, c, bins, counters, cfg.qdisc_mid)
        tiers[i] = below
    client = Caller(sim, cfg, below, cfg.timeout_into(1), cfg.client, bins, counters, 0, warm)
    return sim, bins, counters, leaf, tiers, client


def run(cfg, keep_series=False, start_trace=None):
    sim, bins, counters, leaf, tiers, client = build(cfg)
    leaf.start_trace = start_trace
    lat = [] if cfg.record_latency else None
    arrival_rng = random.Random(10000 + cfg.seed) if cfg.split_streams else sim.rng

    def done(t0, ok):
        bins.add("client_ok" if ok else "client_fail", sim.t)
        counters["client_ok" if ok else "client_fail"] += 1
        if cfg.cohort_slo and cfg.out_start <= t0 < cfg.horizon:
            counters["cohort"] += 1
            if ok:
                counters["cohort_success"] += 1
            if ok and sim.t - t0 <= cfg.cohort_slo + 1e-9:
                counters["on_time"] += 1
                bins.add("arr_on_time", t0)  # indexed by arrival second, not completion
            if ok:
                bins.add("arr_ok", t0)
        if ok and lat is not None:
            lat.append(sim.t - t0)

    def arrival():
        bins.add("offered", sim.t)
        counters["offered"] += 1
        req_svc = leaf._sample_svc() if cfg.correlated_svc else None
        client.call(done, sim.t, sim.t + cfg.client_deadline, req_svc)
        nt = sim.t + arrival_rng.expovariate(cfg.lam)
        if nt < cfg.horizon:
            sim.at(nt, arrival)

    def sample():
        bins.add("leaf_q", sim.t, len(leaf.queue))
        bins.add("leaf_busy", sim.t, leaf.busy)
        if sim.t + 0.1 < cfg.horizon:
            sim.at(sim.t + 0.1, sample)

    sim.at(arrival_rng.expovariate(cfg.lam), arrival)
    sim.at(0.05, sample)
    if cfg.out_len > 0 and cfg.severity < 1.0:
        reduced = max(1, round(cfg.leaf_workers * cfg.severity))
        sim.at(cfg.out_start, leaf.set_capacity, reduced)
        sim.at(cfg.out_start + cfg.out_len, leaf.set_capacity, cfg.leaf_workers)
    sim.run(cfg.horizon + 30.0)
    out = summarize(cfg, bins)
    out["counters"] = dict(counters)
    out["events"] = sim.events
    out["pending_events"] = len(sim.q)
    out["leaf_in_system_end"] = len(leaf.queue) + leaf.busy
    out["busy_end"] = {i: t.busy for i, t in tiers.items()}
    if lat is not None:
        out["latencies"] = lat
    if keep_series:
        n = int(cfg.horizon)
        out["series"] = {k: bins.get(k)[:n] for k in ("offered", "client_ok", "leaf_arrivals", "leaf_work",
                                                        "leaf_wasted", "leaf_q", "leaf_busy",
                                                        "arr_ok", "arr_on_time")}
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
