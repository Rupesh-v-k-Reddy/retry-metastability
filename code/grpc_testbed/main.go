// Real multi-process Go gRPC testbed for retry-induced metastability.
//
// Chain: open-loop loadgen -> tier 1 -> tier 2 -> leaf (4 separate OS processes over HTTP/2 gRPC).
// Supports:
//   - real HTTP/2 context deadline & cancellation propagation (RST_STREAM)
//   - leaf abort vs non-abort on ctx.Done()
//   - broken mid-tier context propagation (context.Background() at any tier)
//   - gRPC-style token-bucket retry budget
//   - Netflix AIMD adaptive concurrency limiter
//   - explicit bounded server queues with FIFO, Adaptive LIFO, and CoDel disciplines
//   - exponential and deterministic leaf service-time distributions
//   - isolated control plane on port+7 for capacity changes and server-side counter collection
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
)

// --- Raw byte codec (no protobuf codegen needed) ---

type rawBytes struct{ data []byte }

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) {
	if b, ok := v.(*rawBytes); ok {
		return b.data, nil
	}
	return nil, fmt.Errorf("unexpected type %T", v)
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	if b, ok := v.(*rawBytes); ok {
		b.data = append(b.data[:0], data...)
		return nil
	}
	return fmt.Errorf("unexpected type %T", v)
}

func (rawCodec) Name() string { return "raw" }

func init() {
	encoding.RegisterCodec(rawCodec{})
}

// --- Service registration ---

type chainServer interface {
	Call(context.Context, *rawBytes) (*rawBytes, error)
}

func callHandler(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	in := new(rawBytes)
	if err := dec(in); err != nil {
		return nil, err
	}
	return srv.(chainServer).Call(ctx, in)
}

var chainServiceDesc = grpc.ServiceDesc{
	ServiceName: "svc.Chain",
	HandlerType: (*chainServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Call", Handler: callHandler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "chain.proto",
}

type controlServer interface {
	SetCap(context.Context, *rawBytes) (*rawBytes, error)
	Stats(context.Context, *rawBytes) (*rawBytes, error)
}

func setCapHandler(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	in := new(rawBytes)
	if err := dec(in); err != nil {
		return nil, err
	}
	return srv.(controlServer).SetCap(ctx, in)
}

func statsHandler(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	in := new(rawBytes)
	if err := dec(in); err != nil {
		return nil, err
	}
	return srv.(controlServer).Stats(ctx, in)
}

var controlServiceDesc = grpc.ServiceDesc{
	ServiceName: "svc.Control",
	HandlerType: (*controlServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "SetCap", Handler: setCapHandler},
		{MethodName: "Stats", Handler: statsHandler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "control.proto",
}

// --- Bounded admission queue with FIFO / Adaptive LIFO / CoDel + dynamic worker cap ---

type queueItem struct {
	ctx   context.Context
	enq   time.Time
	grant chan bool // true = worker slot acquired, false = dropped (CoDel or cancelled)
	dead  bool
}

type workerPool struct {
	mu           sync.Mutex
	cap          int
	busy         int
	qcap         int
	q            []*queueItem
	qdisc        string // fifo | lifo | codel
	honorsCancel bool
	deadlineProp bool
	dropExpired  bool
	lazyCancel   bool // cancelled waiters stay queued until dequeued (sim3 semantics) instead of leaving at once
	codelTarget  time.Duration
	codelInt     time.Duration
	lifoAfter    time.Duration
	lastEmpty    time.Time

	arrivals  atomic.Int64
	rejects   atomic.Int64
	drops     atomic.Int64
	codelDrop atomic.Int64
	started   atomic.Int64
	completed atomic.Int64
	aborted   atomic.Int64
	wasted    atomic.Int64
	// slots granted to a waiter whose ctx expired before it saw the grant; handed back unused
	grantCancelled atomic.Int64
}

// snapshot returns the pool counters plus busy workers and queue length at this instant.
func (p *workerPool) snapshot() map[string]int64 {
	p.mu.Lock()
	busy, qlen := int64(p.busy), int64(len(p.q))
	p.mu.Unlock()
	return map[string]int64{
		"arrivals":        p.arrivals.Load(),
		"rejects":         p.rejects.Load(),
		"drops":           p.drops.Load(),
		"codel_drop":      p.codelDrop.Load(),
		"started":         p.started.Load(),
		"completed":       p.completed.Load(),
		"aborted":         p.aborted.Load(),
		"wasted":          p.wasted.Load(),
		"grant_cancelled": p.grantCancelled.Load(),
		"busy":            busy,
		"qlen":            qlen,
	}
}

func newWorkerPool(workers, qcap int, qdisc string, honorsCancel, deadlineProp, dropExpired bool) *workerPool {
	return &workerPool{
		cap:          workers,
		qcap:         qcap,
		qdisc:        qdisc,
		honorsCancel: honorsCancel,
		deadlineProp: deadlineProp,
		dropExpired:  dropExpired,
		codelTarget:  5 * time.Millisecond,
		codelInt:     100 * time.Millisecond,
		lifoAfter:    50 * time.Millisecond,
		lastEmpty:    time.Now(),
	}
}

func (p *workerPool) SetCap(c int) {
	p.mu.Lock()
	p.cap = c
	p.dispatchLocked(time.Now())
	p.mu.Unlock()
}

func (p *workerPool) isDeadItem(it *queueItem) bool {
	if it.dead {
		return true
	}
	if p.honorsCancel || p.deadlineProp || p.dropExpired {
		if it.ctx.Err() != nil {
			return true
		}
	}
	return false
}

func (p *workerPool) acquire(ctx context.Context) (bool, codes.Code) {
	p.arrivals.Add(1)
	now := time.Now()
	p.mu.Lock()
	if p.busy < p.cap && len(p.q) == 0 {
		p.busy++
		p.started.Add(1)
		p.lastEmpty = now
		p.mu.Unlock()
		return true, codes.OK
	}
	if len(p.q) >= p.qcap {
		p.rejects.Add(1)
		p.mu.Unlock()
		return false, codes.ResourceExhausted
	}
	it := &queueItem{ctx: ctx, enq: now, grant: make(chan bool, 1)}
	p.q = append(p.q, it)
	p.mu.Unlock()

	if p.honorsCancel || p.deadlineProp {
		select {
		case ok := <-it.grant:
			if !ok {
				return false, codes.ResourceExhausted
			}
			return true, codes.OK
		case <-ctx.Done():
			p.mu.Lock()
			if !it.dead && !p.lazyCancel {
				it.dead = true
				p.drops.Add(1)
				// Eager: remove from p.q so cancelled items do not consume queue capacity.
				for i, qit := range p.q {
					if qit == it {
						p.q = append(p.q[:i], p.q[i+1:]...)
						if len(p.q) == 0 {
							p.lastEmpty = time.Now()
						}
						break
					}
				}
			}
			// Lazy: the item stays queued; dispatchLocked drops it at dequeue (ctx.Err() != nil).
			// dispatchLocked may have granted a slot (marking it dead) after ctx expired but before
			// this select ran; that slot must be handed back or it leaks for the rest of the run.
			select {
			case ok := <-it.grant:
				if ok {
					p.busy--
					p.started.Add(-1)
					p.grantCancelled.Add(1)
					p.dispatchLocked(time.Now())
				}
			default:
			}
			p.mu.Unlock()
			return false, codes.DeadlineExceeded
		}
	}

	ok := <-it.grant
	if !ok {
		return false, codes.ResourceExhausted
	}
	return true, codes.OK
}

func (p *workerPool) release() {
	p.mu.Lock()
	p.busy--
	p.dispatchLocked(time.Now())
	p.mu.Unlock()
}

func (p *workerPool) popNextLocked(now time.Time) *queueItem {
	if len(p.q) == 0 {
		return nil
	}
	if p.qdisc == "codel" {
		limit := p.codelInt
		if now.Sub(p.lastEmpty) > p.codelInt {
			limit = p.codelTarget
		}
		for len(p.q) > 0 && now.Sub(p.q[0].enq) > limit {
			it := p.q[0]
			p.q = p.q[1:]
			if !it.dead {
				it.dead = true
				p.codelDrop.Add(1)
				it.grant <- false
			}
		}
		if len(p.q) == 0 {
			return nil
		}
	}
	if p.qdisc == "lifo" && now.Sub(p.q[0].enq) > p.lifoAfter {
		idx := len(p.q) - 1
		it := p.q[idx]
		p.q = p.q[:idx]
		return it
	}
	it := p.q[0]
	p.q = p.q[1:]
	return it
}

func (p *workerPool) dispatchLocked(now time.Time) {
	for p.busy < p.cap && len(p.q) > 0 {
		it := p.popNextLocked(now)
		if len(p.q) == 0 {
			p.lastEmpty = now
		}
		if it == nil {
			continue
		}
		if p.isDeadItem(it) {
			it.dead = true
			p.drops.Add(1)
			select {
			case it.grant <- false:
			default:
			}
			continue
		}
		it.dead = true
		p.busy++
		p.started.Add(1)
		it.grant <- true
	}
	if len(p.q) == 0 {
		p.lastEmpty = now
	}
}

// --- Caller with retries, token-bucket budget, and Netflix AIMD limiter ---

type retryConfig struct {
	attempts     int
	base         time.Duration
	budget       bool
	tokenRatio   float64
	aimd         bool
	aimdInit     float64
	aimdMin      float64
	aimdMax      float64
	aimdBackoff  float64
	cancelProp   bool
	deadlineProp bool
}

type caller struct {
	cc       *grpc.ClientConn
	timeout  time.Duration
	cfg      retryConfig
	mu       sync.Mutex
	tokens   float64
	inflight int
	limit    float64
	rng      *rand.Rand
}

func newCaller(cc *grpc.ClientConn, timeout time.Duration, cfg retryConfig, seed int64) *caller {
	return &caller{
		cc:      cc,
		timeout: timeout,
		cfg:     cfg,
		tokens:  10.0,
		limit:   cfg.aimdInit,
		rng:     rand.New(rand.NewSource(seed)),
	}
}

func (c *caller) tryAcquireAIMD() (int, bool) {
	if !c.cfg.aimd {
		return 0, true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inflight >= int(c.limit) {
		return 0, false
	}
	c.inflight++
	return c.inflight, true
}

func (c *caller) recordOutcome(ok bool, inflStart int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cfg.aimd {
		c.inflight--
		if ok {
			if float64(inflStart)*2 >= c.limit {
				c.limit = math.Min(c.cfg.aimdMax, c.limit+1.0)
			}
		} else {
			c.limit = math.Max(c.cfg.aimdMin, c.limit*c.cfg.aimdBackoff)
		}
	}
	if c.cfg.budget {
		if ok {
			c.tokens = math.Min(10.0, c.tokens+c.cfg.tokenRatio)
		} else {
			c.tokens = math.Max(0.0, c.tokens-1.0)
		}
		return c.tokens > 5.0
	}
	return true
}

func (c *caller) backoff(k int) time.Duration {
	c.mu.Lock()
	u := c.rng.Float64()
	c.mu.Unlock()
	d := float64(c.cfg.base) * math.Pow(2, float64(k-1))
	return time.Duration(u * d)
}

func (c *caller) Call(parentCtx context.Context) bool {
	var parentDL time.Time
	hasParentDL := false
	if c.cfg.deadlineProp {
		parentDL, hasParentDL = parentCtx.Deadline()
	}

	for k := 1; k <= c.cfg.attempts; k++ {
		if c.cfg.cancelProp && parentCtx.Err() != nil {
			return false
		}
		attTimeout := c.timeout
		if hasParentDL {
			rem := time.Until(parentDL)
			if rem <= 2*time.Millisecond {
				return false
			}
			if rem < attTimeout {
				attTimeout = rem
			}
		}
		inflStart, allowed := c.tryAcquireAIMD()
		if !allowed {
			return false
		}

		var attCtx context.Context
		var cancel context.CancelFunc
		if c.cfg.cancelProp {
			attCtx, cancel = context.WithTimeout(parentCtx, attTimeout)
		} else if hasParentDL {
			attCtx, cancel = context.WithTimeout(context.Background(), attTimeout)
		} else {
			attCtx, cancel = context.WithTimeout(context.Background(), attTimeout)
		}

		out := new(rawBytes)
		err := c.cc.Invoke(attCtx, "/svc.Chain/Call", &rawBytes{data: []byte("x")}, out)
		cancel()

		ok := err == nil
		mayRetry := c.recordOutcome(ok, inflStart)
		if ok {
			return true
		}
		if k == c.cfg.attempts || !mayRetry {
			return false
		}
		if c.cfg.cancelProp && parentCtx.Err() != nil {
			return false
		}
		delay := c.backoff(k)
		if hasParentDL && time.Until(parentDL)-delay <= 2*time.Millisecond {
			return false
		}
		if delay > 0 {
			if c.cfg.cancelProp {
				t := time.NewTimer(delay)
				select {
				case <-t.C:
				case <-parentCtx.Done():
					t.Stop()
					return false
				}
			} else {
				time.Sleep(delay)
			}
		}
	}
	return false
}

// --- Leaf Server ---

type leafSrv struct {
	pool      *workerPool
	svcMean   time.Duration
	leafDist  string // exp | det
	leafAbort bool
	rngMu     sync.Mutex
	rng       *rand.Rand
}

func (s *leafSrv) sampleSvc() time.Duration {
	if s.leafDist == "det" {
		return s.svcMean
	}
	s.rngMu.Lock()
	x := s.rng.ExpFloat64()
	s.rngMu.Unlock()
	return time.Duration(x * float64(s.svcMean))
}

func (s *leafSrv) Call(ctx context.Context, _ *rawBytes) (*rawBytes, error) {
	ok, code := s.pool.acquire(ctx)
	if !ok {
		return nil, status.Error(code, "rejected/dropped")
	}
	defer s.pool.release()

	dur := s.sampleSvc()
	t := time.NewTimer(dur)
	if s.pool.honorsCancel && s.leafAbort {
		select {
		case <-t.C:
			s.pool.completed.Add(1)
			if ctx.Err() != nil {
				s.pool.wasted.Add(1)
			}
			return &rawBytes{data: []byte("ok")}, nil
		case <-ctx.Done():
			t.Stop()
			s.pool.aborted.Add(1)
			return nil, status.Error(codes.Canceled, "aborted")
		}
	}
	<-t.C
	s.pool.completed.Add(1)
	if ctx.Err() != nil {
		s.pool.wasted.Add(1)
	}
	return &rawBytes{data: []byte("ok")}, nil
}

func (s *leafSrv) SetCap(_ context.Context, req *rawBytes) (*rawBytes, error) {
	v, err := strconv.Atoi(strings.TrimSpace(string(req.data)))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.pool.SetCap(v)
	return &rawBytes{data: []byte("ok")}, nil
}

func (s *leafSrv) Stats(_ context.Context, _ *rawBytes) (*rawBytes, error) {
	b, _ := json.Marshal(s.pool.snapshot())
	return &rawBytes{data: b}, nil
}

// --- Mid-Tier Server ---

type midSrv struct {
	pool    *workerPool
	caller  *caller
	svcMean time.Duration
	dropCtx bool // true => deliberately drop incoming ctx (context.Background()) to model broken hop
	rngMu   sync.Mutex
	rng     *rand.Rand
}

func (s *midSrv) Call(ctx context.Context, _ *rawBytes) (*rawBytes, error) {
	useCtx := ctx
	if s.dropCtx {
		useCtx = context.Background()
	}
	ok, code := s.pool.acquire(useCtx)
	if !ok {
		return nil, status.Error(code, "mid rejected/dropped")
	}
	defer s.pool.release()

	// Local step (~2 ms exponential)
	s.rngMu.Lock()
	x := s.rng.ExpFloat64()
	s.rngMu.Unlock()
	localDur := time.Duration(x * float64(s.svcMean))
	t := time.NewTimer(localDur)
	if s.pool.honorsCancel && !s.dropCtx {
		select {
		case <-t.C:
		case <-useCtx.Done():
			t.Stop()
			s.pool.aborted.Add(1)
			return nil, status.Error(codes.Canceled, "mid aborted")
		}
	} else {
		<-t.C
	}

	callCtx := useCtx
	if !s.pool.honorsCancel && !s.pool.deadlineProp {
		callCtx = context.Background()
	}
	if s.caller.Call(callCtx) {
		s.pool.completed.Add(1)
		return &rawBytes{data: []byte("ok")}, nil
	}
	if s.pool.honorsCancel && !s.dropCtx && useCtx.Err() != nil {
		s.pool.aborted.Add(1)
		return nil, status.Error(codes.Canceled, "downstream aborted")
	}
	s.pool.completed.Add(1)
	return nil, status.Error(codes.Unavailable, "downstream failed")
}

func (s *midSrv) SetCap(_ context.Context, req *rawBytes) (*rawBytes, error) {
	v, err := strconv.Atoi(strings.TrimSpace(string(req.data)))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.pool.SetCap(v)
	return &rawBytes{data: []byte("ok")}, nil
}

func (s *midSrv) Stats(_ context.Context, _ *rawBytes) (*rawBytes, error) {
	b, _ := json.Marshal(s.pool.snapshot())
	return &rawBytes{data: b}, nil
}

// --- Policy Definitions ---

type policySpec struct {
	attempts       int
	tierAttempts   int
	budget         bool
	tokenRatio     float64
	aimd           bool
	cancelProp     bool
	deadlineProp   bool
	leafAbort      bool
	dropExpired    bool
	brokenTier     int    // 0 = none, 2 = tier 2 drops ctx
	qdiscMid       string // fifo | lifo | codel
	qdiscLeaf      string // fifo | lifo | codel
	leafDist       string // exp | det
	leafLazy       bool   // leaf removes cancelled waiters at dequeue (sim3) rather than at once
	leafQueue      int    // waiting slots, excluding workers
	sharedDeadline bool   // one client timeout spans all attempts and intervening backoff
}

func getPolicy(name string) (policySpec, error) {
	base := policySpec{
		attempts: 4, tierAttempts: 4, tokenRatio: 0.1,
		leafAbort: true, leafQueue: 50, qdiscMid: "fifo", qdiscLeaf: "fifo", leafDist: "exp",
	}
	switch name {
	case "No retries":
		base.attempts, base.tierAttempts = 1, 1
	case "Full jitter":
		// default
	case "Retry budget":
		base.budget = true
	case "Deadlines + cancellation":
		base.cancelProp, base.deadlineProp = true, true
	case "Deadlines + cancellation, leaf cannot abort":
		base.cancelProp, base.deadlineProp, base.leafAbort = true, true, false
	case "Deadlines + cancellation, leaf cannot abort, eager K=25":
		base.cancelProp, base.deadlineProp, base.leafAbort = true, true, false
		base.leafQueue = 25
	case "Deadlines + cancellation, leaf cannot abort, lazy leaf queue":
		base.cancelProp, base.deadlineProp, base.leafAbort, base.leafLazy = true, true, false, true
	case "Deadlines + cancellation, tier 2 drops ctx":
		base.cancelProp, base.deadlineProp, base.brokenTier = true, true, 2
	case "Deadlines + cancellation + budget, tier 2 drops ctx":
		base.cancelProp, base.deadlineProp, base.budget, base.brokenTier = true, true, true, 2
	case "AIMD limit":
		base.aimd = true
	case "Adaptive LIFO, every tier":
		base.qdiscMid, base.qdiscLeaf = "lifo", "lifo"
	case "Adaptive LIFO, leaf only":
		base.qdiscMid, base.qdiscLeaf = "fifo", "lifo"
	case "CoDel, every tier":
		base.qdiscMid, base.qdiscLeaf = "codel", "codel"
	case "Deadlines + cancellation (det)", "Deadlines + cancellation (det, shared deadline)":
		base.cancelProp, base.deadlineProp, base.leafDist = true, true, "det"
		base.sharedDeadline = name == "Deadlines + cancellation (det, shared deadline)"
	case "Deadlines + cancellation + budget (det)":
		base.cancelProp, base.deadlineProp, base.budget, base.leafDist = true, true, true, "det"
	default:
		return policySpec{}, fmt.Errorf("unknown policy %q", name)
	}
	return base, nil
}

// --- Server Runners ---

func serveGRPC(addr string, reg func(*grpc.Server)) *grpc.Server {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen %s: %v", addr, err)
	}
	srv := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.MaxConcurrentStreams(10000),
	)
	reg(srv)
	go func() {
		if err := srv.Serve(lis); err != nil {
			log.Fatalf("serve %s: %v", addr, err)
		}
	}()
	return srv
}

func dialGRPC(addr string) *grpc.ClientConn {
	target := addr
	if !strings.Contains(target, "://") {
		target = "passthrough:///" + target
	}
	cc, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})),
	)
	if err != nil {
		log.Fatalf("dial %s: %v", addr, err)
	}
	return cc
}

func runLeaf(args []string) {
	fs := flag.NewFlagSet("leaf", flag.ExitOnError)
	port := fs.Int("port", 51000, "")
	workers := fs.Int("workers", 10, "")
	qcap := fs.Int("q", 50, "")
	svcMs := fs.Float64("svc-ms", 50.0, "")
	qdisc := fs.String("qdisc", "fifo", "")
	cancelProp := fs.Bool("cancel", false, "")
	deadlineProp := fs.Bool("deadline", false, "")
	dropExp := fs.Bool("drop-exp", false, "")
	leafAbort := fs.Bool("leaf-abort", true, "")
	leafDist := fs.String("leaf-dist", "exp", "")
	lazy := fs.Bool("lazy-cancel", false, "")
	seed := fs.Int64("seed", 1, "")
	_ = fs.Parse(args)

	pool := newWorkerPool(*workers, *qcap, *qdisc, *cancelProp, *deadlineProp, *dropExp)
	pool.lazyCancel = *lazy
	srv := &leafSrv{
		pool:      pool,
		svcMean:   time.Duration(*svcMs * float64(time.Millisecond)),
		leafDist:  *leafDist,
		leafAbort: *leafAbort,
		rng:       rand.New(rand.NewSource(*seed)),
	}
	serveGRPC(fmt.Sprintf("127.0.0.1:%d", *port), func(s *grpc.Server) {
		s.RegisterService(&chainServiceDesc, srv)
	})
	serveGRPC(fmt.Sprintf("127.0.0.1:%d", *port+7), func(s *grpc.Server) {
		s.RegisterService(&controlServiceDesc, srv)
	})
	select {}
}

func runMid(args []string) {
	fs := flag.NewFlagSet("mid", flag.ExitOnError)
	port := fs.Int("port", 51001, "")
	down := fs.String("down", "127.0.0.1:51000", "")
	workers := fs.Int("workers", 64, "")
	qcap := fs.Int("q", 256, "")
	svcMs := fs.Float64("svc-ms", 2.0, "")
	timeoutMs := fs.Float64("timeout-ms", 250.0, "")
	attempts := fs.Int("attempts", 4, "")
	budget := fs.Bool("budget", false, "")
	tokenRatio := fs.Float64("token-ratio", 0.1, "")
	aimd := fs.Bool("aimd", false, "")
	cancelProp := fs.Bool("cancel", false, "")
	deadlineProp := fs.Bool("deadline", false, "")
	dropExp := fs.Bool("drop-exp", false, "")
	dropCtx := fs.Bool("drop-ctx", false, "")
	qdisc := fs.String("qdisc", "fifo", "")
	seed := fs.Int64("seed", 1, "")
	_ = fs.Parse(args)

	cc := dialGRPC(*down)
	rcfg := retryConfig{
		attempts:     *attempts,
		base:         25 * time.Millisecond,
		budget:       *budget,
		tokenRatio:   *tokenRatio,
		aimd:         *aimd,
		aimdInit:     20.0,
		aimdMin:      1.0,
		aimdMax:      1000.0,
		aimdBackoff:  0.9,
		cancelProp:   *cancelProp && !*dropCtx,
		deadlineProp: *deadlineProp && !*dropCtx,
	}
	c := newCaller(cc, time.Duration(*timeoutMs*float64(time.Millisecond)), rcfg, *seed+1000)
	pool := newWorkerPool(*workers, *qcap, *qdisc, *cancelProp && !*dropCtx, *deadlineProp && !*dropCtx, *dropExp)
	srv := &midSrv{
		pool:    pool,
		caller:  c,
		svcMean: time.Duration(*svcMs * float64(time.Millisecond)),
		dropCtx: *dropCtx,
		rng:     rand.New(rand.NewSource(*seed)),
	}
	serveGRPC(fmt.Sprintf("127.0.0.1:%d", *port), func(s *grpc.Server) {
		s.RegisterService(&chainServiceDesc, srv)
	})
	serveGRPC(fmt.Sprintf("127.0.0.1:%d", *port+7), func(s *grpc.Server) {
		s.RegisterService(&controlServiceDesc, srv)
	})
	select {}
}

// --- Experiment Orchestrator ---

func findFreePortBlock(hint, depth int) int {
	base := hint
	if base < 52000 || base > 59000 {
		base = 52000 + (os.Getpid()%400)*10
	}
	for p := base; p < 61000; p += 10 {
		ports := []int{p, p + 7}
		// block of 10: leaf p, mids p+1..p+depth-1, their control ports +7 (needs depth <= 3)
		for i := 1; i < depth; i++ {
			ports = append(ports, p+i, p+i+7)
		}
		var liss []net.Listener
		ok := true
		for _, pt := range ports {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", pt))
			if err != nil {
				ok = false
				break
			}
			liss = append(liss, l)
		}
		for _, l := range liss {
			_ = l.Close()
		}
		if ok {
			return p
		}
	}
	log.Fatalf("no free port block found starting at %d", base)
	return 0
}

func waitPort(addr string, maxWait time.Duration) error {
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}

func runExperiment(args []string) {
	fs := flag.NewFlagSet("experiment", flag.ExitOnError)
	policyName := fs.String("policy", "Full jitter", "")
	rep := fs.Int("rep", 1, "")
	depth := fs.Int("depth", 3, "")
	lam := fs.Float64("lam", 120.0, "")
	basePort := fs.Int("base-port", 51000, "")
	horizon := fs.Int("horizon", 90, "")
	outStart := fs.Int("out-start", 20, "")
	outLen := fs.Int("out-len", 15, "")
	leafWorkers := fs.Int("leaf-workers", 10, "")
	outCap := fs.Int("out-cap", 5, "")
	outPath := fs.String("out", "../../data/tb_go.jsonl", "")
	_ = fs.Parse(args)

	pol, err := getPolicy(*policyName)
	if err != nil {
		log.Fatal(err)
	}
	if *depth < 1 || *depth > 3 {
		log.Fatalf("depth %d unsupported: port block layout fits depth <= 3", *depth)
	}

	exe, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}

	var procs []*exec.Cmd
	var procMu sync.Mutex
	var shuttingDown atomic.Bool
	childErr := make(chan error, 8)

	cleanup := func() {
		shuttingDown.Store(true)
		procMu.Lock()
		defer procMu.Unlock()
		for _, p := range procs {
			if p.Process != nil {
				_ = p.Process.Kill()
			}
		}
	}
	defer cleanup()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		cleanup()
		os.Exit(130)
	}()

	startChild := func(label string, cmd *exec.Cmd) {
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			cleanup()
			log.Fatalf("start %s: %v", label, err)
		}
		procMu.Lock()
		procs = append(procs, cmd)
		procMu.Unlock()
		go func() {
			err := cmd.Wait()
			if !shuttingDown.Load() {
				childErr <- fmt.Errorf("child %s exited unexpectedly: %v", label, err)
			}
		}()
	}

	leafPort := findFreePortBlock(*basePort, *depth)
	leafCmd := exec.Command(exe, "leaf",
		fmt.Sprintf("-port=%d", leafPort),
		fmt.Sprintf("-workers=%d", *leafWorkers),
		fmt.Sprintf("-q=%d", pol.leafQueue), "-svc-ms=50",
		fmt.Sprintf("-qdisc=%s", pol.qdiscLeaf),
		fmt.Sprintf("-cancel=%t", pol.cancelProp),
		fmt.Sprintf("-deadline=%t", pol.deadlineProp),
		fmt.Sprintf("-drop-exp=%t", pol.dropExpired),
		fmt.Sprintf("-leaf-abort=%t", pol.leafAbort),
		fmt.Sprintf("-leaf-dist=%s", pol.leafDist),
		fmt.Sprintf("-lazy-cancel=%t", pol.leafLazy),
		fmt.Sprintf("-seed=%d", *rep*100+99),
	)
	startChild("leaf", leafCmd)

	downAddr := fmt.Sprintf("127.0.0.1:%d", leafPort)
	waitAddrs := []string{fmt.Sprintf("127.0.0.1:%d", leafPort), fmt.Sprintf("127.0.0.1:%d", leafPort+7)}
	for i := *depth - 1; i >= 1; i-- {
		port := leafPort + i
		tDownMs := 250.0 * float64(*depth-i)
		dropCtx := pol.brokenTier == i
		midCmd := exec.Command(exe, "mid",
			fmt.Sprintf("-port=%d", port),
			fmt.Sprintf("-down=%s", downAddr),
			"-workers=64", "-q=256", "-svc-ms=2",
			fmt.Sprintf("-timeout-ms=%.1f", tDownMs),
			fmt.Sprintf("-attempts=%d", pol.tierAttempts),
			fmt.Sprintf("-budget=%t", pol.budget),
			fmt.Sprintf("-token-ratio=%.3f", pol.tokenRatio),
			fmt.Sprintf("-aimd=%t", pol.aimd),
			fmt.Sprintf("-cancel=%t", pol.cancelProp),
			fmt.Sprintf("-deadline=%t", pol.deadlineProp),
			fmt.Sprintf("-drop-exp=%t", pol.dropExpired),
			fmt.Sprintf("-drop-ctx=%t", dropCtx),
			fmt.Sprintf("-qdisc=%s", pol.qdiscMid),
			fmt.Sprintf("-seed=%d", *rep*100+i),
		)
		startChild(fmt.Sprintf("mid-%d", i), midCmd)
		downAddr = fmt.Sprintf("127.0.0.1:%d", port)
		waitAddrs = append(waitAddrs, downAddr, fmt.Sprintf("127.0.0.1:%d", port+7))
	}

	for _, wa := range waitAddrs {
		select {
		case err := <-childErr:
			cleanup()
			log.Fatal(err)
		default:
		}
		if err := waitPort(wa, 5*time.Second); err != nil {
			cleanup()
			log.Fatal(err)
		}
	}
	// Confirm no child exited right after binding
	time.Sleep(200 * time.Millisecond)
	select {
	case err := <-childErr:
		cleanup()
		log.Fatal(err)
	default:
	}

	topCC := dialGRPC(downAddr)
	defer topCC.Close()
	ctlCC := dialGRPC(fmt.Sprintf("127.0.0.1:%d", leafPort+7))
	defer ctlCC.Close()

	clientTimeout := time.Duration(250*(*depth)) * time.Millisecond
	clientCaller := newCaller(topCC, clientTimeout, retryConfig{
		attempts:     pol.attempts,
		base:         25 * time.Millisecond,
		budget:       pol.budget,
		tokenRatio:   pol.tokenRatio,
		aimd:         pol.aimd,
		aimdInit:     20.0,
		aimdMin:      1.0,
		aimdMax:      1000.0,
		aimdBackoff:  0.9,
		cancelProp:   pol.cancelProp,
		deadlineProp: pol.deadlineProp,
	}, int64(*rep*100))

	n := *horizon
	off := make([]int, n)
	okb := make([]int, n)
	var onTime, lateSuccess int
	var dispatchOver5ms, dispatchOver10ms, shed int
	var dispatchTotal, dispatchMax time.Duration
	var resMu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 2048) // cap loadgen goroutines so host can never run away

	rng := rand.New(rand.NewSource(int64(*rep)))
	t0 := time.Now()
	t := 0.0
	outStarted := false
	outEnded := false

	setCap := func(capVal int) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		out := new(rawBytes)
		if err := ctlCC.Invoke(ctx, "/svc.Control/SetCap", &rawBytes{data: []byte(strconv.Itoa(capVal))}, out); err != nil {
			log.Printf("SetCap(%d) err: %v", capVal, err)
		}
	}

	for t < float64(n) {
		select {
		case err := <-childErr:
			cleanup()
			log.Fatal(err)
		default:
		}
		t += rng.ExpFloat64() / *lam
		if t >= float64(n) {
			break
		}
		target := t0.Add(time.Duration(t * float64(time.Second)))
		if wait := time.Until(target); wait > 0 {
			time.Sleep(wait)
		}
		if !outStarted && t >= float64(*outStart) {
			outStarted = true
			go setCap(*outCap)
		}
		if !outEnded && t >= float64(*outStart+*outLen) {
			outEnded = true
			go setCap(*leafWorkers)
		}

		reqSec := int(t)
		lag := time.Since(target)
		dispatchTotal += lag
		if lag > dispatchMax {
			dispatchMax = lag
		}
		if lag > 5*time.Millisecond {
			dispatchOver5ms++
		}
		if lag > 10*time.Millisecond {
			dispatchOver10ms++
		}
		resMu.Lock()
		if reqSec >= 0 && reqSec < n {
			off[reqSec]++
		}
		resMu.Unlock()

		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func(scheduled time.Time, arrivalSecond int) {
				defer func() {
					<-sem
					wg.Done()
				}()
				// The original client renews its timeout at each Invoke. Only the
				// paired control adds a deadline around the entire application loop.
				parent := context.Background()
				if pol.sharedDeadline {
					var cancel context.CancelFunc
					parent, cancel = context.WithTimeout(parent, clientTimeout)
					defer cancel()
				}
				ok := clientCaller.Call(parent)
				if ok {
					completed := time.Now()
					doneSec := int(completed.Sub(t0).Seconds())
					resMu.Lock()
					if arrivalSecond >= *outStart {
						if completed.Sub(scheduled) <= clientTimeout {
							onTime++
						} else {
							lateSuccess++
						}
					}
					if doneSec >= 0 && doneSec < n {
						okb[doneSec]++
					}
					resMu.Unlock()
				}
			}(target, reqSec)
		default:
			// Extremely unlikely at 2048 cap, counts as dropped/failed
			shed++
		}
	}

	// Brief drain for in-flight requests
	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		cleanup()
		log.Fatal("client drain incomplete, refusing to record partial cohort")
	}

	// Fetch leaf server counters via control port
	leafStats := map[string]int64{}
	{
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		out := new(rawBytes)
		if err := ctlCC.Invoke(ctx, "/svc.Control/Stats", &rawBytes{}, out); err == nil {
			_ = json.Unmarshal(out.data, &leafStats)
		}
		cancel()
	}
	midStats := map[string]map[string]int64{}
	for i := 1; i < *depth; i++ {
		cc := dialGRPC(fmt.Sprintf("127.0.0.1:%d", leafPort+i+7))
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		out := new(rawBytes)
		m := map[string]int64{}
		if err := cc.Invoke(ctx, "/svc.Control/Stats", &rawBytes{}, out); err == nil {
			_ = json.Unmarshal(out.data, &m)
		} else {
			log.Printf("mid-%d Stats err: %v", i, err)
		}
		cancel()
		_ = cc.Close()
		midStats[strconv.Itoa(i)] = m
	}

	sumSlice := func(xs []int, a, b int) int {
		s := 0
		for i := a; i < b && i < len(xs); i++ {
			if i >= 0 {
				s += xs[i]
			}
		}
		return s
	}

	a := *outStart
	e := *outStart + *outLen
	var rec *int
	for s := e; s <= n-10; s++ {
		o := sumSlice(off, s, s+10)
		if o > 0 && float64(sumSlice(okb, s, s+10)) >= 0.95*float64(o) {
			v := s - e
			rec = &v
			break
		}
	}

	baseOff := maxInt(1, sumSlice(off, 5, a))
	postOff := maxInt(1, sumSlice(off, a, n))
	postOk := sumSlice(okb, a, n)
	tailOff := maxInt(1, sumSlice(off, n-20, n))
	tailOk := sumSlice(okb, n-20, n)

	lostFrac := math.Max(0, float64(postOff-postOk)) / float64(postOff)
	baseSucc := float64(sumSlice(okb, 5, a)) / float64(baseOff)
	tailSucc := float64(tailOk) / float64(tailOff)
	wastedFrac := 0.0
	if leafStats["completed"] > 0 {
		wastedFrac = float64(leafStats["wasted"]) / float64(leafStats["completed"])
	}

	if leafStats["arrivals"] == 0 || baseSucc < 0.05 {
		cleanup()
		log.Fatalf("invalid run for %s rep=%d: baseline=%.1f%% leaf_arr=%d (refusing to record)", *policyName, *rep, 100*baseSucc, leafStats["arrivals"])
	}

	record := map[string]any{
		// key names every setting that defines the experiment (old v4.0/v4.1 keys were policy|depth|rep)
		"key":                fmt.Sprintf("%s|d%d|rep%d|lam%g|h%d|out%d+%d", *policyName, *depth, *rep, *lam, *horizon, *outStart, *outLen),
		"policy":             *policyName,
		"shared_deadline":    pol.sharedDeadline,
		"client_timeout_ms":  clientTimeout.Milliseconds(),
		"leaf_queue":         pol.leafQueue,
		"cohort":             postOff,
		"on_time":            onTime,
		"late_success":       lateSuccess,
		"dispatch_mean_ms":   float64(dispatchTotal) / float64(time.Millisecond) / float64(maxInt(1, sumSlice(off, 0, n))),
		"dispatch_max_ms":    float64(dispatchMax) / float64(time.Millisecond),
		"dispatch_over_5ms":  dispatchOver5ms,
		"dispatch_over_10ms": dispatchOver10ms,
		"shed":               shed,
		"rep":                *rep,
		"depth":              *depth,
		"lam":                *lam,
		"horizon":            *horizon,
		"out_start":          *outStart,
		"out_len":            *outLen,
		"recovery_s":         rec,
		"recovered":          rec != nil,
		"baseline_success":   baseSucc,
		"lost_frac":          lostFrac,
		"tail_success":       tailSucc,
		"wasted_frac":        wastedFrac,
		"leaf_stats":         leafStats,
		"mid_stats":          midStats,
		"ok":                 okb,
		"offered":            off,
	}

	if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
		log.Fatal(err)
	}
	f, err := os.OpenFile(*outPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
	enc, _ := json.Marshal(record)
	_, _ = f.Write(append(enc, '\n'))
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()

	stateStr := "STUCK"
	recVal := -1
	if rec != nil {
		stateStr = "RECOVERED"
		recVal = *rec
	}
	fmt.Printf("%-52s rep=%2d %-9s rec=%3d base=%5.1f%% lost=%5.1f%% tail=%5.1f%% leaf_arr=%d leaf_abort=%d\n",
		*policyName, *rep, stateStr, recVal, 100*baseSucc, 100*lostFrac, 100*tailSucc,
		leafStats["arrivals"], leafStats["aborted"])
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: grpc_testbed <leaf|mid|experiment> [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "leaf":
		runLeaf(os.Args[2:])
	case "mid":
		runMid(os.Args[2:])
	case "experiment":
		runExperiment(os.Args[2:])
	default:
		log.Fatalf("unknown role %q", os.Args[1])
	}
}
