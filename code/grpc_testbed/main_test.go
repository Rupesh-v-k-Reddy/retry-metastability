package main

import (
	"context"
	"math/rand"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestThreeTierBufconn(t *testing.T) {
	makeSrv := func(reg func(*grpc.Server)) (*bufconn.Listener, *grpc.Server) {
		lis := bufconn.Listen(1024 * 1024)
		srv := grpc.NewServer(grpc.ForceServerCodec(rawCodec{}), grpc.MaxConcurrentStreams(10000))
		reg(srv)
		go srv.Serve(lis)
		return lis, srv
	}
	dialBuf := func(lis *bufconn.Listener) *grpc.ClientConn {
		cc, err := grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})),
		)
		if err != nil {
			t.Fatal(err)
		}
		return cc
	}

	leafPool := newWorkerPool(10, 50, "fifo", true, true, false)
	leaf := &leafSrv{pool: leafPool, svcMean: 5 * time.Millisecond, leafDist: "exp", leafAbort: true, rng: rand.New(rand.NewSource(1))}
	lLis, lSrv := makeSrv(func(s *grpc.Server) { s.RegisterService(&chainServiceDesc, leaf) })
	defer lSrv.Stop()

	cc2 := dialBuf(lLis)
	defer cc2.Close()
	c2 := newCaller(cc2, 250*time.Millisecond, retryConfig{attempts: 4, base: 25 * time.Millisecond, cancelProp: true, deadlineProp: true}, 2)
	m2 := &midSrv{pool: newWorkerPool(64, 256, "fifo", true, true, false), caller: c2, svcMean: 2 * time.Millisecond, rng: rand.New(rand.NewSource(2))}
	m2Lis, m2Srv := makeSrv(func(s *grpc.Server) { s.RegisterService(&chainServiceDesc, m2) })
	defer m2Srv.Stop()

	cc1 := dialBuf(m2Lis)
	defer cc1.Close()
	c1 := newCaller(cc1, 500*time.Millisecond, retryConfig{attempts: 4, base: 25 * time.Millisecond, cancelProp: true, deadlineProp: true}, 3)
	m1 := &midSrv{pool: newWorkerPool(64, 256, "fifo", true, true, false), caller: c1, svcMean: 2 * time.Millisecond, rng: rand.New(rand.NewSource(3))}
	m1Lis, m1Srv := makeSrv(func(s *grpc.Server) { s.RegisterService(&chainServiceDesc, m1) })
	defer m1Srv.Stop()

	cc0 := dialBuf(m1Lis)
	defer cc0.Close()
	c0 := newCaller(cc0, 750*time.Millisecond, retryConfig{attempts: 4, base: 25 * time.Millisecond, cancelProp: true, deadlineProp: true}, 4)
	if !c0.Call(context.Background()) {
		t.Fatalf("3-tier call failed! leaf arrivals=%d", leafPool.arrivals.Load())
	}
	t.Logf("3-tier call succeeded! leaf arrivals=%d", leafPool.arrivals.Load())
}

func TestRawCodecRPC(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.MaxConcurrentStreams(10000),
	)
	pool := newWorkerPool(4, 10, "fifo", true, true, false)
	leaf := &leafSrv{pool: pool, svcMean: 5 * time.Millisecond, leafDist: "det", leafAbort: true}
	srv.RegisterService(&chainServiceDesc, leaf)
	srv.RegisterService(&controlServiceDesc, leaf)
	go srv.Serve(lis)
	defer srv.Stop()

	cc, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out := new(rawBytes)
	if err := cc.Invoke(ctx, "/svc.Chain/Call", &rawBytes{data: []byte("x")}, out); err != nil {
		t.Fatalf("Chain.Call err: %v", err)
	}
	if string(out.data) != "ok" {
		t.Fatalf("unexpected resp %q", string(out.data))
	}
	out2 := new(rawBytes)
	if err := cc.Invoke(ctx, "/svc.Control/Stats", &rawBytes{}, out2); err != nil {
		t.Fatalf("Control.Stats err: %v", err)
	}
	t.Logf("Stats ok: %s", string(out2.data))
}

func TestLeafAbortOnCancel(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.ForceServerCodec(rawCodec{}), grpc.MaxConcurrentStreams(10000))
	pool := newWorkerPool(4, 10, "fifo", true, true, false)
	leaf := &leafSrv{pool: pool, svcMean: 500 * time.Millisecond, leafDist: "det", leafAbort: true}
	srv.RegisterService(&chainServiceDesc, leaf)
	go srv.Serve(lis)
	defer srv.Stop()

	cc, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	out := new(rawBytes)
	if err := cc.Invoke(ctx, "/svc.Chain/Call", &rawBytes{data: []byte("x")}, out); err == nil {
		t.Fatalf("expected timeout error")
	}
	time.Sleep(40 * time.Millisecond)
	if pool.aborted.Load() != 1 || pool.completed.Load() != 0 {
		t.Fatalf("expected aborted=1 completed=0, got aborted=%d completed=%d", pool.aborted.Load(), pool.completed.Load())
	}
}

func TestAllPoliciesValid(t *testing.T) {
	names := []string{
		"Full jitter", "Retry budget", "No retries", "Deadlines + cancellation",
		"Deadlines + cancellation, leaf cannot abort",
		"Deadlines + cancellation, tier 2 drops ctx",
		"Deadlines + cancellation + budget, tier 2 drops ctx",
		"AIMD limit", "Adaptive LIFO, every tier", "Adaptive LIFO, leaf only",
		"CoDel, every tier", "Deadlines + cancellation (det)", "Deadlines + cancellation + budget (det)",
	}
	for _, n := range names {
		if _, err := getPolicy(n); err != nil {
			t.Fatalf("policy %q invalid: %v", n, err)
		}
	}
}

func TestDeadlineScopeControl(t *testing.T) {
	base, err := getPolicy("Deadlines + cancellation (det)")
	if err != nil {
		t.Fatal(err)
	}
	shared, err := getPolicy("Deadlines + cancellation (det, shared deadline)")
	if err != nil {
		t.Fatal(err)
	}
	if base.sharedDeadline || !shared.sharedDeadline || base.attempts != 4 || !base.deadlineProp {
		t.Fatal("invalid scope control")
	}
	shared.sharedDeadline = false
	if base != shared {
		t.Fatal("the two arms must differ only in the outer deadline")
	}
}

func TestEagerQueueSizeControl(t *testing.T) {
	base, err := getPolicy("Deadlines + cancellation, leaf cannot abort")
	if err != nil {
		t.Fatal(err)
	}
	small, err := getPolicy("Deadlines + cancellation, leaf cannot abort, eager K=25")
	if err != nil {
		t.Fatal(err)
	}
	if base.leafQueue != 50 || small.leafQueue != 25 || small.leafAbort || small.leafLazy {
		t.Fatal("expected eager, non-interruptible service, K=50 vs K=25")
	}
	small.leafQueue = 50
	if small != base {
		t.Fatal("queue length must be the only policy change")
	}
}
