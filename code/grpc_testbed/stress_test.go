package main

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// TestAcquireCancelRaceNoSlotLeak hammers a tiny pool with waiters whose deadlines expire
// around the moment a slot is granted. A slot granted to a waiter that then takes the
// ctx.Done() branch must be handed back; otherwise busy stays > 0 after every caller is gone.
// This is a logic race under the pool mutex, so -race alone cannot catch it: the test checks
// the end state.
func TestAcquireCancelRaceNoSlotLeak(t *testing.T) {
	const workers, goroutines, iters = 2, 64, 3000
	p := newWorkerPool(workers, 1000, "fifo", true, true, false)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < iters; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(r.Intn(200))*time.Microsecond)
				if ok, _ := p.acquire(ctx); ok {
					p.release()
				}
				cancel()
			}
		}(int64(g + 1))
	}
	wg.Wait()

	p.mu.Lock()
	busy, qlen := p.busy, len(p.q)
	p.mu.Unlock()
	if busy != 0 || qlen != 0 {
		t.Fatalf("worker slots leaked: busy=%d qlen=%d after all %d acquires finished (cap %d)",
			busy, qlen, goroutines*iters, workers)
	}
}

// TestLazyCancelKeepsQueueSlot checks the two queue semantics compared in the paper:
// eager (Go-idiomatic) removal frees the queue slot as soon as the waiter's ctx expires;
// lazy (sim3) removal keeps it until the item is dequeued, so a new arrival is rejected.
func TestLazyCancelKeepsQueueSlot(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		p := newWorkerPool(1, 1, "fifo", true, true, false)
		p.lazyCancel = lazy
		if ok, _ := p.acquire(context.Background()); !ok { // occupies the only worker
			t.Fatal("first acquire failed")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		if ok, _ := p.acquire(ctx); ok { // queues, then times out
			t.Fatal("queued acquire should have timed out")
		}
		cancel()
		p.mu.Lock()
		qlen := len(p.q)
		p.mu.Unlock()
		short, cancel2 := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, code := p.acquire(short)
		cancel2()
		if lazy {
			if qlen != 1 || code.String() != "ResourceExhausted" {
				t.Fatalf("lazy: want cancelled item still queued (qlen 1) and new arrival rejected, got qlen=%d code=%v", qlen, code)
			}
		} else if qlen != 0 || code.String() == "ResourceExhausted" {
			t.Fatalf("eager: want cancelled item removed (qlen 0) and new arrival queued, got qlen=%d code=%v", qlen, code)
		}
		p.release() // frees the worker; lazy dispatch must now drop the dead item
		p.mu.Lock()
		busy, qlen := p.busy, len(p.q)
		p.mu.Unlock()
		if busy != 0 || qlen != 0 {
			t.Fatalf("lazy=%v: after release want busy=0 qlen=0, got busy=%d qlen=%d", lazy, busy, qlen)
		}
	}
}
