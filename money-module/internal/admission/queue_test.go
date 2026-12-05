package admission

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueue_ImmediateAcquireUpToMaxActive(t *testing.T) {
	const maxActive = 4
	q := New(maxActive, 8, 0)
	ctx := context.Background()

	for i := 0; i < maxActive; i++ {
		if err := q.Acquire(ctx); err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
	}
	active, queued := q.Stats()
	if active != maxActive || queued != 0 {
		t.Fatalf("Stats() = (%d, %d), want (%d, 0)", active, queued, maxActive)
	}

	for i := 0; i < maxActive; i++ {
		q.Release()
	}
	active, queued = q.Stats()
	if active != 0 || queued != 0 {
		t.Fatalf("after release Stats() = (%d, %d), want (0, 0)", active, queued)
	}
}

func TestQueue_FIFOHandoff(t *testing.T) {
	q := New(1, 3, 0)
	ctx := context.Background()

	if err := q.Acquire(ctx); err != nil {
		t.Fatal(err)
	}

	const waiters = 3
	order := make(chan int, waiters)
	deadline := time.Now().Add(2 * time.Second)
	for i := 0; i < waiters; i++ {
		i := i
		go func() {
			if err := q.Acquire(ctx); err != nil {
				t.Errorf("waiter %d acquire: %v", i, err)
				return
			}
			order <- i
		}()
		for {
			_, qu := q.Stats()
			if qu == i+1 {
				break
			}
			if time.Now().After(deadline) {
				a, qu := q.Stats()
				t.Fatalf("waiter %d never queued; Stats() = (%d, %d)", i, a, qu)
			}
			time.Sleep(time.Millisecond)
		}
	}

	if err := q.Acquire(ctx); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("4th waiter should overload immediately, got %v", err)
	}

	q.Release()
	want := 0
	for want < waiters {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("FIFO order: got %d, want %d", got, want)
			}
			want++
			q.Release()
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for waiter %d", want)
		}
	}
	if active, queued := q.Stats(); active != 0 || queued != 0 {
		t.Fatalf("final Stats() = (%d, %d), want (0, 0)", active, queued)
	}
}

func TestQueue_FullReturnsOverloadedImmediately(t *testing.T) {
	ctx := context.Background()

	t.Run("maxQueued=0", func(t *testing.T) {
		q := New(1, 0, 0)
		if err := q.Acquire(ctx); err != nil {
			t.Fatal(err)
		}
		if err := q.Acquire(ctx); !errors.Is(err, ErrOverloaded) {
			t.Fatalf("expected ErrOverloaded, got %v", err)
		}
		q.Release()
	})

	t.Run("maxQueued=2", func(t *testing.T) {
		q := New(1, 2, 0)
		if err := q.Acquire(ctx); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{}, 2)
		for i := 0; i < 2; i++ {
			go func() {
				if err := q.Acquire(ctx); err != nil {
					t.Errorf("queued acquire: %v", err)
					return
				}
				done <- struct{}{}
			}()
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			a, qu := q.Stats()
			if a == 1 && qu == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("queue did not fill; Stats() = (%d, %d)", a, qu)
			}
			time.Sleep(time.Millisecond)
		}
		if err := q.Acquire(ctx); !errors.Is(err, ErrOverloaded) {
			t.Fatalf("expected ErrOverloaded, got %v", err)
		}
		q.Release()
		for i := 0; i < 2; i++ {
			<-done
			q.Release()
		}
		if active, queued := q.Stats(); active != 0 || queued != 0 {
			t.Fatalf("after cleanup Stats() = (%d, %d), want (0, 0)", active, queued)
		}
	})
}

func TestQueue_MaxWaitTimeout(t *testing.T) {
	q := New(1, 4, 20*time.Millisecond)
	ctx := context.Background()

	if err := q.Acquire(ctx); err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- q.Acquire(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, qu := q.Stats()
		if qu == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiter never queued")
		}
		time.Sleep(time.Millisecond)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrOverloaded) {
			t.Fatalf("expected ErrOverloaded, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for maxWait")
	}

	active, queued := q.Stats()
	if active != 1 || queued != 0 {
		t.Fatalf("after timeout Stats() = (%d, %d), want (1, 0)", active, queued)
	}
	q.Release()
}

func TestQueue_ContextCanceledWhileWaiting(t *testing.T) {
	q := New(1, 4, 0)
	holderCtx := context.Background()
	if err := q.Acquire(holderCtx); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- q.Acquire(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, qu := q.Stats()
		if qu == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiter not queued")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("acquire did not return after cancel")
	}

	active, queued := q.Stats()
	if active != 1 || queued != 0 {
		t.Fatalf("Stats() = (%d, %d), want (1, 0)", active, queued)
	}
	q.Release()
	if active, queued := q.Stats(); active != 0 || queued != 0 {
		t.Fatalf("after holder release Stats() = (%d, %d), want (0, 0)", active, queued)
	}
}

func TestQueue_ContextDeadlineWhileWaiting(t *testing.T) {
	q := New(1, 4, 0)
	if err := q.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	err := q.Acquire(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	active, queued := q.Stats()
	if active != 1 || queued != 0 {
		t.Fatalf("Stats() = (%d, %d), want (1, 0)", active, queued)
	}
	q.Release()
}

func TestQueue_CancelRacesReleaseNoSlotLeak(t *testing.T) {
	q := New(1, 8, 0)
	ctx := context.Background()

	const attempts = 50
	for range attempts {
		if err := q.Acquire(ctx); err != nil {
			t.Fatalf("holder acquire: %v", err)
		}

		wctx, cancel := context.WithCancel(context.Background())
		waiterDone := make(chan error, 1)
		go func() {
			waiterDone <- q.Acquire(wctx)
		}()

		deadline := time.Now().Add(2 * time.Second)
		for {
			_, qu := q.Stats()
			if qu == 1 {
				break
			}
			if time.Now().After(deadline) {
				active, queued := q.Stats()
				t.Fatalf("waiter not queued; Stats() = (%d, %d)", active, queued)
			}
			time.Sleep(time.Millisecond)
		}

		var race sync.WaitGroup
		race.Add(2)
		go func() {
			defer race.Done()
			q.Release()
		}()
		go func() {
			defer race.Done()
			cancel()
		}()
		race.Wait()

		var err error
		select {
		case err = <-waiterDone:
		case <-time.After(2 * time.Second):
			t.Fatal("waiter did not return")
		}
		if err == nil {
			q.Release()
		} else if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter acquire: %v", err)
		}

		active, queued := q.Stats()
		if active != 0 || queued != 0 {
			t.Fatalf("after iteration Stats() = (%d, %d), want (0, 0)", active, queued)
		}
	}
}

func TestQueue_StaleHandoffDoesNotLeakSlot(t *testing.T) {
	ctx := context.Background()

	t.Run("canceled at handoff", func(t *testing.T) {
		q := New(1, 2, 0)
		if err := q.Acquire(ctx); err != nil {
			t.Fatal(err)
		}

		wctx, cancel := context.WithCancel(context.Background())
		waiterDone := make(chan error, 1)
		go func() {
			waiterDone <- q.Acquire(wctx)
		}()

		deadline := time.Now().Add(2 * time.Second)
		for {
			_, qu := q.Stats()
			if qu == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("waiter not queued")
			}
			time.Sleep(time.Millisecond)
		}

		cancel()
		q.Release()

		select {
		case err := <-waiterDone:
			if err == nil {
				q.Release()
				t.Fatal("expected error at stale handoff, Acquire returned nil")
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("waiter did not return after stale handoff")
		}

		if active, queued := q.Stats(); active != 0 || queued != 0 {
			t.Fatalf("Stats() = (%d, %d), want (0, 0)", active, queued)
		}
		if err := q.Acquire(ctx); err != nil {
			t.Fatalf("subsequent acquire: %v", err)
		}
		q.Release()
	})

	t.Run("grant races expired deadline", func(t *testing.T) {
		const iterations = 20
		for iter := 0; iter < iterations; iter++ {
			q := New(1, 4, 15*time.Millisecond)
			if err := q.Acquire(ctx); err != nil {
				t.Fatalf("iter %d holder acquire: %v", iter, err)
			}

			waiterDone := make(chan error, 1)
			go func() {
				waiterDone <- q.Acquire(ctx)
			}()

			deadline := time.Now().Add(2 * time.Second)
			for {
				_, qu := q.Stats()
				if qu == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("iter %d: waiter not queued", iter)
				}
				time.Sleep(time.Millisecond)
			}

			time.Sleep(14 * time.Millisecond)
			q.Release()

			var err error
			select {
			case err = <-waiterDone:
			case <-time.After(200 * time.Millisecond):
				t.Fatalf("iter %d: waiter stuck after release race", iter)
			}
			if err == nil {
				q.Release()
			} else if !errors.Is(err, ErrOverloaded) {
				t.Fatalf("iter %d: expected nil or ErrOverloaded, got %v", iter, err)
			}

			if active, queued := q.Stats(); active != 0 || queued != 0 {
				t.Fatalf("iter %d: Stats() = (%d, %d), want (0, 0)", iter, active, queued)
			}
			if err := q.Acquire(ctx); err != nil {
				t.Fatalf("iter %d: subsequent acquire: %v", iter, err)
			}
			q.Release()
		}
	})
}

func TestQueue_AlreadyCanceledContext(t *testing.T) {
	q := New(4, 4, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := q.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if active, queued := q.Stats(); active != 0 || queued != 0 {
		t.Fatalf("canceled acquire must not consume slot: Stats() = (%d, %d)", active, queued)
	}
}

func TestQueue_HighConcurrencyStress(t *testing.T) {
	const (
		maxActive = 4
		maxQueued = 32
		workers   = 200
	)
	q := New(maxActive, maxQueued, 0)
	ctx := context.Background()

	var peak atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			if err := q.Acquire(ctx); err != nil {
				if errors.Is(err, ErrOverloaded) {
					return
				}
				t.Errorf("acquire: %v", err)
				return
			}
			cur := int32(q.mustStatsActive())
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(time.Microsecond)
			q.Release()
		}()
	}
	wg.Wait()

	if peak.Load() > maxActive {
		t.Fatalf("observed peak active %d > maxActive %d", peak.Load(), maxActive)
	}
	active, queued := q.Stats()
	if active != 0 || queued != 0 {
		t.Fatalf("final Stats() = (%d, %d), want (0, 0)", active, queued)
	}
}

func (q *Queue) mustStatsActive() int {
	active, _ := q.Stats()
	return active
}
