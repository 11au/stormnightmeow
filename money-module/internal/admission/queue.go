package admission

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrOverloaded = errors.New("server overloaded")

type waiterState uint8

const (
	waiterQueued waiterState = iota
	waiterGranted
	waiterCanceled
)

type waiter struct {
	ready chan struct{}
	state waiterState
}

type Queue struct {
	mu        sync.Mutex
	active    int
	maxActive int
	waiters   []*waiter
	maxQueued int
	maxWait   time.Duration
}

func New(maxActive, maxQueued int, maxWait time.Duration) *Queue {
	if maxActive < 1 {
		maxActive = 1
	}
	if maxQueued < 0 {
		maxQueued = 0
	}
	return &Queue{
		maxActive: maxActive,
		maxQueued: maxQueued,
		maxWait:   maxWait,
	}
}

func (q *Queue) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	q.mu.Lock()
	if q.active < q.maxActive && len(q.waiters) == 0 {
		q.active++
		q.mu.Unlock()
		return nil
	}
	if len(q.waiters) >= q.maxQueued {
		q.mu.Unlock()
		return ErrOverloaded
	}
	w := &waiter{ready: make(chan struct{})}
	q.waiters = append(q.waiters, w)
	var deadline time.Time
	if q.maxWait > 0 {
		deadline = time.Now().Add(q.maxWait)
	}
	q.mu.Unlock()

	var timer *time.Timer
	var timerC <-chan time.Time
	if q.maxWait > 0 {
		timer = time.NewTimer(time.Until(deadline))
		timerC = timer.C
	}

	select {
	case <-w.ready:
		if timer != nil {
			timer.Stop()
		}
		if err := ctx.Err(); err != nil {
			q.cancelWaiter(w)
			return err
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			q.cancelWaiter(w)
			return ErrOverloaded
		}
		return nil
	case <-ctx.Done():
		if timer != nil {
			timer.Stop()
		}
		q.cancelWaiter(w)
		return ctx.Err()
	case <-timerC:
		q.cancelWaiter(w)
		return ErrOverloaded
	}
}

// cancelWaiter abandons w. If a slot was already handed to w, it is passed on
// so it is never leaked.
func (q *Queue) cancelWaiter(w *waiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if w.state == waiterGranted {
		w.state = waiterCanceled
		q.releaseLocked()
		return
	}
	w.state = waiterCanceled
	q.removeWaiterLocked(w)
}

func (q *Queue) resetWaitersIfEmpty() {
	if len(q.waiters) != 0 {
		return
	}
	if cap(q.waiters) <= q.maxQueued*2 {
		q.waiters = q.waiters[:0]
	} else {
		q.waiters = nil
	}
}

func (q *Queue) removeWaiterLocked(w *waiter) {
	for i, candidate := range q.waiters {
		if candidate == w {
			copy(q.waiters[i:], q.waiters[i+1:])
			q.waiters[len(q.waiters)-1] = nil
			q.waiters = q.waiters[:len(q.waiters)-1]
			q.resetWaitersIfEmpty()
			return
		}
	}
}

func (q *Queue) Release() {
	q.mu.Lock()
	q.releaseLocked()
	q.mu.Unlock()
}

func (q *Queue) releaseLocked() {
	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters[0] = nil
		q.waiters = q.waiters[1:]
		q.resetWaitersIfEmpty()
		w.state = waiterGranted
		close(w.ready)
		return
	}
	if q.active > 0 {
		q.active--
	}
}

func (q *Queue) Stats() (active, queued int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.active, len(q.waiters)
}
