// Package cache provides a bounded, concurrency-safe, in-process cache for a
// write-through layer in front of a database that stays the source of
// truth.
//
// Callers write to the database first and then update the cache (Set,
// Update or Delete). Reads go through GetOrLoad, which serves hits from
// memory and coalesces concurrent misses for the same key into a single
// load. If a write to a key lands while a load for that key is in flight,
// the loaded value is returned to its callers but not stored, so a stale
// read can never overwrite fresher data.
//
// Nothing is persisted: after a restart the cache refills from the database.
package cache

import (
	"context"
	"errors"
	"sync"
	"time"
)

// DefaultLoadTimeout bounds a detached singleflight load so a hung backend
// cannot pin a loader goroutine forever.
const DefaultLoadTimeout = 5 * time.Second

// ErrLoadPanicked is returned to callers that were waiting on a load whose
// function panicked.
var ErrLoadPanicked = errors.New("cache: load panicked")

// Map caches values of type V by key K.
type Map[K comparable, V any] struct {
	mu         sync.RWMutex
	entries    map[K]V
	loads      map[K]*load[V]
	maxEntries int
}

type load[V any] struct {
	done  chan struct{}
	val   V
	err   error
	stale bool // a write to the key happened while loading
}

// New returns a cache holding at most maxEntries values. When full, adding
// a new key evicts an arbitrary existing one; that only costs a future
// miss, never correctness.
func New[K comparable, V any](maxEntries int) *Map[K, V] {
	if maxEntries < 1 {
		maxEntries = 1
	}
	return &Map[K, V]{
		entries:    make(map[K]V),
		loads:      make(map[K]*load[V]),
		maxEntries: maxEntries,
	}
}

// Get returns the cached value for key, if present.
func (m *Map[K, V]) Get(key K) (V, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.entries[key]
	return v, ok
}

// Len reports the number of cached values.
func (m *Map[K, V]) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

// GetOrLoad returns the cached value or calls fn to load it. Concurrent
// callers missing on the same key share one call to fn. Errors are returned
// to every waiting caller and are never cached.
func (m *Map[K, V]) GetOrLoad(key K, fn func() (V, error)) (V, error) {
	if v, ok := m.Get(key); ok {
		return v, nil
	}

	m.mu.Lock()
	if v, ok := m.entries[key]; ok {
		m.mu.Unlock()
		return v, nil
	}
	if inFlight, ok := m.loads[key]; ok {
		m.mu.Unlock()
		<-inFlight.done
		return inFlight.val, inFlight.err
	}
	l := &load[V]{done: make(chan struct{})}
	m.loads[key] = l
	m.mu.Unlock()

	completed := false
	defer func() {
		m.mu.Lock()
		delete(m.loads, key)
		if !completed {
			l.err = ErrLoadPanicked
		}
		if completed && l.err == nil && !l.stale {
			m.store(key, l.val)
		}
		m.mu.Unlock()
		close(l.done) // also releases waiters if fn panicked
	}()
	l.val, l.err = fn()
	completed = true
	return l.val, l.err
}

// GetOrLoadContext returns the cached value or runs fn to load it. Concurrent
// misses for the same key share one call to fn. The shared load runs with a
// detached, bounded context so one caller's tight deadline or cancellation
// never fails other waiters, while each caller stops waiting as soon as its
// own ctx is done.
func (m *Map[K, V]) GetOrLoadContext(
	ctx context.Context,
	key K,
	fn func(context.Context) (V, error),
) (V, error) {
	if v, ok := m.Get(key); ok {
		return v, nil
	}
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, err
	}

	m.mu.Lock()
	if v, ok := m.entries[key]; ok {
		m.mu.Unlock()
		return v, nil
	}
	if inFlight, ok := m.loads[key]; ok {
		m.mu.Unlock()
		select {
		case <-inFlight.done:
			return inFlight.val, inFlight.err
		case <-ctx.Done():
			var zero V
			return zero, ctx.Err()
		}
	}
	l := &load[V]{done: make(chan struct{})}
	m.loads[key] = l
	m.mu.Unlock()

	go func() {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), DefaultLoadTimeout)
		defer cancel()

		completed := false
		defer func() {
			if r := recover(); r != nil {
				l.err = ErrLoadPanicked
			}
			m.mu.Lock()
			delete(m.loads, key)
			if completed && l.err == nil && !l.stale {
				m.store(key, l.val)
			}
			m.mu.Unlock()
			close(l.done)
		}()
		l.val, l.err = fn(loadCtx)
		completed = true
	}()

	select {
	case <-l.done:
		return l.val, l.err
	case <-ctx.Done():
		var zero V
		return zero, ctx.Err()
	}
}

// Set stores value for key after a successful database write.
func (m *Map[K, V]) Set(key K, value V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markStale(key)
	m.store(key, value)
}

// Update replaces the cached value for key with fn(current) if the key is
// cached; otherwise it does nothing and the next read loads from the
// database.
func (m *Map[K, V]) Update(key K, fn func(V) V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markStale(key)
	if current, ok := m.entries[key]; ok {
		m.entries[key] = fn(current)
	}
}

// Delete drops key so the next read loads it from the database.
func (m *Map[K, V]) Delete(key K) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markStale(key)
	delete(m.entries, key)
}

// markStale stops an in-flight load of key from caching its (older) result.
// Callers hold m.mu.
func (m *Map[K, V]) markStale(key K) {
	if l, ok := m.loads[key]; ok {
		l.stale = true
	}
}

// store inserts or replaces key, evicting another entry when full.
// Callers hold m.mu.
func (m *Map[K, V]) store(key K, value V) {
	if _, exists := m.entries[key]; !exists && len(m.entries) >= m.maxEntries {
		for victim := range m.entries {
			delete(m.entries, victim)
			break
		}
	}
	m.entries[key] = value
}
