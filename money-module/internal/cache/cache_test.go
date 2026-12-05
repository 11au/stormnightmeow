package cache

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGetOrLoadCachesValues(t *testing.T) {
	m := New[string, int](10)
	loads := 0
	fn := func() (int, error) { loads++; return 42, nil }

	for i := 0; i < 3; i++ {
		v, err := m.GetOrLoad("a", fn)
		if err != nil || v != 42 {
			t.Fatalf("got %d, %v", v, err)
		}
	}
	if loads != 1 {
		t.Fatalf("expected 1 load, got %d", loads)
	}
}

func TestErrorsAreNotCached(t *testing.T) {
	m := New[string, int](10)
	boom := errors.New("not found")
	if _, err := m.GetOrLoad("a", func() (int, error) { return 0, boom }); !errors.Is(err, boom) {
		t.Fatalf("expected error, got %v", err)
	}
	if _, ok := m.Get("a"); ok {
		t.Fatal("error result must not be cached")
	}
	if v, err := m.GetOrLoad("a", func() (int, error) { return 7, nil }); err != nil || v != 7 {
		t.Fatalf("retry after error: %d, %v", v, err)
	}
}

func TestConcurrentMissesShareOneLoad(t *testing.T) {
	m := New[string, int](10)
	var loads atomic.Int32
	release := make(chan struct{})
	fn := func() (int, error) {
		loads.Add(1)
		<-release
		return 1, nil
	}

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if v, err := m.GetOrLoad("k", fn); err != nil || v != 1 {
				t.Errorf("got %d, %v", v, err)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond) // let the goroutines pile up on the miss
	close(release)
	wg.Wait()

	if n := loads.Load(); n != 1 {
		t.Fatalf("expected 1 load for 50 concurrent misses, got %d", n)
	}
}

func TestWriteDuringLoadIsNotOverwritten(t *testing.T) {
	m := New[string, string](10)
	loading := make(chan struct{})
	release := make(chan struct{})

	done := make(chan string)
	go func() {
		v, _ := m.GetOrLoad("acct", func() (string, error) {
			close(loading)
			<-release
			return "active (read before archive)", nil
		})
		done <- v
	}()

	<-loading
	m.Set("acct", "archived") // write-through lands while the old read is in flight
	close(release)
	<-done

	if v, _ := m.Get("acct"); v != "archived" {
		t.Fatalf("stale load overwrote a newer write: %q", v)
	}
}

func TestDeleteDuringLoadPreventsCaching(t *testing.T) {
	m := New[string, int](10)
	loading := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_, _ = m.GetOrLoad("k", func() (int, error) {
			close(loading)
			<-release
			return 1, nil
		})
	}()
	<-loading
	m.Delete("k")
	close(release)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		m.mu.RLock()
		pending := len(m.loads)
		m.mu.RUnlock()
		if pending == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if _, ok := m.Get("k"); ok {
		t.Fatal("value loaded before a delete must not be cached")
	}
}

func TestUpdateOnlyTouchesCachedKeys(t *testing.T) {
	m := New[string, int](10)
	m.Update("missing", func(v int) int { return v + 1 })
	if _, ok := m.Get("missing"); ok {
		t.Fatal("Update must not create entries")
	}
	m.Set("k", 1)
	m.Update("k", func(v int) int { return v + 1 })
	if v, _ := m.Get("k"); v != 2 {
		t.Fatalf("Update result = %d", v)
	}
}

func TestBoundedSize(t *testing.T) {
	m := New[int, int](3)
	for i := 0; i < 10; i++ {
		m.Set(i, i)
	}
	if m.Len() != 3 {
		t.Fatalf("Len = %d, want 3", m.Len())
	}
	m.Set(9, 99) // replacing an existing key must not evict
	if v, ok := m.Get(9); !ok || v != 99 || m.Len() != 3 {
		t.Fatalf("replace: %d %v len=%d", v, ok, m.Len())
	}
}

func TestPanickingLoadReleasesWaiters(t *testing.T) {
	m := New[string, int](10)
	started := make(chan struct{})
	release := make(chan struct{})
	waiterErr := make(chan error)
	go func() {
		defer func() { _ = recover() }()
		_, _ = m.GetOrLoad("k", func() (int, error) {
			close(started)
			<-release
			panic("boom")
		})
	}()
	<-started
	go func() {
		_, err := m.GetOrLoad("k", func() (int, error) { return 0, nil })
		waiterErr <- err
	}()
	time.Sleep(10 * time.Millisecond) // waiter joins the in-flight load
	close(release)
	if err := <-waiterErr; !errors.Is(err, ErrLoadPanicked) {
		t.Fatalf("waiter got %v, want ErrLoadPanicked", err)
	}
	if v, err := m.GetOrLoad("k", func() (int, error) { return 5, nil }); err != nil || v != 5 {
		t.Fatalf("cache unusable after panic: %d, %v", v, err)
	}
}
