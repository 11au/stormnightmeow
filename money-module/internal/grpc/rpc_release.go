package grpc

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"money-module/internal/admission"
)

type rpcReleaseBagKey struct{}

type releaseBagState uint8

const (
	// bagTapped: acquired in inTapHandle before processRPC starts; released by
	// context.AfterFunc if the stream aborts before stats.Begin (e.g., early
	// deadline abort, malformed method, unknown service/method).
	bagTapped releaseBagState = iota
	// bagRunning: processRPC has started (stats.Begin fired); AfterFunc is
	// stopped so client cancellation cannot release permits while server-side
	// handler work is still running.
	bagRunning
	// bagHandedOff: response was marshaled into a tracked mem.Buffer;
	// releaseBufferPool.Put releases permits on actual write completion or discard.
	bagHandedOff
	// bagReleased: every release has run exactly once.
	bagReleased
)

// rpcReleaseBag holds per-RPC cleanup (global in-flight permit, heavy-read
// queue permits) until the response bytes have been written to the
// transport, or until the server handler has finished without a response.
type rpcReleaseBag struct {
	mu        sync.Mutex
	state     releaseBagState
	stopAfter func() bool
	releases  []func()
}

func (b *rpcReleaseBag) setStopAfter(fn func() bool) {
	b.mu.Lock()
	if b.state != bagTapped {
		b.mu.Unlock()
		fn()
		return
	}
	b.stopAfter = fn
	b.mu.Unlock()
}

func (b *rpcReleaseBag) add(fn func()) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != bagTapped && b.state != bagRunning {
		return false
	}
	b.releases = append(b.releases, fn)
	return true
}

func (b *rpcReleaseBag) markRunning() {
	b.mu.Lock()
	if b.state != bagTapped {
		b.mu.Unlock()
		return
	}
	b.state = bagRunning
	stop := b.stopAfter
	b.stopAfter = nil
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func (b *rpcReleaseBag) markHandedOff() bool {
	b.mu.Lock()
	if b.state != bagTapped && b.state != bagRunning {
		b.mu.Unlock()
		return false
	}
	b.state = bagHandedOff
	stop := b.stopAfter
	b.stopAfter = nil
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
	return true
}

func (b *rpcReleaseBag) running() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == bagRunning
}

// releaseIfTapped runs the releases if the stream ended before the server
// started processing the RPC.
func (b *rpcReleaseBag) releaseIfTapped() {
	b.mu.Lock()
	if b.state != bagTapped {
		b.mu.Unlock()
		return
	}
	stop, releases := b.takeReleasesLocked()
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
	runReleases(releases)
}

// releaseIfNotHandedOff runs the releases unless the response buffer now
// owns them.
func (b *rpcReleaseBag) releaseIfNotHandedOff() {
	b.mu.Lock()
	if b.state != bagTapped && b.state != bagRunning {
		b.mu.Unlock()
		return
	}
	stop, releases := b.takeReleasesLocked()
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
	runReleases(releases)
}

func (b *rpcReleaseBag) release() {
	b.mu.Lock()
	if b.state == bagReleased {
		b.mu.Unlock()
		return
	}
	stop, releases := b.takeReleasesLocked()
	b.mu.Unlock()
	if stop != nil {
		stop()
	}
	runReleases(releases)
}

// takeReleasesLocked must be called with b.mu held. It transitions to
// bagReleased and returns stop/releases for the caller to run after unlock.
func (b *rpcReleaseBag) takeReleasesLocked() (stop func() bool, releases []func()) {
	b.state = bagReleased
	stop = b.stopAfter
	b.stopAfter = nil
	releases = b.releases
	b.releases = nil
	return stop, releases
}

func runReleases(releases []func()) {
	for i := len(releases) - 1; i >= 0; i-- {
		releases[i]()
	}
}

func releaseBagFrom(ctx context.Context) *rpcReleaseBag {
	bag, _ := ctx.Value(rpcReleaseBagKey{}).(*rpcReleaseBag)
	return bag
}

// deferToRPCEnd schedules fn to run once the RPC's response has been written
// or its stream has ended. It returns false when ctx carries no release bag
// (direct in-process handler calls) or the bag was already handed off or
// released; the caller must then run fn itself.
func deferToRPCEnd(ctx context.Context, fn func()) bool {
	bag := releaseBagFrom(ctx)
	if bag == nil {
		return false
	}
	return bag.add(fn)
}

// acquireReadSlot takes a permit from q and returns the func the handler must
// defer. Under ServerOptions the permit is held until the response is written
// and the returned func is a no-op.
func acquireReadSlot(ctx context.Context, q *admission.Queue) (func(), error) {
	if q == nil {
		return func() {}, nil
	}
	if err := q.Acquire(ctx); err != nil {
		return nil, toStatusError(err)
	}
	if deferToRPCEnd(ctx, q.Release) {
		return func() {}, nil
	}
	return q.Release, nil
}

// inTapHandle caps in-flight RPCs before the request body is read or
// decoded, and attaches the release bag to the stream context. The bag is
// released when the stream context ends only if the server never started
// processing the RPC; afterwards rpcLifecycleStatsHandler owns it.
func inTapHandle(maxInFlight int) tap.ServerInHandle {
	var sem chan struct{}
	if maxInFlight > 0 {
		sem = make(chan struct{}, maxInFlight)
	}
	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		if err := ctx.Err(); err != nil {
			return ctx, err
		}
		bag := &rpcReleaseBag{}
		if sem != nil {
			select {
			case sem <- struct{}{}:
				bag.add(func() { <-sem })
			default:
				return ctx, status.Error(codes.ResourceExhausted, "too many concurrent requests")
			}
		}
		bag.setStopAfter(context.AfterFunc(ctx, bag.releaseIfTapped))
		return context.WithValue(ctx, rpcReleaseBagKey{}, bag), nil
	}
}

// rpcLifecycleStatsHandler moves the release bag to bagRunning when the
// server starts processing an RPC, and releases it when the RPC ends unless
// the response buffer has taken ownership of it.
type rpcLifecycleStatsHandler struct{}

func (rpcLifecycleStatsHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (rpcLifecycleStatsHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (rpcLifecycleStatsHandler) HandleConn(context.Context, stats.ConnStats) {}

func (rpcLifecycleStatsHandler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	switch v := s.(type) {
	case *stats.Begin:
		if !v.IsClient() {
			if bag := releaseBagFrom(ctx); bag != nil {
				bag.markRunning()
			}
		}
	case *stats.End:
		if !v.IsClient() {
			if bag := releaseBagFrom(ctx); bag != nil {
				bag.releaseIfNotHandedOff()
			}
		}
	}
}
