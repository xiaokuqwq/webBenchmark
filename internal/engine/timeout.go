package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maintell/webBenchmark/internal/stats"
)

var (
	guardEpoch  = time.Now()
	reasonCache sync.Map // map[time.Duration]error
)

func idleReason(d time.Duration) error {
	if v, ok := reasonCache.Load(d); ok {
		return v.(error)
	}
	err := fmt.Errorf("%w: no data for %s (raise -t for slow targets)", stats.ErrIdleTimeout, d)
	reasonCache.Store(d, err)
	return err
}

func monoNow() int64 {
	return int64(time.Since(guardEpoch))
}

// idleGuard enforces a per-request idle timeout without touching the runtime
// timer heap on every Read(): touch() is a single atomic store (~2ns), and
// mu is only taken on timer fire / stop (never on touch).
type idleGuard struct {
	d         time.Duration
	lastTouch atomic.Int64

	mu      sync.Mutex
	stopped bool
	cancel  context.CancelCauseFunc
	timer   *time.Timer
}

// newIdleGuard returns a context with an idle watchdog; d <= 0 disables it.
func newIdleGuard(parent context.Context, d time.Duration) (context.Context, *idleGuard) {
	if d <= 0 {
		return parent, nil
	}
	ctx, cancel := context.WithCancelCause(parent)
	g := &idleGuard{d: d, cancel: cancel}
	g.lastTouch.Store(monoNow())

	reason := idleReason(d)
	var onFire func()
	onFire = func() {
		g.mu.Lock()
		if g.stopped {
			g.mu.Unlock()
			return
		}
		elapsed := time.Duration(monoNow() - g.lastTouch.Load())
		if rem := g.d - elapsed; rem > 0 {
			g.timer.Reset(rem)
			g.mu.Unlock()
			return
		}
		g.stopped = true
		c := g.cancel
		g.mu.Unlock()
		c(reason)
	}
	g.mu.Lock()
	g.timer = time.AfterFunc(d, onFire)
	g.mu.Unlock()
	return ctx, g
}

// touch records data arrival with a single atomic store (zero locks, zero timer mutations).
func (g *idleGuard) touch() {
	if g == nil {
		return
	}
	g.lastTouch.Store(monoNow())
}

// stop releases the timer and cancels the request context cleanly.
func (g *idleGuard) stop() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return
	}
	g.stopped = true
	t := g.timer
	c := g.cancel
	g.mu.Unlock()

	if t != nil {
		t.Stop()
	}
	if c != nil {
		c(nil)
	}
}
