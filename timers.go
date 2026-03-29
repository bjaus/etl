package etl

import (
	"context"
	"sync"
	"time"
)

// timerGroup manages all time-based pipeline features.
// Use startTimers to create a group, and call stop() when done.
type timerGroup struct {
	stopFns      []func()
	batchFlushCh <-chan struct{}
}

// stop stops all timers in the group. Safe to call multiple times.
func (g *timerGroup) stop() {
	for _, fn := range g.stopFns {
		fn()
	}
	g.stopFns = nil
}

// flushCh returns the batch timeout flush channel, or nil if not configured.
func (g *timerGroup) flushCh() <-chan struct{} {
	return g.batchFlushCh
}

// startTimers creates and starts all time-based features for a pipeline run.
// Returns a timerGroup that provides the flush channel and a stop function.
func startTimers(
	ctx context.Context,
	cfg *config,
	progressReporter ProgressReporter,
	stats *Stats,
) *timerGroup {
	g := &timerGroup{}

	// Report interval ticker
	if cfg.reportInterval > 0 && progressReporter != nil {
		g.stopFns = append(g.stopFns, startReportTicker(ctx, cfg.clock, cfg.reportInterval, progressReporter, stats))
	}

	// Batch timeout ticker
	if cfg.batchTimeout > 0 {
		ch, stop := startBatchTimeoutTicker(ctx, cfg.clock, cfg.batchTimeout)
		g.batchFlushCh = ch
		g.stopFns = append(g.stopFns, stop)
	}

	return g
}

// startReportTicker periodically calls the progress reporter.
// Returns a stop function that should be deferred.
func startReportTicker(
	ctx context.Context,
	clk clock,
	interval time.Duration,
	progressReporter ProgressReporter,
	stats *Stats,
) func() {
	if interval <= 0 || progressReporter == nil {
		return func() {}
	}

	t := clk.NewTicker(interval)
	done := make(chan struct{})

	go func() {
		for {
			select {
			case <-t.C():
				progressReporter.OnProgress(ctx, stats)
			case <-done:
				t.Stop()
				return
			case <-ctx.Done():
				t.Stop()
				return
			}
		}
	}()

	return func() { close(done) }
}

// startBatchTimeoutTicker sends a signal to flush collectors periodically.
// Workers select on the returned channel to know when to flush.
// Returns (flushCh, stopFunc). The stop function should be deferred.
func startBatchTimeoutTicker(
	ctx context.Context,
	clk clock,
	timeout time.Duration,
) (<-chan struct{}, func()) {
	if timeout <= 0 {
		return nil, func() {}
	}

	ch := make(chan struct{})
	t := clk.NewTicker(timeout)
	done := make(chan struct{})

	go func() {
		for {
			select {
			case <-t.C():
				// Non-blocking send - if workers are busy, skip this tick
				select {
				case ch <- struct{}{}:
				default:
				}
			case <-done:
				t.Stop()
				return
			case <-ctx.Done():
				t.Stop()
				return
			}
		}
	}()

	return ch, func() { close(done) }
}

// startCheckpointTicker periodically triggers checkpoint saves.
// The saveFn is called with the mutex held to coordinate with record-based checkpointing.
// Returns a stop function that should be deferred.
func startCheckpointTicker(
	ctx context.Context,
	clk clock,
	interval time.Duration,
	mu *sync.Mutex,
	shouldStop func() bool,
	saveFn func(),
) func() {
	if interval <= 0 {
		return func() {}
	}

	t := clk.NewTicker(interval)
	done := make(chan struct{})

	go func() {
		for {
			select {
			case <-t.C():
				if shouldStop() {
					continue
				}
				mu.Lock()
				saveFn()
				mu.Unlock()
			case <-done:
				t.Stop()
				return
			case <-ctx.Done():
				t.Stop()
				return
			}
		}
	}()

	return func() { close(done) }
}
