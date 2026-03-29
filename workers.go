package etl

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// failureSignal coordinates graceful shutdown across goroutines.
// When any goroutine calls fail(), all goroutines should stop processing new work
// and drain their channels.
type failureSignal struct {
	failed atomic.Bool
	err    error
	once   sync.Once
}

// fail records an error and signals all workers to stop.
// Only the first call to fail() sets the error; subsequent calls are no-ops.
func (f *failureSignal) fail(err error) {
	f.once.Do(func() {
		f.err = err
		f.failed.Store(true)
	})
}

// shouldStop returns true if fail() has been called.
func (f *failureSignal) shouldStop() bool {
	return f.failed.Load()
}

// dispatch sends item to channel, returning true if context was cancelled.
// This allows breaking out of loops without labels when the context is done.
func dispatch[T any](ctx context.Context, ch chan<- T, item T) bool {
	select {
	case ch <- item:
		return false
	case <-ctx.Done():
		return true
	}
}

// waitWithTimeout waits for a WaitGroup with an optional timeout.
//   - timeout == 0: wait indefinitely (default)
//   - timeout > 0: wait up to the specified duration
//
// Returns ErrDrainTimeout if the timeout is exceeded.
// Negative timeout should be rejected by config validation.
func waitWithTimeout(wg *sync.WaitGroup, timeout time.Duration) error {
	if timeout == 0 {
		wg.Wait()
		return nil
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return ErrDrainTimeout
	}
}

// drainContext creates a context for graceful shutdown operations.
// When the parent context is cancelled, this provides a fresh context
// with the drain timeout for final operations like checkpoint saves.
//
//   - drainTimeout == 0: returns context.Background() (wait indefinitely)
//   - drainTimeout > 0: returns context with timeout
//
// The cancel func should be deferred by the caller.
func drainContext(drainTimeout time.Duration) (context.Context, context.CancelFunc) {
	if drainTimeout == 0 {
		return context.Background(), func() {}
	}
	return context.WithTimeout(context.Background(), drainTimeout)
}
