package batch

import (
	"slices"
	"time"
)

type windowedCollector[T any] struct {
	windows  map[time.Time][]T
	window   time.Duration
	timeFn   func(T) time.Time
	lastSeen time.Time
}

// Windowed creates a Collector that groups items by time window.
// Items are assigned to windows based on their timestamp (from timeFn)
// truncated to the window duration. When an item arrives from a newer
// window, all older windows are flushed.
//
// Panics if window <= 0.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Windowed[T any](window time.Duration, timeFn func(T) time.Time) Collector[T] {
	if window <= 0 {
		panic("batch: window must be positive")
	}
	return &windowedCollector[T]{
		windows: make(map[time.Time][]T),
		window:  window,
		timeFn:  timeFn,
	}
}

func (c *windowedCollector[T]) Add(item T) Batches[T] {
	ts := c.timeFn(item)
	windowStart := ts.Truncate(c.window)

	c.windows[windowStart] = append(c.windows[windowStart], item)

	// if we've moved to a new window, flush older windows
	if windowStart.After(c.lastSeen) {
		c.lastSeen = windowStart
		return c.flushBefore(windowStart)
	}

	return nil
}

func (c *windowedCollector[T]) flushBefore(cutoff time.Time) Batches[T] {
	// Collect eligible windows and sort for deterministic ordering
	var keys []time.Time
	for windowStart, items := range c.windows {
		if windowStart.Before(cutoff) && len(items) > 0 {
			keys = append(keys, windowStart)
		}
	}

	if len(keys) == 0 {
		return nil
	}

	slices.SortFunc(keys, func(a, b time.Time) int { return a.Compare(b) })

	batches := make(Batches[T], 0, len(keys))
	for _, windowStart := range keys {
		batches = append(batches, slices.Clone(c.windows[windowStart]))
		delete(c.windows, windowStart)
	}

	return batches
}

func (c *windowedCollector[T]) Flush() Batches[T] {
	if len(c.windows) == 0 {
		return nil
	}

	// Collect windows and sort for deterministic ordering
	keys := make([]time.Time, 0, len(c.windows))
	for windowStart := range c.windows {
		keys = append(keys, windowStart)
	}

	slices.SortFunc(keys, func(a, b time.Time) int { return a.Compare(b) })

	batches := make(Batches[T], 0, len(keys))
	for _, windowStart := range keys {
		items := c.windows[windowStart]
		if len(items) > 0 {
			batches = append(batches, slices.Clone(items))
		}
		delete(c.windows, windowStart)
	}

	return batches
}
