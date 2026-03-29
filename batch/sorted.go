package batch

import "slices"

type sortedCollector[T any] struct {
	items      []T
	lessFn     func(a, b T) int
	maxEntries int
}

// Sorted creates a Collector that sorts records within each batch.
// Items are accumulated until the batch size is reached, then sorted
// using the provided comparison function before being returned.
// The comparison function should return a negative number when a < b,
// zero when a == b, and a positive number when a > b.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Sorted[T any](size int, cmpFn func(a, b T) int) Collector[T] {
	if size <= 0 {
		size = DefaultMaxEntries
	}
	return &sortedCollector[T]{
		items:      make([]T, 0, size),
		lessFn:     cmpFn,
		maxEntries: size,
	}
}

func (c *sortedCollector[T]) Add(item T) Batches[T] {
	c.items = append(c.items, item)

	if len(c.items) >= c.maxEntries {
		return Batches[T]{c.flush()}
	}

	return nil
}

func (c *sortedCollector[T]) flush() Batch[T] {
	slices.SortFunc(c.items, c.lessFn)
	batch := slices.Clone(c.items)
	c.items = c.items[:0]
	return batch
}

func (c *sortedCollector[T]) Flush() Batches[T] {
	if len(c.items) == 0 {
		return nil
	}
	return Batches[T]{c.flush()}
}
