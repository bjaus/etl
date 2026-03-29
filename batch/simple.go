package batch

import "slices"

var _ Collector[struct{}] = (*simpleCollector[struct{}])(nil)

type simpleCollector[T any] struct {
	items      []T
	maxEntries int
}

// Simple creates a Collector that batches items by count.
// When the batch reaches the specified size, Add returns the batch.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Simple[T any](size int) Collector[T] {
	if size <= 0 {
		size = DefaultMaxEntries
	}
	return newSimpleCollector[T](size)
}

func newSimpleCollector[T any](size int) *simpleCollector[T] {
	return &simpleCollector[T]{
		items:      make([]T, 0, size),
		maxEntries: size,
	}
}

func (c *simpleCollector[T]) Add(item T) Batches[T] {
	c.items = append(c.items, item)

	if len(c.items) >= c.maxEntries {
		batch := slices.Clone(c.items)
		c.items = c.items[:0]
		return Batches[T]{batch}
	}

	return nil
}

func (c *simpleCollector[T]) Flush() Batches[T] {
	if len(c.items) == 0 {
		return nil
	}

	batch := slices.Clone(c.items)
	c.items = c.items[:0]
	return Batches[T]{batch}
}
