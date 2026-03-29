package batch

import "slices"

var _ Collector[struct{}] = (*sizedCollector[struct{}])(nil)

type sizedCollector[T any] struct {
	items       []T
	currentSize int
	maxEntries  int
	maxBytes    int
	sizer       SizeFunc[T]
}

// Sized creates a Collector that batches items by byte size.
// Items are accumulated until adding another would exceed maxBytes,
// at which point the current batch is returned.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Sized[T any](maxBytes int, sizer SizeFunc[T]) Collector[T] {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	return newSizedCollector(maxBytes, sizer, DefaultMaxEntries)
}

func newSizedCollector[T any](maxBytes int, sizer SizeFunc[T], maxEntries int) *sizedCollector[T] {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntries
	}
	return &sizedCollector[T]{
		items:      make([]T, 0, maxEntries),
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		sizer:      sizer,
	}
}

func (c *sizedCollector[T]) Add(item T) Batches[T] {
	itemSize := c.sizer(item)

	// if adding this item would exceed max bytes and we have items, flush first
	// maxBytes < 0 means no size limit
	if c.maxBytes > 0 && c.currentSize+itemSize > c.maxBytes && len(c.items) > 0 {
		batch := c.flush()
		c.items = append(c.items, item)
		c.currentSize = itemSize
		return Batches[T]{batch}
	}

	c.items = append(c.items, item)
	c.currentSize += itemSize

	if len(c.items) >= c.maxEntries {
		batch := c.flush()
		return Batches[T]{batch}
	}

	return nil
}

func (c *sizedCollector[T]) flush() Batch[T] {
	batch := slices.Clone(c.items)
	c.items = c.items[:0]
	c.currentSize = 0
	return batch
}

func (c *sizedCollector[T]) Flush() Batches[T] {
	if len(c.items) == 0 {
		return nil
	}
	return Batches[T]{c.flush()}
}
