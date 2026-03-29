package batch

type coalescingCollector[T any, K comparable] struct {
	items      map[K]T
	order      []K // preserve insertion order for deterministic output
	keyFn      func(T) K
	mergeFn    func(T, T) T
	maxEntries int
}

// Coalescing creates a Collector that merges records with the same key.
// When items with the same key are added, they are combined using mergeFn.
// The batch is flushed when the number of unique keys reaches the specified size.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Coalescing[T any, K comparable](size int, keyFn func(T) K, mergeFn func(T, T) T) Collector[T] {
	if size <= 0 {
		size = DefaultMaxEntries
	}
	return &coalescingCollector[T, K]{
		items:      make(map[K]T),
		order:      make([]K, 0, size),
		keyFn:      keyFn,
		mergeFn:    mergeFn,
		maxEntries: size,
	}
}

func (c *coalescingCollector[T, K]) Add(item T) Batches[T] {
	key := c.keyFn(item)

	if existing, exists := c.items[key]; exists {
		c.items[key] = c.mergeFn(existing, item)
	} else {
		c.order = append(c.order, key)
		c.items[key] = item
	}

	if len(c.items) >= c.maxEntries {
		return Batches[T]{c.flush()}
	}

	return nil
}

func (c *coalescingCollector[T, K]) flush() Batch[T] {
	batch := make(Batch[T], 0, len(c.order))
	for _, key := range c.order {
		batch = append(batch, c.items[key])
	}

	c.items = make(map[K]T)
	c.order = c.order[:0]

	return batch
}

func (c *coalescingCollector[T, K]) Flush() Batches[T] {
	if len(c.items) == 0 {
		return nil
	}
	return Batches[T]{c.flush()}
}
