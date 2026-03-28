package batch

type dedupeCollector[T any, K comparable] struct {
	items      map[K]T
	order      []K // preserve insertion order for deterministic output
	keyFn      func(T) K
	maxEntries int
}

// Dedupe creates a Collector that keeps only the latest record per key.
// When multiple items with the same key are added, only the most recent
// is retained. The batch is flushed when the number of unique keys reaches
// the specified size.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Dedupe[T any, K comparable](size int, keyFn func(T) K) Collector[T] {
	if size <= 0 {
		size = DefaultMaxEntries
	}
	return &dedupeCollector[T, K]{
		items:      make(map[K]T),
		order:      make([]K, 0, size),
		keyFn:      keyFn,
		maxEntries: size,
	}
}

func (c *dedupeCollector[T, K]) Add(item T) Batches[T] {
	key := c.keyFn(item)

	if _, exists := c.items[key]; !exists {
		c.order = append(c.order, key)
	}
	c.items[key] = item

	if len(c.items) >= c.maxEntries {
		return Batches[T]{c.flush()}
	}

	return nil
}

func (c *dedupeCollector[T, K]) flush() Batch[T] {
	batch := make(Batch[T], 0, len(c.order))
	for _, key := range c.order {
		batch = append(batch, c.items[key])
	}

	c.items = make(map[K]T)
	c.order = c.order[:0]

	return batch
}

func (c *dedupeCollector[T, K]) Flush() Batches[T] {
	if len(c.items) == 0 {
		return nil
	}
	return Batches[T]{c.flush()}
}
