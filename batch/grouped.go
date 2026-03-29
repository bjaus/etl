package batch

type groupedCollector[T any, K comparable] struct {
	groups     map[K]*simpleCollector[T]
	keyFn      func(T) K
	maxEntries int
}

// Grouped creates a Collector that batches items by key.
// Items are grouped by the key returned by keyFn, and each group
// maintains its own batch. When a group's batch reaches the specified
// size, that batch is returned.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Grouped[T any, K comparable](size int, keyFn func(T) K) Collector[T] {
	if size <= 0 {
		size = DefaultMaxEntries
	}
	return &groupedCollector[T, K]{
		groups:     make(map[K]*simpleCollector[T]),
		keyFn:      keyFn,
		maxEntries: size,
	}
}

func (c *groupedCollector[T, K]) Add(item T) Batches[T] {
	key := c.keyFn(item)

	group, ok := c.groups[key]
	if !ok {
		group = newSimpleCollector[T](c.maxEntries)
		c.groups[key] = group
	}

	return group.Add(item)
}

func (c *groupedCollector[T, K]) Flush() Batches[T] {
	var batches Batches[T]

	for _, group := range c.groups {
		if groupBatches := group.Flush(); len(groupBatches) > 0 {
			batches = append(batches, groupBatches...)
		}
	}

	// Clear the map after iteration to avoid delete-during-range
	clear(c.groups)

	return batches
}
