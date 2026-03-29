package batch

type priorityCollector[T any] struct {
	queues     map[int]*simpleCollector[T]
	priorityFn func(T) int
	sizes      map[int]int
	defaultSz  int
}

// Priority creates a Collector with separate queues per priority level.
// Items are assigned to queues based on priorityFn(item). Each priority
// level can have a different batch size threshold defined in sizes.
// Priority levels not in sizes use the defaultSize.
//
// Not thread-safe. Use [Safe] wrapper for concurrent access.
func Priority[T any](priorityFn func(T) int, sizes map[int]int, defaultSize int) Collector[T] {
	if defaultSize <= 0 {
		defaultSize = DefaultMaxEntries
	}
	return &priorityCollector[T]{
		queues:     make(map[int]*simpleCollector[T]),
		priorityFn: priorityFn,
		sizes:      sizes,
		defaultSz:  defaultSize,
	}
}

func (c *priorityCollector[T]) Add(item T) Batches[T] {
	priority := c.priorityFn(item)

	queue, ok := c.queues[priority]
	if !ok {
		size := c.defaultSz
		if s, exists := c.sizes[priority]; exists && s > 0 {
			size = s
		}
		queue = newSimpleCollector[T](size)
		c.queues[priority] = queue
	}

	return queue.Add(item)
}

func (c *priorityCollector[T]) Flush() Batches[T] {
	var batches Batches[T]

	for _, queue := range c.queues {
		if queueBatches := queue.Flush(); len(queueBatches) > 0 {
			batches = append(batches, queueBatches...)
		}
	}

	// Clear the map after iteration to avoid delete-during-range
	clear(c.queues)

	return batches
}
