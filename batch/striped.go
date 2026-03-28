package batch

import "sync"

type stripedCollector[T any] struct {
	stripes []stripe[T]
	hashFn  func(T) int
}

type stripe[T any] struct {
	mu sync.Mutex
	c  *simpleCollector[T]
}

// Striped creates a thread-safe Collector that distributes items across n buckets.
// Items are assigned to buckets using hashFn(item) % n. Each bucket maintains
// its own batch of the specified size and its own mutex, allowing concurrent
// access across different stripes without contention.
func Striped[T any](n, size int, hashFn func(T) int) Collector[T] {
	if n <= 0 {
		n = 1
	}
	if size <= 0 {
		size = DefaultMaxEntries
	}

	stripes := make([]stripe[T], n)
	for i := range n {
		stripes[i] = stripe[T]{c: newSimpleCollector[T](size)}
	}

	return &stripedCollector[T]{
		stripes: stripes,
		hashFn:  hashFn,
	}
}

func (c *stripedCollector[T]) Add(item T) Batches[T] {
	// Use unsigned arithmetic to safely handle negative hash values including math.MinInt
	idx := int(uint(c.hashFn(item)) % uint(len(c.stripes)))

	s := &c.stripes[idx]
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c.Add(item)
}

func (c *stripedCollector[T]) Flush() Batches[T] {
	var batches Batches[T]

	for i := range c.stripes {
		s := &c.stripes[i]
		s.mu.Lock()
		if stripeBatches := s.c.Flush(); len(stripeBatches) > 0 {
			batches = append(batches, stripeBatches...)
		}
		s.mu.Unlock()
	}

	return batches
}

func (c *stripedCollector[T]) IsThreadSafe() {}

var (
	_ Collector[struct{}] = (*stripedCollector[struct{}])(nil)
	_ ThreadSafe          = (*stripedCollector[struct{}])(nil)
)
