package batch

import "sync"

// ThreadSafe is a marker interface for collectors that handle their own
// synchronization. Implement this for custom thread-safe collectors to
// prevent Safe() from adding unnecessary mutex wrapping.
type ThreadSafe interface {
	IsThreadSafe()
}

// Safe wraps a collector with mutex synchronization for concurrent access.
// Returns the collector unchanged if it already implements ThreadSafe.
//
// Use Safe when sharing a collector across multiple goroutines:
//
//	c := batch.Safe(batch.Simple[Event](100))
//
// Safe is idempotent - calling Safe on an already-safe collector returns
// it unchanged:
//
//	c := batch.Safe(batch.Simple[Event](100))
//	c = batch.Safe(c)  // No double-wrapping
func Safe[T any](c Collector[T]) Collector[T] {
	if _, ok := c.(ThreadSafe); ok {
		return c
	}
	return &safeCollector[T]{c: c}
}

type safeCollector[T any] struct {
	mu sync.Mutex
	c  Collector[T]
}

func (s *safeCollector[T]) Add(item T) Batches[T] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c.Add(item)
}

func (s *safeCollector[T]) Flush() Batches[T] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c.Flush()
}

func (s *safeCollector[T]) IsThreadSafe() {}

var _ Collector[struct{}] = (*safeCollector[struct{}])(nil)

var _ ThreadSafe = (*safeCollector[struct{}])(nil)
