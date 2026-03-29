package batch

// Batch is a slice of items ready to be processed.
type Batch[T any] []T

// Batches is a slice of batches, typically returned when multiple batches
// become ready at once (e.g., when flushing a grouped collector).
type Batches[T any] []Batch[T]

// Collector is a pull-based batching interface. Unlike Batcher, which pushes
// batches to a callback, Collector returns batches to the caller, giving them
// control over when and how batches are processed.
//
// Collector is stateless with respect to time — it only batches based on item
// count, size, or grouping. Time-based flushing should be handled externally.
type Collector[T any] interface {
	// Add adds an item to the collector and returns any batches that are ready.
	// Most calls return an empty slice; a batch is returned when a threshold
	// (count, size, or group limit) is reached.
	Add(item T) Batches[T]

	// Flush returns all remaining items as batches and resets the collector.
	// For simple collectors this returns at most one batch; for grouped
	// collectors this may return multiple batches (one per group).
	Flush() Batches[T]
}

// collectorConfig holds configuration for collector implementations.
type collectorConfig[T any] struct {
	maxEntries int
	maxBytes   int
	sizer      SizeFunc[T]
}

// CollectorOption configures a collector.
type CollectorOption[T any] func(*collectorConfig[T])

// New creates a Collector with the given options. If no options are provided,
// it defaults to a simple collector with DefaultMaxEntries.
func New[T any](opts ...CollectorOption[T]) Collector[T] {
	cfg := collectorConfig[T]{
		maxEntries: DefaultMaxEntries,
		maxBytes:   DefaultMaxBytes,
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	// if size-based batching is configured, use sized collector
	if cfg.maxBytes > 0 && cfg.sizer != nil {
		return newSizedCollector(cfg.maxBytes, cfg.sizer, cfg.maxEntries)
	}

	return newSimpleCollector[T](cfg.maxEntries)
}

// WithCollectorMaxEntries sets the maximum number of entries per batch.
func WithCollectorMaxEntries[T any](n int) CollectorOption[T] {
	return func(cfg *collectorConfig[T]) {
		if n > 0 {
			cfg.maxEntries = n
		}
	}
}

// WithCollectorMaxBytes sets the maximum byte size per batch and the function
// to calculate item size.
func WithCollectorMaxBytes[T any](maxBytes int, sizer SizeFunc[T]) CollectorOption[T] {
	return func(cfg *collectorConfig[T]) {
		cfg.maxBytes = maxBytes
		cfg.sizer = sizer
	}
}
