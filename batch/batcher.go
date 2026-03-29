package batch

const (
	DefaultMaxBytes   = -1 // -1 signals to ignore size in calculations.
	DefaultMaxEntries = 10
)

// Helper max values for various services.
const (
	MaxEntriesSQS     = 10
	MaxBytesSQS       = 256 * 1024 // 256K = 262144
	MaxEntriesSNS     = 10
	MaxBytesSNS       = 256 * 1024 // 256K = 262144
	MaxEntriesKinesis = 500
	MaxBytesKinesis   = 5 * 1024 * 1024 // 5MB = 5242880
	MaxEntriesEB      = 10
)

// SizeFunc calculates the byte size of an item for size-based batching.
type SizeFunc[T any] func(T) int
