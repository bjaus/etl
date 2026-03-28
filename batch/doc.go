// Package batch provides batching primitives for collecting items into batches
// based on count, size, grouping, or other criteria.
//
// # Overview
//
// The package provides a [Collector] interface — a pull-based batching API
// where the caller controls when and how batches are processed.
//
// # Thread Safety
//
// Most collectors are NOT thread-safe by default. For concurrent access, either:
//
//   - Wrap with [Safe]: batch.Safe(batch.Simple[T](100))
//   - Use [Striped]: inherently thread-safe with per-stripe mutexes
//
// Custom thread-safe collectors can implement [ThreadSafe] to prevent
// unnecessary wrapping by [Safe].
//
// # Usage
//
// Collectors accumulate items and return batches when thresholds are reached.
// The caller is responsible for processing returned batches.
//
//	c := batch.Simple[Event](100)
//	for _, event := range events {
//	    for _, b := range c.Add(event) {
//	        publish(ctx, b)
//	    }
//	}
//	// Don't forget remaining items
//	for _, b := range c.Flush() {
//	    publish(ctx, b)
//	}
//
// # Available Collectors
//
//   - [Simple]: Batches by count only
//   - [Sized]: Batches by byte size (with optional count limit)
//   - [Grouped]: Maintains separate batches per key
//   - [Striped]: Distributes items across N fixed buckets (thread-safe)
//   - [Windowed]: Groups items by time window
//   - [Dedupe]: Keeps only the latest record per key
//   - [Coalescing]: Merges records with the same key
//   - [Priority]: Separate queues per priority level
//   - [Sorted]: Sorts items within each batch
//
// # Service Limits
//
// The package provides constants for common AWS service batch limits:
//
//	MaxEntriesSQS     = 10        // SQS SendMessageBatch
//	MaxBytesSQS       = 256 * 1024
//	MaxEntriesKinesis = 500       // Kinesis PutRecords
//	MaxBytesKinesis   = 5 * 1024 * 1024
package batch
