# Batching Deep Dive

`github.com/bjaus/etl/batch`

## How Batching Works in the Pipeline

Records flow through the pipeline: Extract --> Filter --> Transform --> **Batch** --> Load.

The batch collector sits between transform and load workers. Each call to `Add` may return zero or more ready batches. When extraction completes, `Flush` drains remaining items. If `WithBatchTimeout` is configured, partial batches are flushed periodically.

## Simple: Count-Based

The most common collector. Accumulates items and flushes when count reaches the threshold.

```go
// Pipeline option:
etl.WithBatchSize(500)

// Or explicitly:
etl.WithBatchCollector(batch.Simple[Record](500))
```

Use when you need fixed-size batches for bulk inserts or API calls.

## Sized: Byte-Based

Flushes when the next item would exceed the byte limit. Useful for APIs with payload size limits.

```go
// Pipeline option:
etl.WithBatchBytes[Record](256*1024, func(r Record) int {
    data, _ := json.Marshal(r)
    return len(data)
})

// SQS example with both size and count limits:
c := batch.New[Record](
    batch.WithCollectorMaxBytes[Record](batch.MaxBytesSQS, sizer),
    batch.WithCollectorMaxEntries[Record](batch.MaxEntriesSQS),
)
etl.WithBatchCollector(c)
```

## Grouped: Key-Based

Maintains separate batches per key. Each group flushes independently when its count reaches the threshold. On `Flush`, all groups are returned as separate batches.

```go
// Pipeline option:
etl.WithBatchGrouping[Event, string](100, func(e Event) string {
    return e.Region
})

// Explicit:
c := batch.Grouped[Event, string](100, func(e Event) string {
    return e.Region
})
```

Use when downstream systems need records grouped by a key (e.g., per-tenant inserts, per-region API calls).

## Striped: Hash-Based Distribution

Distributes items across N fixed buckets using a hash function. Each bucket has its own mutex, making it inherently thread-safe without a `Safe` wrapper.

```go
c := batch.Striped[Record](8, 100, func(r Record) int {
    return int(r.UserID)
})

etl.Scan[Record, Record](job,
    etl.WithBatchCollector(c),
    etl.WithTransformWorkers(8),
)
```

Designed for high-throughput pipelines with multiple transform workers. Each worker hashes to a stripe, minimizing lock contention compared to a single mutex.

## Windowed: Time-Based

Groups items by time window based on a timestamp extracted from each item. When an item from a newer window arrives, all older windows are flushed.

```go
c := batch.Windowed[Event](time.Minute, func(e Event) time.Time {
    return e.Timestamp
})
```

Use for time-series data where you want to process complete time windows before moving on.

**Note:** This batches by record timestamps, not wall clock time. For wall-clock periodic flushing, use `WithBatchTimeout`.

## Dedupe: Latest-Wins

Keeps only the most recent record per key. When a duplicate key arrives, the old record is replaced. Flushes when the count of unique keys reaches the threshold.

```go
c := batch.Dedupe[Record, string](500, func(r Record) string {
    return r.ID
})
```

Use when processing event streams where only the latest state matters (e.g., user profile updates, status changes).

## Coalescing: Merge-on-Key

Like Dedupe but instead of replacing, merges records with the same key using a custom function.

```go
c := batch.Coalescing[Payment, string](100,
    func(p Payment) string { return p.UserID },
    func(existing, incoming Payment) Payment {
        existing.Amount += incoming.Amount
        existing.Count++
        return existing
    },
)
```

Use for aggregation scenarios: summing payments, combining metrics, merging partial updates.

## Priority: Per-Level Queues

Separate batch queues per priority level. Each level can have a different batch size.

```go
c := batch.Priority[Event](
    func(e Event) int { return e.Priority },
    map[int]int{
        0: 1,    // critical: send immediately (batch of 1)
        1: 10,   // high: small batches
        2: 100,  // normal: larger batches
    },
    50, // default for unlisted priorities
)
```

Use when different priority levels need different batching behavior. High-priority items get processed in smaller, more frequent batches.

## Sorted: Ordered Batches

Accumulates items up to the batch size, then sorts them before returning.

```go
c := batch.Sorted[Record](100, func(a, b Record) int {
    return cmp.Compare(a.Timestamp, b.Timestamp)
})
```

Use when the load target requires ordered input (e.g., time-series databases, ordered file output).

## Thread Safety

### Single worker (default)

No thread safety needed. All collectors work as-is.

### Multiple workers with shared collector

Use `WithBatchCollector` -- the pipeline wraps with `Safe()` automatically:

```go
etl.WithBatchCollector(batch.Simple[Record](500))
etl.WithTransformWorkers(4)
// Pipeline calls batch.Safe() automatically
```

### Multiple workers with Striped

Already thread-safe, no wrapping needed:

```go
etl.WithBatchCollector(batch.Striped[Record](4, 500, hashFn))
etl.WithTransformWorkers(4)
// Striped implements ThreadSafe, Safe() is a no-op
```

### Multiple workers with per-worker collectors

Maximum performance -- each worker gets its own collector, no synchronization:

```go
etl.WithBatchCollectorFactory(func() batch.Collector[Record] {
    return batch.Simple[Record](500)
})
etl.WithTransformWorkers(4)
```

## Combining with Pipeline Options

```go
p := etl.Scan[Record, Record](job,
    etl.WithBatchSize(500),          // Simple collector
    etl.WithBatchTimeout(5*time.Second), // Flush partial batches
    etl.WithTransformWorkers(4),
    etl.WithLoadWorkers(2),
)
```

`WithBatchTimeout` works with any collector. The pipeline sends periodic flush signals to transform workers, which call `Flush()` on their collectors.
