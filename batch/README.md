# batch

`github.com/bjaus/etl/batch`

Batching primitives for collecting items into batches based on count, size, grouping, or other criteria.

## Collector Interface

All collectors implement the pull-based `Collector[T]` interface:

```go
type Collector[T any] interface {
    Add(item T) Batches[T]   // Returns ready batches (usually nil until threshold)
    Flush() Batches[T]       // Returns all remaining items as batches
}
```

`Batch[T]` is `[]T`. `Batches[T]` is `[]Batch[T]`.

## Collectors

### Simple

Batches by item count.

```go
c := batch.Simple[Record](100)
```

### Sized

Batches by byte size. Flushes when adding an item would exceed `maxBytes`.

```go
c := batch.Sized[Record](256*1024, func(r Record) int {
    return len(r.Payload)
})
```

### Grouped

Maintains separate batches per key. Each group flushes independently when it reaches the size threshold.

```go
c := batch.Grouped[Event, string](50, func(e Event) string {
    return e.Region
})
```

### Striped

Distributes items across N fixed buckets using a hash function. Each bucket has its own mutex, making it inherently thread-safe. Designed for sharing across multiple transform workers.

```go
c := batch.Striped[Record](8, 100, func(r Record) int {
    return int(r.ID)
})
```

### Windowed

Groups items by time window. When an item from a newer window arrives, older windows are flushed.

```go
c := batch.Windowed[Event](time.Minute, func(e Event) time.Time {
    return e.Timestamp
})
```

### Dedupe

Keeps only the latest record per key. Flushes when unique key count reaches the size threshold.

```go
c := batch.Dedupe[Record, string](500, func(r Record) string {
    return r.ID
})
```

### Coalescing

Merges records with the same key using a merge function. Flushes when unique key count reaches the size threshold.

```go
c := batch.Coalescing[Payment, string](100,
    func(p Payment) string { return p.UserID },
    func(a, b Payment) Payment {
        a.Amount += b.Amount
        return a
    },
)
```

### Priority

Separate queues per priority level, each with its own batch size threshold.

```go
c := batch.Priority[Event](
    func(e Event) int { return e.Priority },
    map[int]int{
        0: 10,   // high priority: small batches
        1: 100,  // normal: larger batches
    },
    50, // default size for unlisted priorities
)
```

### Sorted

Sorts items within each batch before returning. Uses `slices.SortFunc` ordering.

```go
c := batch.Sorted[Record](100, func(a, b Record) int {
    return cmp.Compare(a.Timestamp, b.Timestamp)
})
```

## Thread Safety

Most collectors are **not** thread-safe. For concurrent access:

### Safe Wrapper

Wraps any collector with mutex synchronization. Idempotent (no double-wrapping).

```go
c := batch.Safe(batch.Simple[Record](100))
```

### ThreadSafe Marker

Custom collectors that handle their own synchronization should implement `ThreadSafe` to prevent `Safe()` from adding unnecessary wrapping:

```go
type ThreadSafe interface {
    IsThreadSafe()
}
```

`Striped` implements `ThreadSafe` automatically.

### Pipeline Behavior

When `WithTransformWorkers` > 1 and a shared collector is used (`WithBatchCollector`), the pipeline automatically wraps it with `Safe()` unless it implements `ThreadSafe`.

For maximum performance with multiple workers, use `WithBatchCollectorFactory` to give each worker its own collector, or use `Striped` which is designed for sharing.

## New Constructor

The `New` function creates a collector from options:

```go
c := batch.New[Record](
    batch.WithCollectorMaxEntries[Record](100),
)

c := batch.New[Record](
    batch.WithCollectorMaxBytes[Record](256*1024, sizer),
    batch.WithCollectorMaxEntries[Record](500),
)
```

## Service Limit Constants

Predefined limits for AWS services:

| Constant | Value | Service |
|----------|-------|---------|
| `MaxEntriesSQS` | 10 | SQS SendMessageBatch |
| `MaxBytesSQS` | 262,144 (256KB) | SQS message batch size |
| `MaxEntriesSNS` | 10 | SNS PublishBatch |
| `MaxBytesSNS` | 262,144 (256KB) | SNS message batch size |
| `MaxEntriesKinesis` | 500 | Kinesis PutRecords |
| `MaxBytesKinesis` | 5,242,880 (5MB) | Kinesis record batch size |
| `MaxEntriesEB` | 10 | EventBridge PutEvents |

Defaults: `DefaultMaxEntries = 10`, `DefaultMaxBytes = -1` (no size limit).
