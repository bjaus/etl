# ETL Pipeline

A flexible pipeline framework for moving and transforming data. While "ETL" traditionally means database-to-database work, this package handles any workflow where you need to:

- Pull data from somewhere (Extract)
- Optionally transform it
- Push it somewhere else (Load)

**Examples beyond databases:** sending emails, calling APIs, processing files, syncing caches, generating reports, publishing events, reindexing search engines, and more.

## Quick Start

Choose a job type based on your extraction pattern:

| Job Type   | Records       | Resume | Use Case                              |
| ---------- | ------------- | ------ | ------------------------------------- |
| `ScanJob`  | One at a time | No     | Database rows, file lines             |
| `FetchJob` | All at once   | No     | API calls, cached data                |
| `SeekJob`  | One at a time | Yes    | Large tables with `WHERE id > cursor` |
| `PageJob`  | In pages      | Yes    | Paginated APIs, cursor-based queries  |

```go
// ScanJob: Stream records one at a time
type UserSync struct {
    src, dst *sql.DB
}

func (j *UserSync) Scan(ctx context.Context) iter.Seq2[User, error] {
    return func(yield func(User, error) bool) {
        rows, _ := j.src.QueryContext(ctx, "SELECT id, name, email FROM users")
        defer rows.Close()
        for rows.Next() {
            var u User
            rows.Scan(&u.ID, &u.Name, &u.Email)
            if !yield(u, nil) { return }
        }
    }
}

func (j *UserSync) Load(ctx context.Context, batch []User) error {
    return j.dst.BulkUpsert(ctx, "users", batch)
}

// Run it
func main() {
    ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
    defer cancel()

    job := &UserSync{src: srcDB, dst: dstDB}
    if err := etl.Scan(job, etl.WithBatchSize(100)).Run(ctx); err != nil {
        log.Fatal(err)
    }
}
```

---

## Job Types

```mermaid
flowchart LR
    Q1{How do you<br/>get records?}
    Q1 -->|One at a time| Q2{Need to<br/>resume?}
    Q1 -->|In batches| Q3{Need to<br/>resume?}
    Q2 -->|No| Scan[ScanJob]
    Q2 -->|Yes| Seek[SeekJob]
    Q3 -->|No| Fetch[FetchJob]
    Q3 -->|Yes| Page[PageJob]
```

### ScanJob — Iterator without cursor

```go
type ScanJob[S, T any] interface {
    Scan(ctx context.Context) iter.Seq2[S, error]
    Load(ctx context.Context, batch []T) error
}

// Sync users between databases
type UserSync struct { src, dst *sql.DB }

func (j *UserSync) Scan(ctx context.Context) iter.Seq2[User, error] {
    // SELECT * FROM users
}

func (j *UserSync) Load(ctx context.Context, batch []User) error {
    return j.dst.BulkUpsert(ctx, "users", batch)
}

etl.Scan(job, etl.WithBatchSize(500)).Run(ctx)
```

### FetchJob — Single batch

```go
type FetchJob[S, T any] interface {
    Fetch(ctx context.Context) ([]S, error)
    Load(ctx context.Context, batch []T) error
}

// Fetch active settings from API
type SettingsSync struct { api *settings.Client; db *sql.DB }

func (j *SettingsSync) Fetch(ctx context.Context) ([]Setting, error) {
    return j.api.ListActive(ctx)
}

func (j *SettingsSync) Load(ctx context.Context, batch []Setting) error {
    return j.db.BulkUpsert(ctx, "settings", batch)
}

etl.Fetch(job, etl.WithBatchSize(100)).Run(ctx)
```

### SeekJob — Iterator with cursor (resumable)

```go
type SeekResult[S, C any] struct {
    Record S
    Cursor C
}

type SeekJob[S, T, C comparable] interface {
    Seek(ctx context.Context, cursor C) iter.Seq2[SeekResult[S, C], error]
    Load(ctx context.Context, batch []T) error
}

// Backfill audit log with resume capability
type AuditBackfill struct {
    db *sql.DB
}

func (j *AuditBackfill) Seek(ctx context.Context, cursor int64) iter.Seq2[etl.SeekResult[AuditEntry, int64], error] {
    return func(yield func(etl.SeekResult[AuditEntry, int64], error) bool) {
        rows, err := j.db.Query("SELECT id, action, user_id FROM audit_log WHERE id > $1 ORDER BY id", cursor)
        if err != nil {
            yield(etl.SeekResult[AuditEntry, int64]{}, err)
            return
        }
        defer rows.Close()

        for rows.Next() {
            var e AuditEntry
            rows.Scan(&e.ID, &e.Action, &e.UserID)

            res := etl.SeekResult[AuditEntry, int64]{Record: e, Cursor: e.ID}
            if !yield(res, nil) {
                return
            }
        }
    }
}

func (j *AuditBackfill) Load(ctx context.Context, batch []AuditEntry) error {
    // Insert into analytics table
}

etl.Seek(job,
    etl.WithBatchSize(500),
    etl.WithCheckpointer(checkpointer),
    etl.WithCheckpointEvery(5000),
).Run(ctx)
```

### PageJob — Paginated with cursor (resumable)

```go
type PageResult[S, C any] struct {
    Records []S
    Cursor  C
}

type PageJob[S, T, C comparable] interface {
    Page(ctx context.Context, cursor C) (PageResult[S, C], error)
    Load(ctx context.Context, batch []T) error
}

// Process paginated API
type APISync struct {
    api *external.Client
    db  *sql.DB
}

func (j *APISync) Page(ctx context.Context, cursor string) (etl.PageResult[Record, string], error) {
    resp, err := j.api.List(ctx, cursor, 100)
    if err != nil {
        return etl.PageResult[Record, string]{}, err
    }

    res := etl.PageResult[Record, string]{
        Records: resp.Records,
        Cursor:  resp.NextCursor,
    }
    return res, nil
}

func (j *APISync) Load(ctx context.Context, batch []Record) error {
    return j.db.BulkUpsert(ctx, "records", batch)
}

etl.Page(job,
    etl.WithBatchSize(100),
    etl.WithCheckpointer(checkpointer),
    etl.WithCheckpointEvery(10),
).Run(ctx)
```

---

## Transformation

When source and target types differ (`S != T`), implement `Transformer` or `Expander`:

### Transformer (1:1)

One input produces one output:

```go
type RecordIngestion struct { sourceID string }

func (j *RecordIngestion) Transform(ctx context.Context, raw RawRecord) (Record, error) {
    return Record{
        SourceID:    j.sourceID,
        ExternalID:  raw.ExternalID,
        Name:        strings.TrimSpace(raw.Name),
        Amount:      raw.Amount,
    }, nil
}
```

### Expander (1:N)

One input produces multiple outputs:

```go
type OrderSplitter struct {}

func (j *OrderSplitter) Expand(ctx context.Context, order Order) ([]LineItem, error) {
    items := make([]LineItem, 0, len(order.Items))
    for _, item := range order.Items {
        items = append(items, LineItem{
            OrderID:  order.ID,
            ItemID:   item.ID,
            Quantity: item.Qty,
            Total:    item.Price * float64(item.Qty),
        })
    }
    return items, nil
}
```

When `S == T`, no transformation is needed — records pass through unchanged.

---

## Filtering

Skip records before transformation:

```go
type NotificationJob struct { blockedDomains map[string]bool }

func (j *NotificationJob) Include(user User) bool {
    domain := strings.Split(user.Email, "@")[1]
    return user.OptIn &&
           user.Active &&
           !j.blockedDomains[domain]
}
```

---

## Batching

Control how records are grouped for loading:

```go
import "github.com/bjaus/etl/batch"

// Simple size-based batching
etl.Scan(job, etl.WithBatchSize(500)).Run(ctx)

// Group by key
etl.Scan(job,
    etl.WithBatchCollector(batch.Grouped[Payment, int64](500, func(p Payment) int64 {
        return p.UserID
    })),
).Run(ctx)

// Stripe across workers
etl.Scan(job,
    etl.WithBatchCollector(batch.Striped[Event](4, 500, func(e Event) int {
        return hash(e.PartitionKey)
    })),
    etl.WithLoadWorkers(4),
).Run(ctx)
```

See [docs/batching.md](docs/batching.md) for all built-in collectors.

---

## Error Handling

Handle errors per stage:

```go
type RecordIngestion struct { logger *slog.Logger }

func (j *RecordIngestion) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
    switch stage {
    case etl.StageExtract:
        j.logger.Warn("skipping malformed record", "error", err)
        return etl.ErrorModeSkip
    case etl.StageTransform:
        if errors.Is(err, ErrMissingField) {
            return etl.ErrorModeSkip
        }
        return etl.ErrorModeFail
    case etl.StageLoad:
        return etl.ErrorModeFail
    }
    return etl.ErrorModeFail
}
```

Or send to a dead letter queue:

```go
func (j *RecordIngestion) OnLoadError(ctx context.Context, batch []Record, err error) etl.ErrorMode {
    return etl.ErrorModeDeadLetter
}

func (j *RecordIngestion) DeadLetterLoad(ctx context.Context, batch []Record, err error) error {
    // Send to SQS, S3, database table, etc.
    return j.dlq.Send(ctx, batch, err)
}
```

See [docs/error-handling.md](docs/error-handling.md) for more patterns.

---

## Checkpointing

For long-running jobs that may be interrupted:

```go
type AuditBackfill struct { db *sql.DB; jobID string }

func (j *AuditBackfill) Seek(ctx context.Context, cursor int64) iter.Seq2[etl.SeekResult[AuditEntry, int64], error] {
    return func(yield func(etl.SeekResult[AuditEntry, int64], error) bool) {
        rows, _ := j.db.QueryContext(ctx, "SELECT id, action FROM audit_log WHERE id > $1 ORDER BY id", cursor)
        defer rows.Close()
        for rows.Next() {
            var e AuditEntry
            rows.Scan(&e.ID, &e.Action)

            res := etl.SeekResult[AuditEntry, int64]{Record: e, Cursor: e.ID}
            if !yield(res, nil) {
                return
            }
        }
    }
}

func (j *AuditBackfill) Load(ctx context.Context, batch []AuditEntry) error {
    // Insert into analytics table
}

// Run with checkpointing every 5000 records loaded
cp := NewDBCheckpointer[int64](db, "audit-backfill")
etl.Seek(job,
    etl.WithCheckpointer(cp),
    etl.WithCheckpointEvery(5000),
    etl.WithBatchSize(500),
).Run(ctx)
```

See [docs/checkpointing.md](docs/checkpointing.md) for example implementations.

---

## Resilience

Plug in any retry, rate limiting, or circuit breaker library:

```go
import "github.com/bjaus/etl/resilience"

// Rate limit API calls
limiter, _ := resilience.NewTokenBucketLimiter(100, 10)
etl.Scan(job,
    etl.WithExtractRateLimiter(limiter),
).Run(ctx)

// Retry with backoff
retrier := resilience.NewRetrier(
    resilience.WithMaxAttempts(5),
    resilience.WithInitialDelay(100*time.Millisecond),
)
etl.Scan(job,
    etl.WithLoadRetrier(retrier),
).Run(ctx)

// Circuit breaker for database
breaker := resilience.NewCircuitBreaker("db-load",
    resilience.WithBreakerThreshold(5),
)
etl.Scan(job,
    etl.WithLoadCircuitBreaker(breaker),
).Run(ctx)
```

See [docs/resilience.md](docs/resilience.md) for more patterns.

---

## Progress Reporting

Track progress during execution:

```go
type DataProcessor struct {
    logger *slog.Logger
}

func (j *DataProcessor) OnProgress(ctx context.Context, stats *etl.Stats) {
    j.logger.Info("progress",
        "extracted", stats.Extracted(),
        "loaded", stats.Loaded(),
        "errors", stats.Errors(),
    )
}

etl.Scan(job, etl.WithReportEvery(10000)).Run(ctx)
```

---

## Lifecycle Hooks

Setup and teardown:

```go
type TracedJob struct { span trace.Span }

func (j *TracedJob) Start(ctx context.Context) context.Context {
    ctx, j.span = tracer.Start(ctx, "etl.job")
    return ctx
}

func (j *TracedJob) Stop(ctx context.Context, stats *etl.Stats, err error) {
    j.span.SetAttributes(attribute.Int64("records.loaded", stats.Loaded()))
    if err != nil {
        j.span.RecordError(err)
    }
    j.span.End()
}
```

See [docs/hooks.md](docs/hooks.md) for all available hooks.

---

## Configuration Options

```go
etl.Scan(job,
    // Batching
    etl.WithBatchSize(500),
    etl.WithBatchTimeout(5*time.Second),
    etl.WithBatchCollector(customCollector),

    // Concurrency
    etl.WithTransformWorkers(8),
    etl.WithLoadWorkers(4),

    // Graceful shutdown
    etl.WithDrainTimeout(2*time.Minute),

    // Progress
    etl.WithReportEvery(10000),

    // Resilience
    etl.WithRetrier(retrier),
    etl.WithRateLimiter(limiter),
    etl.WithCircuitBreaker(breaker),

    // Panic recovery
    etl.WithPanicRecovery(),
).Run(ctx)
```

---

## Interface Reference

| Interface           | Purpose                        |
| ------------------- | ------------------------------ |
| `ScanJob[S, T]`     | Iterator-based extraction      |
| `FetchJob[S, T]`    | Single-batch extraction        |
| `SeekJob[S, T, C]`  | Resumable iterator with cursor |
| `PageJob[S, T, C]`  | Resumable paginated extraction |
| `Transformer[S, T]` | 1:1 transformation             |
| `Expander[S, T]`    | 1:N transformation             |
| `Filter[S]`         | Skip records before transform  |
| `Checkpointer[C]`   | Resume capability              |
| `ErrorHandler`      | Error handling decisions       |
| `ProgressReporter`  | Progress callbacks             |
| `Starter`           | Setup before extraction        |
| `Stopper`           | Cleanup after completion       |

---

## Documentation

- [DESIGN.md](DESIGN.md) — Complete API reference
- [docs/batching.md](docs/batching.md) — All built-in collectors
- [docs/checkpointing.md](docs/checkpointing.md) — Checkpointer implementations
- [docs/error-handling.md](docs/error-handling.md) — Error modes and dead-lettering
- [docs/resilience.md](docs/resilience.md) — Retry, rate limiting, circuit breakers
- [docs/hooks.md](docs/hooks.md) — All lifecycle and stage hooks
- [docs/examples.md](docs/examples.md) — Comprehensive examples
