# Examples

Comprehensive examples for `github.com/bjaus/etl`.

## ScanJob: Syncing Users Between Databases

Stream rows from one database and bulk-insert into another.

```go
type UserSync struct {
    compose.Lifecycle
    compose.ErrorSkipN

    src *sql.DB
    dst *sql.DB
}

func (j *UserSync) Scan(ctx context.Context) iter.Seq2[User, error] {
    return func(yield func(User, error) bool) {
        rows, err := j.src.QueryContext(ctx, "SELECT id, name, email FROM users")
        if err != nil {
            yield(User{}, err)
            return
        }
        defer rows.Close()

        for rows.Next() {
            var u User
            if err := rows.Scan(&u.ID, &u.Name, &u.Email); err != nil {
                if !yield(User{}, err) {
                    return
                }
                continue
            }
            if !yield(u, nil) {
                return
            }
        }
        if err := rows.Err(); err != nil {
            yield(User{}, err)
        }
    }
}

func (j *UserSync) Load(ctx context.Context, batch []User) error {
    tx, err := j.dst.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    stmt, err := tx.PrepareContext(ctx, "INSERT INTO users (id, name, email) VALUES (?, ?, ?)")
    if err != nil {
        return err
    }
    defer stmt.Close()

    for _, u := range batch {
        if _, err := stmt.ExecContext(ctx, u.ID, u.Name, u.Email); err != nil {
            return err
        }
    }
    return tx.Commit()
}

func main() {
    job := &UserSync{
        Lifecycle:  *compose.LifecycleWithLog(slog.Default()),
        ErrorSkipN: *compose.ErrorSkipUpTo(100),
        src:        srcDB,
        dst:        dstDB,
    }

    p := etl.Scan[User, User](job,
        etl.WithBatchSize(500),
        etl.WithTransformWorkers(4),
        etl.WithLoadWorkers(2),
        etl.WithReportEvery(10000),
    )

    if err := p.Run(ctx); err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Loaded %d users\n", p.Stats().Loaded())
}
```

## FetchJob: Loading Settings from an API

Fetch all records in one call, transform, and store.

```go
type SettingsLoader struct {
    client *http.Client
    db     *sql.DB
}

func (j *SettingsLoader) Fetch(ctx context.Context) ([]RawSetting, error) {
    req, _ := http.NewRequestWithContext(ctx, "GET", "https://api.example.com/settings", nil)
    resp, err := j.client.Do(req)
    if err != nil {
        return nil, err
    }
    defer resp.Body.Close()

    var settings []RawSetting
    return settings, json.NewDecoder(resp.Body).Decode(&settings)
}

func (j *SettingsLoader) Transform(ctx context.Context, raw RawSetting) (Setting, error) {
    return Setting{
        Key:       strings.ToLower(raw.Key),
        Value:     raw.Value,
        UpdatedAt: time.Now(),
    }, nil
}

func (j *SettingsLoader) Load(ctx context.Context, batch []Setting) error {
    for _, s := range batch {
        _, err := j.db.ExecContext(ctx,
            "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT (key) DO UPDATE SET value = ?, updated_at = ?",
            s.Key, s.Value, s.UpdatedAt, s.Value, s.UpdatedAt,
        )
        if err != nil {
            return err
        }
    }
    return nil
}

func main() {
    job := &SettingsLoader{client: http.DefaultClient, db: db}

    p := etl.Fetch[RawSetting, Setting](job, etl.WithBatchSize(50))
    if err := p.Run(ctx); err != nil {
        log.Fatal(err)
    }
}
```

## SeekJob: Processing Audit Log with Resume

Stream audit events with per-record cursor. Resume from last checkpoint if interrupted.

```go
type AuditProcessor struct {
    db *sql.DB
}

func (j *AuditProcessor) Seek(ctx context.Context, cursor int64) iter.Seq2[etl.SeekResult[Event, int64], error] {
    return func(yield func(etl.SeekResult[Event, int64], error) bool) {
        rows, err := j.db.QueryContext(ctx,
            "SELECT id, type, payload FROM audit_log WHERE id > ? ORDER BY id", cursor)
        if err != nil {
            yield(etl.SeekResult[Event, int64]{}, err)
            return
        }
        defer rows.Close()

        for rows.Next() {
            var e Event
            if err := rows.Scan(&e.ID, &e.Type, &e.Payload); err != nil {
                if !yield(etl.SeekResult[Event, int64]{}, err) {
                    return
                }
                continue
            }
            if !yield(etl.SeekResult[Event, int64]{Record: e, Cursor: e.ID}, nil) {
                return
            }
        }
    }
}

func (j *AuditProcessor) Load(ctx context.Context, batch []Event) error {
    // Process batch of events
    return publishEvents(ctx, batch)
}

func main() {
    job := &AuditProcessor{db: db}
    cp := NewFileCheckpointer[int64]("audit-checkpoint.json")

    p := etl.Seek[Event, Event, int64](job,
        etl.WithBatchSize(200),
        etl.WithCheckpointer(cp),
        etl.WithCheckpointEvery(1000),
    )

    if err := p.Run(ctx); err != nil {
        log.Fatal(err)
    }
}
```

## PageJob: Paginating Through REST API

Fetch pages of records from a REST API.

```go
type OrderFetcher struct {
    compose.Lifecycle
    client *http.Client
}

func (j *OrderFetcher) Page(ctx context.Context, cursor string) (etl.PageResult[Order, string], error) {
    url := "https://api.example.com/orders?limit=100"
    if cursor != "" {
        url += "&after=" + cursor
    }

    req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
    resp, err := j.client.Do(req)
    if err != nil {
        return etl.PageResult[Order, string]{}, err
    }
    defer resp.Body.Close()

    var page struct {
        Orders []Order `json:"orders"`
        Next   string  `json:"next_cursor"`
    }
    if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
        return etl.PageResult[Order, string]{}, err
    }

    return etl.PageResult[Order, string]{
        Records: page.Orders,
        Cursor:  page.Next, // Empty string signals completion
    }, nil
}

func (j *OrderFetcher) Load(ctx context.Context, batch []Order) error {
    return bulkInsertOrders(ctx, batch)
}

func main() {
    job := &OrderFetcher{
        Lifecycle: *compose.LifecycleWithLog(slog.Default()),
        client:    http.DefaultClient,
    }

    p := etl.Page[Order, Order, string](job,
        etl.WithBatchSize(500),
        etl.WithCheckpointer(cp),
        etl.WithCheckpointEvery(5000),
        etl.WithExtractRateLimiter(limiter),
    )

    if err := p.Run(ctx); err != nil {
        log.Fatal(err)
    }
}
```

## Transform: Normalizing Raw Records

```go
type RecordNormalizer struct {
    // Implements ScanJob + Transformer
}

func (j *RecordNormalizer) Transform(ctx context.Context, raw RawRecord) (Record, error) {
    if raw.Email == "" {
        return Record{}, fmt.Errorf("missing email for record %s", raw.ID)
    }
    return Record{
        ID:    raw.ID,
        Email: strings.ToLower(strings.TrimSpace(raw.Email)),
        Name:  strings.TrimSpace(raw.Name),
    }, nil
}
```

## Expand: Splitting Orders into Line Items

```go
type OrderExpander struct {
    // Implements ScanJob + Expander
}

func (j *OrderExpander) Expand(ctx context.Context, order Order) ([]LineItem, error) {
    items := make([]LineItem, len(order.Items))
    for i, item := range order.Items {
        items[i] = LineItem{
            OrderID:   order.ID,
            ProductID: item.ProductID,
            Quantity:  item.Quantity,
            Price:     item.Price,
        }
    }
    return items, nil
}
```

## Error Handling Patterns

### Skip bad records, fail on load errors

```go
type Job struct {
    compose.ErrorStage
    // ...
}

job := &Job{
    ErrorStage: *compose.ErrorStageSkipTransform(),
}
```

### Skip up to N errors with logging

```go
type Job struct {
    compose.ErrorSkipN
    // ...
}

job := &Job{
    ErrorSkipN: *compose.ErrorSkipUpToWithLog(50, slog.Default()),
}
```

### Dead letter queue for failed records

```go
type Job struct {
    dlq *sqs.Client
    // ...
}

func (j *Job) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
    if stage == etl.StageTransform {
        return etl.ErrorModeDeadLetter
    }
    return etl.ErrorModeFail
}

func (j *Job) DeadLetterTransform(ctx context.Context, src RawRecord, err error) error {
    msg, _ := json.Marshal(map[string]any{"record": src, "error": err.Error()})
    _, sendErr := j.dlq.SendMessage(ctx, &sqs.SendMessageInput{
        QueueUrl:    aws.String(j.dlqURL),
        MessageBody: aws.String(string(msg)),
    })
    return sendErr // Return error to fail pipeline if DLQ is unavailable
}
```

## Resilience Patterns

### Retry with rate limiting

```go
retrier := resilience.NewRetrier(
    resilience.WithMaxAttempts(3),
    resilience.WithInitialDelay(200 * time.Millisecond),
)

limiter, _ := resilience.NewTokenBucketLimiter(50.0, 10)

p := etl.Scan[Record, Record](job,
    etl.WithBatchSize(100),
    etl.WithRetrier(retrier),
    etl.WithExtractRateLimiter(limiter),
)
```

### Gradual ramp-up with circuit breaker

```go
limiter, _ := resilience.NewRampingRateLimiter(
    10, 500, 3*time.Minute,
    resilience.WithRampingCurve(resilience.RampingCurveEaseInOut),
)

breaker := resilience.NewCircuitBreaker("downstream-api",
    resilience.WithBreakerThreshold(5),
    resilience.WithBreakerTimeout(30*time.Second),
)

p := etl.Scan[Record, Record](job,
    etl.WithRateLimiter(limiter),
    etl.WithCircuitBreaker(breaker),
)
```

### Different resilience per stage

```go
p := etl.Scan[Record, Record](job,
    etl.WithExtractRetrier(resilience.NewRetrier(resilience.WithMaxAttempts(5))),
    etl.WithExtractRateLimiter(apiLimiter),
    etl.WithLoadRetrier(resilience.NewRetrier(resilience.WithMaxAttempts(3))),
    etl.WithLoadCircuitBreaker(dbBreaker),
)
```
