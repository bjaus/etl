// Package etl provides a flexible pipeline framework for extracting, transforming,
// and loading data. While "ETL" traditionally means database-to-database work,
// this package handles any workflow where you need to pull data from somewhere,
// optionally transform it, and push it somewhere else.
//
// # Job Types
//
// Choose a job type based on your extraction pattern:
//
//   - [ScanJob] - Stream records one at a time (database rows, file lines)
//   - [FetchJob] - Get all records at once (API calls, cached data)
//   - [SeekJob] - Stream with per-record cursor for resumability (large tables)
//   - [PageJob] - Paginated extraction with cursor (paginated APIs)
//
// # Basic Usage
//
// Implement the job interface and run:
//
//	type MyJob struct {
//	    db *sql.DB
//	}
//
//	func (j *MyJob) Scan(ctx context.Context) iter.Seq2[Record, error] {
//	    return func(yield func(Record, error) bool) {
//	        rows, _ := j.db.QueryContext(ctx, "SELECT * FROM records")
//	        defer rows.Close()
//	        for rows.Next() {
//	            var r Record
//	            rows.Scan(&r.ID, &r.Name)
//	            if !yield(r, nil) { return }
//	        }
//	    }
//	}
//
//	func (j *MyJob) Load(ctx context.Context, batch []Record) error {
//	    return j.db.BulkInsert(ctx, batch)
//	}
//
//	// Run with batching
//	etl.Scan(job, etl.WithBatchSize(500)).Run(ctx)
//
// # Transformation
//
// When source and target types differ, implement [Transformer] (1:1) or [Expander] (1:N):
//
//	func (j *MyJob) Transform(ctx context.Context, src RawRecord) (Record, error) {
//	    return Record{ID: src.ID, Name: strings.TrimSpace(src.Name)}, nil
//	}
//
// # Error Handling
//
// Implement [ErrorHandler] to control behavior on errors:
//
//	func (j *MyJob) OnError(ctx context.Context, stage Stage, err error) ErrorMode {
//	    if stage == StageTransform {
//	        return ErrorModeSkip  // Skip bad records
//	    }
//	    return ErrorModeFail  // Fail on extract/load errors
//	}
//
// See the [compose] subpackage for ready-to-use error handling composables.
//
// # Checkpointing
//
// For resumable jobs, use [SeekJob] or [PageJob] with a [Checkpointer]:
//
//	etl.Seek(job,
//	    etl.WithCheckpointer(checkpointer),
//	    etl.WithCheckpointEvery(5000),
//	).Run(ctx)
//
// # Resilience
//
// Add retry, rate limiting, and circuit breaking:
//
//	etl.Scan(job,
//	    etl.WithRetrier(retrier),
//	    etl.WithRateLimiter(limiter),
//	    etl.WithCircuitBreaker(breaker),
//	).Run(ctx)
//
// See the [resilience] subpackage for ready-to-use implementations.
//
// # Concurrency
//
// Configure parallel workers for transformation and loading:
//
//	etl.Scan(job,
//	    etl.WithTransformWorkers(8),
//	    etl.WithLoadWorkers(4),
//	).Run(ctx)
//
// # Subpackages
//
//   - [compose] - Embeddable types for error handling, lifecycle, and progress
//   - [resilience] - Implementations of Retrier, RateLimiter, and CircuitBreaker
//
// [compose]: https://pkg.go.dev/github.com/bjaus/etl/compose
// [resilience]: https://pkg.go.dev/github.com/bjaus/etl/resilience
package etl
