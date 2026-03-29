// Package compose provides embeddable types that implement ETL interfaces.
//
// Instead of implementing interfaces directly, jobs can embed these types
// to get behavior "for free". All composables use callbacks for customization
// rather than forcing specific logging or metrics dependencies.
//
// # Error Handling
//
// Composables that implement [etl.ErrorHandler]:
//
//   - [ErrorSkip] - skip all errors
//   - [ErrorSkipN] - skip up to N errors, then fail
//   - [ErrorStage] - different mode per stage
//   - [ErrorSkipIf] - skip when predicate matches
//
// # Panic Handling
//
// Composables that implement [etl.PanicHandler]:
//
//   - [PanicSkip] - recover and continue
//   - [PanicFail] - recover, log, then fail
//
// # Lifecycle
//
// Composables that implement [etl.Starter] and [etl.Stopper]:
//
//   - [Lifecycle] - tracks timing and provides start/stop callbacks
//
// # Progress
//
// Composables that implement [etl.ProgressReporter]:
//
//   - [Progress] - periodic progress callbacks
//
// # Usage
//
// Embed composables in your job struct:
//
//	type MyJob struct {
//	    compose.ErrorSkip
//	    db *sql.DB
//	}
//
// Configure via struct fields:
//
//	job := &MyJob{
//	    ErrorSkip: compose.ErrorSkip{
//	        OnSkip: func(ctx context.Context, stage etl.Stage, err error) {
//	            slog.WarnContext(ctx, "skipped", "stage", stage, "error", err)
//	        },
//	    },
//	}
//
// Or use constructor functions for common setups:
//
//	job := &MyJob{
//	    ErrorSkip: *compose.ErrorSkipWithLog(slog.Default()),
//	}
package compose
