package compose

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/bjaus/etl"
)

// ErrorSkip implements [etl.ErrorHandler] and skips all errors.
//
// Embed in your job struct:
//
//	type MyJob struct {
//	    compose.ErrorSkip
//	}
type ErrorSkip struct {
	OnSkip func(ctx context.Context, stage etl.Stage, err error)
}

func (e *ErrorSkip) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
	if e.OnSkip != nil {
		e.OnSkip(ctx, stage, err)
	}
	return etl.ErrorModeSkip
}

// ErrorSkipAll returns an ErrorSkip with no callback.
func ErrorSkipAll() *ErrorSkip {
	return &ErrorSkip{}
}

// ErrorSkipWithLog returns an ErrorSkip that logs each skipped error.
func ErrorSkipWithLog(logger *slog.Logger) *ErrorSkip {
	return &ErrorSkip{
		OnSkip: func(ctx context.Context, stage etl.Stage, err error) {
			logger.WarnContext(ctx, "skipping error", "stage", stage, "error", err)
		},
	}
}

// ErrorSkipN implements [etl.ErrorHandler] and skips up to N errors before failing.
//
// Embed in your job struct:
//
//	type MyJob struct {
//	    compose.ErrorSkipN
//	}
type ErrorSkipN struct {
	Max     int
	OnSkip  func(ctx context.Context, count int, stage etl.Stage, err error)
	OnLimit func(ctx context.Context, count int, stage etl.Stage, err error)
	count   atomic.Int64
}

func (e *ErrorSkipN) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
	n := int(e.count.Add(1))
	if e.Max > 0 && n > e.Max {
		if e.OnLimit != nil {
			e.OnLimit(ctx, n, stage, err)
		}
		return etl.ErrorModeFail
	}
	if e.OnSkip != nil {
		e.OnSkip(ctx, n, stage, err)
	}
	return etl.ErrorModeSkip
}

// Count returns the current error count.
func (e *ErrorSkipN) Count() int {
	return int(e.count.Load())
}

// Reset resets the error count to zero.
func (e *ErrorSkipN) Reset() {
	e.count.Store(0)
}

// ErrorSkipUpTo returns an ErrorSkipN configured to skip up to n errors.
func ErrorSkipUpTo(n int) *ErrorSkipN {
	return &ErrorSkipN{Max: n}
}

// ErrorSkipUpToWithLog returns an ErrorSkipN that logs skipped errors and limit reached.
func ErrorSkipUpToWithLog(n int, logger *slog.Logger) *ErrorSkipN {
	return &ErrorSkipN{
		Max: n,
		OnSkip: func(ctx context.Context, count int, stage etl.Stage, err error) {
			logger.WarnContext(ctx, "skipping error",
				"stage", stage,
				"error", err,
				"count", count,
				"max", n,
			)
		},
		OnLimit: func(ctx context.Context, count int, stage etl.Stage, err error) {
			logger.ErrorContext(ctx, "error limit reached",
				"stage", stage,
				"error", err,
				"count", count,
				"max", n,
			)
		},
	}
}

// ErrorStage implements [etl.ErrorHandler] with different modes per stage.
type ErrorStage struct {
	Extract   etl.ErrorMode
	Transform etl.ErrorMode
	Load      etl.ErrorMode
	Callback  func(ctx context.Context, stage etl.Stage, err error, mode etl.ErrorMode)
}

func (e *ErrorStage) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
	mode := etl.ErrorModeFail
	switch stage {
	case etl.StageExtract:
		mode = e.Extract
	case etl.StageTransform:
		mode = e.Transform
	case etl.StageLoad:
		mode = e.Load
	}
	if e.Callback != nil {
		e.Callback(ctx, stage, err, mode)
	}
	return mode
}

// ErrorStageSkipTransform returns an ErrorStage that skips transform errors
// but fails on extract and load errors.
func ErrorStageSkipTransform() *ErrorStage {
	return &ErrorStage{
		Extract:   etl.ErrorModeFail,
		Transform: etl.ErrorModeSkip,
		Load:      etl.ErrorModeFail,
	}
}

// ErrorStageSkipExtractAndTransform returns an ErrorStage that skips extract
// and transform errors but fails on load errors.
func ErrorStageSkipExtractAndTransform() *ErrorStage {
	return &ErrorStage{
		Extract:   etl.ErrorModeSkip,
		Transform: etl.ErrorModeSkip,
		Load:      etl.ErrorModeFail,
	}
}

// ErrorSkipIf implements [etl.ErrorHandler] and skips errors matching a predicate.
type ErrorSkipIf struct {
	Predicate func(stage etl.Stage, err error) bool
	OnSkip    func(ctx context.Context, stage etl.Stage, err error)
	OnFail    func(ctx context.Context, stage etl.Stage, err error)
}

func (e *ErrorSkipIf) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
	if e.Predicate != nil && e.Predicate(stage, err) {
		if e.OnSkip != nil {
			e.OnSkip(ctx, stage, err)
		}
		return etl.ErrorModeSkip
	}
	if e.OnFail != nil {
		e.OnFail(ctx, stage, err)
	}
	return etl.ErrorModeFail
}

// ErrorSkipNonRetryable returns an ErrorSkipIf that skips non-retryable errors.
func ErrorSkipNonRetryable(isRetryable func(error) bool) *ErrorSkipIf {
	return &ErrorSkipIf{
		Predicate: func(_ etl.Stage, err error) bool {
			return !isRetryable(err)
		},
	}
}

// ErrorSkipMatching returns an ErrorSkipIf that skips errors matching the predicate.
func ErrorSkipMatching(match func(error) bool) *ErrorSkipIf {
	return &ErrorSkipIf{
		Predicate: func(_ etl.Stage, err error) bool {
			return match(err)
		},
	}
}
