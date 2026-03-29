package etl

import (
	"context"
	"iter"
)

// ----------------------------------------------------------------------------
// Job Interfaces
// ----------------------------------------------------------------------------

// ScanJob iterates records one at a time without resume capability.
type ScanJob[S, T any] interface {
	Scan(ctx context.Context) iter.Seq2[S, error]
	Load(ctx context.Context, batch []T) error
}

// FetchJob retrieves all records in a single call.
type FetchJob[S, T any] interface {
	Fetch(ctx context.Context) ([]S, error)
	Load(ctx context.Context, batch []T) error
}

// SeekResult wraps a record with its cursor position.
type SeekResult[S, C any] struct {
	Record S
	Cursor C
}

// PageResult wraps a page of records with the next cursor.
type PageResult[S, C any] struct {
	Records []S
	Cursor  C
}

// SeekJob iterates with per-record cursor for fine-grained resume.
type SeekJob[S, T, C comparable] interface {
	Seek(ctx context.Context, cursor C) iter.Seq2[SeekResult[S, C], error]
	Load(ctx context.Context, batch []T) error
}

// PageJob paginates with per-page cursor for page-level resume.
type PageJob[S, T, C comparable] interface {
	Page(ctx context.Context, cursor C) (PageResult[S, C], error)
	Load(ctx context.Context, batch []T) error
}

// ----------------------------------------------------------------------------
// Transform Interfaces
// ----------------------------------------------------------------------------

// Transformer converts one input to one output (1:1).
type Transformer[S, T any] interface {
	Transform(ctx context.Context, src S) (T, error)
}

// Expander converts one input to multiple outputs (1:N).
type Expander[S, T any] interface {
	Expand(ctx context.Context, src S) ([]T, error)
}

// Filter skips records before transformation.
type Filter[S any] interface {
	Include(src S) bool
}

// ----------------------------------------------------------------------------
// Error Handlers
// ----------------------------------------------------------------------------

// ErrorHandler is a global error handler for all stages.
type ErrorHandler interface {
	OnError(ctx context.Context, stage Stage, err error) ErrorMode
}

type ExtractErrorHandler interface {
	OnExtractError(ctx context.Context, err error) ErrorMode
}

type TransformErrorHandler[S any] interface {
	OnTransformError(ctx context.Context, src S, err error) ErrorMode
}

type ExpandErrorHandler[S any] interface {
	OnExpandError(ctx context.Context, src S, err error) ErrorMode
}

type LoadErrorHandler[T any] interface {
	OnLoadError(ctx context.Context, batch []T, err error) ErrorMode
}

// CheckpointErrorHandler handles errors during checkpoint save operations.
// Return ErrorModeSkip to continue without the checkpoint, ErrorModeFail to stop.
type CheckpointErrorHandler interface {
	OnCheckpointError(ctx context.Context, err error) ErrorMode
}

// ----------------------------------------------------------------------------
// Dead Letter Handlers
// ----------------------------------------------------------------------------

// DeadLetter is a global dead letter handler for all stages.
// Return an error to signal a fatal condition (e.g., DLQ unavailable) and
// fail the pipeline. Return nil to continue processing.
type DeadLetter[S, T any] interface {
	OnDeadLetter(ctx context.Context, stage Stage, src S, batch []T, err error) error
}

type TransformDeadLetter[S any] interface {
	DeadLetterTransform(ctx context.Context, src S, err error) error
}

type ExpandDeadLetter[S any] interface {
	DeadLetterExpand(ctx context.Context, src S, err error) error
}

type LoadDeadLetter[T any] interface {
	DeadLetterLoad(ctx context.Context, batch []T, err error) error
}

// ----------------------------------------------------------------------------
// Panic Handlers
// ----------------------------------------------------------------------------

// PanicHandler is a global panic handler for all stages.
// Return an error to fail the pipeline. Return nil to continue processing.
type PanicHandler interface {
	OnPanic(ctx context.Context, stage Stage, recovered any) error
}

type ExtractPanicHandler interface {
	OnExtractPanic(ctx context.Context, recovered any) error
}

type TransformPanicHandler interface {
	OnTransformPanic(ctx context.Context, recovered any) error
}

type ExpandPanicHandler interface {
	OnExpandPanic(ctx context.Context, recovered any) error
}

type LoadPanicHandler interface {
	OnLoadPanic(ctx context.Context, recovered any) error
}

// ----------------------------------------------------------------------------
// Lifecycle Hooks
// ----------------------------------------------------------------------------

// Starter is called before extraction begins.
type Starter interface {
	Start(ctx context.Context) context.Context
}

// Stopper is called after pipeline completes (success or failure).
type Stopper interface {
	Stop(ctx context.Context, stats *Stats, err error)
}

// ProgressReporter receives periodic progress updates.
type ProgressReporter interface {
	OnProgress(ctx context.Context, stats *Stats)
}

// ----------------------------------------------------------------------------
// Stage Hooks
// ----------------------------------------------------------------------------

type BeforeFilter[S any] interface {
	BeforeFilter(ctx context.Context, src S)
}

type AfterFilter[S any] interface {
	AfterFilter(ctx context.Context, src S, included bool)
}

type BeforeExtract interface {
	BeforeExtract(ctx context.Context)
}

type AfterExtract[S any] interface {
	AfterExtract(ctx context.Context, src S)
}

type BeforeTransform[S any] interface {
	BeforeTransform(ctx context.Context, src S)
}

type AfterTransform[S, T any] interface {
	AfterTransform(ctx context.Context, src S, dst T)
}

type BeforeExpand[S any] interface {
	BeforeExpand(ctx context.Context, src S)
}

type AfterExpand[S, T any] interface {
	AfterExpand(ctx context.Context, src S, dst []T)
}

type BeforeBatch[T any] interface {
	BeforeBatch(ctx context.Context, batch []T)
}

type AfterBatch[T any] interface {
	AfterBatch(ctx context.Context, batch []T)
}

type BeforeLoad[T any] interface {
	BeforeLoad(ctx context.Context, batch []T)
}

type AfterLoad[T any] interface {
	AfterLoad(ctx context.Context, batch []T)
}

type BeforeCheckpoint interface {
	BeforeCheckpoint(ctx context.Context)
}

type AfterCheckpoint interface {
	AfterCheckpoint(ctx context.Context)
}

// ----------------------------------------------------------------------------
// Resilience Interfaces
// ----------------------------------------------------------------------------

// Retrier wraps an operation with retry logic.
type Retrier interface {
	Do(ctx context.Context, fn func() error) error
}

// RateLimiter controls operation rate.
type RateLimiter interface {
	Wait(ctx context.Context) error
}

// CircuitBreaker prevents cascading failures.
type CircuitBreaker interface {
	Execute(ctx context.Context, fn func() error) error
}

// ----------------------------------------------------------------------------
// Checkpoint Interface
// ----------------------------------------------------------------------------

// Checkpointer saves and loads pipeline progress for resumable jobs.
type Checkpointer[C comparable] interface {
	Load(ctx context.Context) (cursor C, stats *Stats, err error)
	Save(ctx context.Context, cursor C, stats *Stats) error
	Clear(ctx context.Context) error
}
