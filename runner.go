package etl

import (
	"context"
	"fmt"
	"reflect"
	"sync"

	"github.com/bjaus/etl/batch"
)

// baseRunner holds cached interfaces common to all job types.
// Type assertions happen once at construction, not in hot loops.
type baseRunner[S, T any] struct {
	// Load function from job (all job types have the same Load signature)
	load func(ctx context.Context, batch []T) error

	// Lifecycle
	starter Starter
	stopper Stopper

	// Filtering and transformation
	filter      Filter[S]
	transformer Transformer[S, T]
	expander    Expander[S, T]

	// Progress
	progressReporter ProgressReporter

	// Error handlers (global first for precedence documentation)
	errorHandler           ErrorHandler
	extractErrorHandler    ExtractErrorHandler
	transformErrorHandler  TransformErrorHandler[S]
	expandErrorHandler     ExpandErrorHandler[S]
	loadErrorHandler       LoadErrorHandler[T]
	checkpointErrorHandler CheckpointErrorHandler

	// Dead letter handlers
	deadLetter          DeadLetter[S, T]
	transformDeadLetter TransformDeadLetter[S]
	expandDeadLetter    ExpandDeadLetter[S]
	loadDeadLetter      LoadDeadLetter[T]

	// Panic handlers
	panicHandler          PanicHandler
	extractPanicHandler   ExtractPanicHandler
	transformPanicHandler TransformPanicHandler
	expandPanicHandler    ExpandPanicHandler
	loadPanicHandler      LoadPanicHandler

	// Stage hooks (before/after)
	beforeFilter     BeforeFilter[S]
	afterFilter      AfterFilter[S]
	beforeExtract    BeforeExtract
	afterExtract     AfterExtract[S]
	beforeTransform  BeforeTransform[S]
	afterTransform   AfterTransform[S, T]
	beforeExpand     BeforeExpand[S]
	afterExpand      AfterExpand[S, T]
	beforeBatch      BeforeBatch[T]
	afterBatch       AfterBatch[T]
	beforeLoad       BeforeLoad[T]
	afterLoad        AfterLoad[T]
	beforeCheckpoint BeforeCheckpoint
	afterCheckpoint  AfterCheckpoint
}

// validateTransform checks that the job has a valid transformation path.
// Returns an error if S != T and no Transformer or Expander is implemented.
func (r *baseRunner[S, T]) validateTransform() error {
	if r.transformer != nil || r.expander != nil {
		return nil
	}

	// Check if S == T (passthrough is valid).
	if reflect.TypeFor[S]() == reflect.TypeFor[T]() {
		return nil
	}

	var s S
	var t T
	return fmt.Errorf("%w: job extracts %T but loads %T without implementing Transformer or Expander",
		ErrInvalidConfig, s, t)
}

// cacheInterfaces performs all type assertions once at construction.
//
//nolint:gocyclo // inherent complexity from checking many optional interfaces
func (r *baseRunner[S, T]) cacheInterfaces(job any) {
	// Lifecycle
	if v, ok := job.(Starter); ok {
		r.starter = v
	}
	if v, ok := job.(Stopper); ok {
		r.stopper = v
	}

	// Filtering and transformation
	if v, ok := job.(Filter[S]); ok {
		r.filter = v
	}
	if v, ok := job.(Transformer[S, T]); ok {
		r.transformer = v
	}
	if v, ok := job.(Expander[S, T]); ok {
		r.expander = v
	}

	// Progress
	if v, ok := job.(ProgressReporter); ok {
		r.progressReporter = v
	}

	// Error handlers
	if v, ok := job.(ErrorHandler); ok {
		r.errorHandler = v
	}
	if v, ok := job.(ExtractErrorHandler); ok {
		r.extractErrorHandler = v
	}
	if v, ok := job.(TransformErrorHandler[S]); ok {
		r.transformErrorHandler = v
	}
	if v, ok := job.(ExpandErrorHandler[S]); ok {
		r.expandErrorHandler = v
	}
	if v, ok := job.(LoadErrorHandler[T]); ok {
		r.loadErrorHandler = v
	}
	if v, ok := job.(CheckpointErrorHandler); ok {
		r.checkpointErrorHandler = v
	}

	// Dead letter handlers
	if v, ok := job.(DeadLetter[S, T]); ok {
		r.deadLetter = v
	}
	if v, ok := job.(TransformDeadLetter[S]); ok {
		r.transformDeadLetter = v
	}
	if v, ok := job.(ExpandDeadLetter[S]); ok {
		r.expandDeadLetter = v
	}
	if v, ok := job.(LoadDeadLetter[T]); ok {
		r.loadDeadLetter = v
	}

	// Panic handlers
	if v, ok := job.(PanicHandler); ok {
		r.panicHandler = v
	}
	if v, ok := job.(ExtractPanicHandler); ok {
		r.extractPanicHandler = v
	}
	if v, ok := job.(TransformPanicHandler); ok {
		r.transformPanicHandler = v
	}
	if v, ok := job.(ExpandPanicHandler); ok {
		r.expandPanicHandler = v
	}
	if v, ok := job.(LoadPanicHandler); ok {
		r.loadPanicHandler = v
	}

	// Stage hooks
	if v, ok := job.(BeforeFilter[S]); ok {
		r.beforeFilter = v
	}
	if v, ok := job.(AfterFilter[S]); ok {
		r.afterFilter = v
	}
	if v, ok := job.(BeforeExtract); ok {
		r.beforeExtract = v
	}
	if v, ok := job.(AfterExtract[S]); ok {
		r.afterExtract = v
	}
	if v, ok := job.(BeforeTransform[S]); ok {
		r.beforeTransform = v
	}
	if v, ok := job.(AfterTransform[S, T]); ok {
		r.afterTransform = v
	}
	if v, ok := job.(BeforeExpand[S]); ok {
		r.beforeExpand = v
	}
	if v, ok := job.(AfterExpand[S, T]); ok {
		r.afterExpand = v
	}
	if v, ok := job.(BeforeBatch[T]); ok {
		r.beforeBatch = v
	}
	if v, ok := job.(AfterBatch[T]); ok {
		r.afterBatch = v
	}
	if v, ok := job.(BeforeLoad[T]); ok {
		r.beforeLoad = v
	}
	if v, ok := job.(AfterLoad[T]); ok {
		r.afterLoad = v
	}
	if v, ok := job.(BeforeCheckpoint); ok {
		r.beforeCheckpoint = v
	}
	if v, ok := job.(AfterCheckpoint); ok {
		r.afterCheckpoint = v
	}
}

// ----------------------------------------------------------------------------
// Shared Methods (used by all job runners)
// ----------------------------------------------------------------------------

// callStart invokes the Start hook if implemented.
func (r *baseRunner[S, T]) callStart(ctx context.Context) context.Context {
	if r.starter != nil {
		return r.starter.Start(ctx)
	}
	return ctx
}

// callStop invokes the Stop hook if implemented.
func (r *baseRunner[S, T]) callStop(ctx context.Context, p *Pipeline, err error) {
	if r.stopper != nil {
		r.stopper.Stop(ctx, p.stats, err)
	}
}

// startLoadWorkers creates the load worker pool.
func (r *baseRunner[S, T]) startLoadWorkers(
	ctx context.Context,
	p *Pipeline,
	fs *failureSignal,
) (chan []T, *sync.WaitGroup) {
	batchCh := make(chan []T, p.cfg.loadWorkers)
	var wg sync.WaitGroup

	for range p.cfg.loadWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.recoverPanic(ctx, p, StageLoad, fs)

			for b := range batchCh {
				if fs.shouldStop() {
					continue // Drain channel but don't process
				}
				if err := r.runLoad(ctx, p, b); err != nil {
					switch r.handleLoadError(ctx, p, b, err) {
					case ErrorModeFail:
						fs.fail(err)
					case ErrorModeDeadLetter:
						if dlErr := r.handleLoadDeadLetter(ctx, b, err); dlErr != nil {
							fs.fail(dlErr)
						}
					}
				}
			}
		}()
	}

	return batchCh, &wg
}

// startTransformWorkers creates the transform worker pool.
func (r *baseRunner[S, T]) startTransformWorkers(
	ctx context.Context,
	p *Pipeline,
	col batch.Collector[T],
	batchCh chan []T,
	fs *failureSignal,
) (chan S, *sync.WaitGroup) {
	srcCh := make(chan S, p.cfg.transformWorkers)
	var wg sync.WaitGroup

	for range p.cfg.transformWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.recoverPanic(ctx, p, StageTransform, fs)

			// Factory mode: each worker gets its own collector
			workerCol := col
			if workerCol == nil {
				workerCol = createWorkerCollector[T](p.cfg)
			}

			for src := range srcCh {
				if fs.shouldStop() {
					continue // Drain channel but don't process
				}

				outputs, err := r.transform(ctx, p, src)
				if err != nil {
					switch r.handleTransformError(ctx, p, src, err) {
					case ErrorModeFail:
						fs.fail(err)
					case ErrorModeDeadLetter:
						if dlErr := r.handleTransformDeadLetter(ctx, src, err); dlErr != nil {
							fs.fail(dlErr)
						}
					}
					continue
				}

				r.sendToBatcher(workerCol, outputs, batchCh)
			}

			r.flushCollector(workerCol, batchCh)
		}()
	}

	return srcCh, &wg
}

// startTransformWorkersWithFlush creates transform workers that respond to periodic flush signals.
// When flushCh receives a signal, workers flush their collectors without waiting for batch size.
// If flushCh is nil, behaves identically to startTransformWorkers.
func (r *baseRunner[S, T]) startTransformWorkersWithFlush(
	ctx context.Context,
	p *Pipeline,
	col batch.Collector[T],
	batchCh chan []T,
	fs *failureSignal,
	flushCh <-chan struct{},
) (chan S, *sync.WaitGroup) {
	// If no flush channel, use the simpler implementation
	if flushCh == nil {
		return r.startTransformWorkers(ctx, p, col, batchCh, fs)
	}

	srcCh := make(chan S, p.cfg.transformWorkers)
	var wg sync.WaitGroup

	for range p.cfg.transformWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.recoverPanic(ctx, p, StageTransform, fs)

			// Factory mode: each worker gets its own collector
			workerCol := col
			if workerCol == nil {
				workerCol = createWorkerCollector[T](p.cfg)
			}

			for {
				select {
				case src, ok := <-srcCh:
					if !ok {
						// Channel closed, flush and exit
						r.flushCollector(workerCol, batchCh)
						return
					}

					if fs.shouldStop() {
						continue // Drain channel but don't process
					}

					outputs, err := r.transform(ctx, p, src)
					if err != nil {
						switch r.handleTransformError(ctx, p, src, err) {
						case ErrorModeFail:
							fs.fail(err)
						case ErrorModeDeadLetter:
							if dlErr := r.handleTransformDeadLetter(ctx, src, err); dlErr != nil {
								fs.fail(dlErr)
							}
						}
						continue
					}

					r.sendToBatcher(workerCol, outputs, batchCh)

				case <-flushCh:
					// Flush partial batches on timeout
					if !fs.shouldStop() {
						r.flushCollector(workerCol, batchCh)
					}
				}
			}
		}()
	}

	return srcCh, &wg
}

// processExtracted handles stats, hooks, and filtering for an extracted item.
// Returns true if the item should be processed, false if filtered out.
func (r *baseRunner[S, T]) processExtracted(ctx context.Context, p *Pipeline, src S) bool {
	p.stats.incExtracted()

	if r.afterExtract != nil {
		r.afterExtract.AfterExtract(ctx, src)
	}

	if r.filter == nil {
		return true
	}

	if r.beforeFilter != nil {
		r.beforeFilter.BeforeFilter(ctx, src)
	}

	include := r.filter.Include(src)

	if r.afterFilter != nil {
		r.afterFilter.AfterFilter(ctx, src, include)
	}

	if !include {
		p.stats.incFiltered()
		return false
	}

	return true
}

// transform handles 1:1 (Transformer) or 1:N (Expander) or passthrough.
// Applies resilience (rate limit → circuit breaker → retry) to transform/expand operations.
func (r *baseRunner[S, T]) transform(ctx context.Context, p *Pipeline, src S) ([]T, error) {
	if r.beforeTransform != nil {
		r.beforeTransform.BeforeTransform(ctx, src)
	}

	var outputs []T
	var err error

	switch {
	case r.transformer != nil:
		var out T
		err = executeWithResilience(ctx, p, StageTransform, func() error {
			var e error
			out, e = r.transformer.Transform(ctx, src)
			return e
		})
		if err == nil {
			outputs = []T{out}
			p.stats.incTransformed(1)
		}
	case r.expander != nil:
		if r.beforeExpand != nil {
			r.beforeExpand.BeforeExpand(ctx, src)
		}
		err = executeWithResilience(ctx, p, StageTransform, func() error {
			var e error
			outputs, e = r.expander.Expand(ctx, src)
			return e
		})
		if err == nil {
			p.stats.incTransformed(int64(len(outputs)))
			if r.afterExpand != nil {
				r.afterExpand.AfterExpand(ctx, src, outputs)
			}
		}
		// Return early to skip afterTransform for expand
		return outputs, err
	default:
		// Passthrough when S == T (no resilience needed - no user code)
		outputs = []T{any(src).(T)} //nolint:forcetypeassert,errcheck // S must equal T for passthrough
		p.stats.incTransformed(1)
	}

	if err == nil && r.afterTransform != nil {
		var out T
		if len(outputs) > 0 {
			out = outputs[0]
		}
		r.afterTransform.AfterTransform(ctx, src, out)
	}

	return outputs, err
}

// sendToBatcher adds outputs to collector and sends ready batches.
func (r *baseRunner[S, T]) sendToBatcher(col batch.Collector[T], outputs []T, batchCh chan<- []T) {
	for _, out := range outputs {
		for _, b := range col.Add(out) {
			batchCh <- b
		}
	}
}

// flushCollector flushes remaining items from collector.
func (r *baseRunner[S, T]) flushCollector(col batch.Collector[T], batchCh chan<- []T) {
	for _, b := range col.Flush() {
		batchCh <- b
	}
}

// runLoad executes load with hooks and resilience.
// AfterBatch and AfterLoad always run regardless of success/failure (observability hooks).
func (r *baseRunner[S, T]) runLoad(ctx context.Context, p *Pipeline, b []T) error {
	if r.beforeBatch != nil {
		r.beforeBatch.BeforeBatch(ctx, b)
	}
	if r.afterBatch != nil {
		defer r.afterBatch.AfterBatch(ctx, b)
	}

	if r.beforeLoad != nil {
		r.beforeLoad.BeforeLoad(ctx, b)
	}
	if r.afterLoad != nil {
		defer r.afterLoad.AfterLoad(ctx, b)
	}

	// Wrap load with resilience (rate limit → circuit breaker → retry)
	err := executeWithResilience(ctx, p, StageLoad, func() error {
		return r.load(ctx, b)
	})
	if err != nil {
		return err
	}

	p.stats.incLoaded(int64(len(b)))

	return nil
}

// handleExtractError uses cached handlers.
func (r *baseRunner[S, T]) handleExtractError(ctx context.Context, p *Pipeline, err error) ErrorMode {
	p.stats.incErrors()

	if r.extractErrorHandler != nil {
		return r.extractErrorHandler.OnExtractError(ctx, err)
	}
	if r.errorHandler != nil {
		return r.errorHandler.OnError(ctx, StageExtract, err)
	}

	return p.defaultErrorMode()
}

// handleTransformError uses cached handlers.
func (r *baseRunner[S, T]) handleTransformError(ctx context.Context, p *Pipeline, src S, err error) ErrorMode {
	p.stats.incErrors()

	if r.transformErrorHandler != nil {
		return r.transformErrorHandler.OnTransformError(ctx, src, err)
	}
	if r.expandErrorHandler != nil {
		return r.expandErrorHandler.OnExpandError(ctx, src, err)
	}
	if r.errorHandler != nil {
		return r.errorHandler.OnError(ctx, StageTransform, err)
	}

	return p.defaultErrorMode()
}

// handleLoadError uses cached handlers.
func (r *baseRunner[S, T]) handleLoadError(ctx context.Context, p *Pipeline, b []T, err error) ErrorMode {
	p.stats.incErrors()

	if r.loadErrorHandler != nil {
		return r.loadErrorHandler.OnLoadError(ctx, b, err)
	}
	if r.errorHandler != nil {
		return r.errorHandler.OnError(ctx, StageLoad, err)
	}

	return p.defaultErrorMode()
}

// reportProgress calls progress reporter if configured.
func (r *baseRunner[S, T]) reportProgress(ctx context.Context, p *Pipeline) {
	if r.progressReporter == nil {
		return
	}
	if p.cfg.reportEvery > 0 && p.stats.Extracted()%int64(p.cfg.reportEvery) == 0 {
		r.progressReporter.OnProgress(ctx, p.stats)
	}
}

// handleTransformDeadLetter sends a failed transform record to the dead letter handler.
func (r *baseRunner[S, T]) handleTransformDeadLetter(ctx context.Context, src S, err error) error {
	if r.transformDeadLetter != nil {
		return r.transformDeadLetter.DeadLetterTransform(ctx, src, err)
	}
	if r.expandDeadLetter != nil {
		return r.expandDeadLetter.DeadLetterExpand(ctx, src, err)
	}
	if r.deadLetter != nil {
		var zero []T
		return r.deadLetter.OnDeadLetter(ctx, StageTransform, src, zero, err)
	}
	return nil
}

// handleLoadDeadLetter sends a failed batch to the dead letter handler.
func (r *baseRunner[S, T]) handleLoadDeadLetter(ctx context.Context, b []T, err error) error {
	if r.loadDeadLetter != nil {
		return r.loadDeadLetter.DeadLetterLoad(ctx, b, err)
	}
	if r.deadLetter != nil {
		var zero S
		return r.deadLetter.OnDeadLetter(ctx, StageLoad, zero, b, err)
	}
	return nil
}

// recoverPanic recovers from panics and routes them through error handling.
// Must be called with defer at the start of a goroutine.
func (r *baseRunner[S, T]) recoverPanic(ctx context.Context, p *Pipeline, stage Stage, fs *failureSignal) {
	if !p.cfg.panicRecovery {
		return
	}

	if recovered := recover(); recovered != nil {
		p.stats.incErrors()
		panicErr := PanicError{Recovered: recovered}

		// Try stage-specific panic handlers first
		switch stage {
		case StageExtract:
			if r.extractPanicHandler != nil {
				if err := r.extractPanicHandler.OnExtractPanic(ctx, recovered); err != nil {
					fs.fail(err)
				}
				return
			}
		case StageTransform:
			if r.transformPanicHandler != nil {
				if err := r.transformPanicHandler.OnTransformPanic(ctx, recovered); err != nil {
					fs.fail(err)
				}
				return
			}
			if r.expandPanicHandler != nil {
				if err := r.expandPanicHandler.OnExpandPanic(ctx, recovered); err != nil {
					fs.fail(err)
				}
				return
			}
		case StageLoad:
			if r.loadPanicHandler != nil {
				if err := r.loadPanicHandler.OnLoadPanic(ctx, recovered); err != nil {
					fs.fail(err)
				}
				return
			}
		}

		// Fall back to global panic handler
		if r.panicHandler != nil {
			if err := r.panicHandler.OnPanic(ctx, stage, recovered); err != nil {
				fs.fail(err)
			}
			return
		}

		// No panic handler - go through error handler flow
		var mode ErrorMode
		if r.errorHandler != nil {
			mode = r.errorHandler.OnError(ctx, stage, panicErr)
		} else {
			mode = p.defaultErrorMode()
		}

		switch mode {
		case ErrorModeFail:
			fs.fail(panicErr)
		case ErrorModeSkip, ErrorModeDeadLetter:
			// Worker dies but pipeline continues
			return
		}
	}
}

// PanicError wraps a recovered panic value as an error.
// Use errors.Is(err, ErrPanic) to check for panics.
type PanicError struct {
	Recovered any
}

func (e PanicError) Error() string {
	return fmt.Sprintf("panic: %v", e.Recovered)
}

func (e PanicError) Unwrap() error {
	return ErrPanic
}
