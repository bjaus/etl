package etl

import (
	"context"
	"fmt"
)

// fetchRunner holds the job and cached interfaces.
type fetchRunner[S, T any] struct {
	baseRunner[S, T]
	job FetchJob[S, T]
}

func newFetchRunner[S, T any](job FetchJob[S, T]) *fetchRunner[S, T] {
	r := &fetchRunner[S, T]{job: job}
	r.cacheInterfaces(job)
	r.load = job.Load
	return r
}

// Fetch creates a pipeline for a FetchJob.
func Fetch[S, T any](job FetchJob[S, T], opts ...Option) *Pipeline {
	p := newPipeline(opts...)
	r := newFetchRunner(job)
	p.runFn = func(ctx context.Context) error {
		return r.run(ctx, p)
	}
	return p
}

func (r *fetchRunner[S, T]) run(ctx context.Context, p *Pipeline) error {
	if err := r.validateTransform(); err != nil {
		return err
	}
	if p.cfg.checkpointer != nil {
		return fmt.Errorf("%w: checkpointing requires SeekJob or PageJob", ErrInvalidConfig)
	}

	ctx = r.callStart(ctx)

	var err error
	defer func() { r.callStop(ctx, p, err) }()

	// Start time-based features
	timers := startTimers(ctx, p.cfg, r.progressReporter, p.stats)
	defer timers.stop()

	col := buildCollector[T](p.cfg)
	fs := &failureSignal{}

	batchCh, loadWg := r.startLoadWorkers(ctx, p, fs)
	srcCh, transformWg := r.startTransformWorkersWithFlush(ctx, p, col, batchCh, fs, timers.flushCh())

	r.fetchAndDispatch(ctx, p, srcCh, fs)

	close(srcCh)
	if err = waitWithTimeout(transformWg, p.cfg.drainTimeout); err != nil {
		return err
	}
	close(batchCh)
	if err = waitWithTimeout(loadWg, p.cfg.drainTimeout); err != nil {
		return err
	}

	err = fs.err
	return err
}

// fetchAndDispatch fetches all records and sends them to transform workers.
func (r *fetchRunner[S, T]) fetchAndDispatch(
	ctx context.Context,
	p *Pipeline,
	srcCh chan<- S,
	fs *failureSignal,
) {
	if r.beforeExtract != nil {
		r.beforeExtract.BeforeExtract(ctx)
	}

	// Wrap fetch with resilience (rate limit → circuit breaker → retry)
	var records []S
	err := executeWithResilience(ctx, p, StageExtract, func() error {
		var e error
		records, e = r.job.Fetch(ctx)
		return e
	})
	if err != nil {
		if r.handleExtractError(ctx, p, err) == ErrorModeFail {
			fs.fail(err)
		}
		return
	}

	for _, src := range records {
		if fs.shouldStop() {
			return
		}

		if !r.processExtracted(ctx, p, src) {
			continue // Filtered out
		}

		if dispatch(ctx, srcCh, src) {
			fs.fail(ctx.Err())
			return
		}

		r.reportProgress(ctx, p)
	}
}
