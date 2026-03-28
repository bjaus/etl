package etl

import (
	"context"
	"fmt"
	"iter"
)

// scanRunner holds the job and cached interfaces.
type scanRunner[S, T any] struct {
	baseRunner[S, T]
	job ScanJob[S, T]
}

func newScanRunner[S, T any](job ScanJob[S, T]) *scanRunner[S, T] {
	r := &scanRunner[S, T]{job: job}
	r.cacheInterfaces(job)
	r.load = job.Load
	return r
}

// Scan creates a pipeline for a ScanJob.
func Scan[S, T any](job ScanJob[S, T], opts ...Option) *Pipeline {
	p := newPipeline(opts...)
	r := newScanRunner(job)
	p.runFn = func(ctx context.Context) error {
		return r.run(ctx, p)
	}
	return p
}

func (r *scanRunner[S, T]) run(ctx context.Context, p *Pipeline) error {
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

	r.extractAndDispatch(ctx, p, srcCh, fs)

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

// extractAndDispatch runs the extraction loop and sends items to transform workers.
func (r *scanRunner[S, T]) extractAndDispatch(
	ctx context.Context,
	p *Pipeline,
	srcCh chan<- S,
	fs *failureSignal,
) {
	if r.beforeExtract != nil {
		r.beforeExtract.BeforeExtract(ctx)
	}

	// Convert push iterator to pull iterator for resilience control
	next, stop := iter.Pull2(r.job.Scan(ctx))
	defer stop()

	for {
		if fs.shouldStop() {
			return
		}

		// Pull next record with resilience (rate limit → circuit breaker → retry)
		var src S
		var extractErr error
		var ok bool

		err := executeWithResilience(ctx, p, StageExtract, func() error {
			src, extractErr, ok = next()
			return extractErr
		})
		if err != nil {
			if r.handleExtractError(ctx, p, err) == ErrorModeFail {
				fs.fail(err)
				return
			}
			continue
		}

		if !ok {
			return // iteration complete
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
