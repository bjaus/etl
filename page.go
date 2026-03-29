package etl

import (
	"context"
	"sync"
)

// pageRunner holds the job and cached interfaces.
type pageRunner[S, T, C comparable] struct {
	baseRunner[S, T]
	job          PageJob[S, T, C]
	checkpointer Checkpointer[C] // cached at construction, not in hot path

	// Cursor tracking for committed checkpoint state.
	cursorMu     sync.RWMutex
	latestCursor C
}

func newPageRunner[S, T, C comparable](job PageJob[S, T, C]) *pageRunner[S, T, C] {
	r := &pageRunner[S, T, C]{job: job}
	r.cacheInterfaces(job)
	r.load = job.Load
	return r
}

// Page creates a pipeline for a PageJob.
func Page[S, T, C comparable](job PageJob[S, T, C], opts ...Option) *Pipeline {
	p := newPipeline(opts...)
	r := newPageRunner(job)

	// Cache typed checkpointer at construction, not in hot path
	if p.cfg.checkpointer != nil {
		r.checkpointer = p.cfg.checkpointer.(Checkpointer[C]) //nolint:forcetypeassert,errcheck // type guaranteed by WithCheckpoint
	}

	p.runFn = func(ctx context.Context) error {
		return r.run(ctx, p)
	}
	return p
}

func (r *pageRunner[S, T, C]) run(ctx context.Context, p *Pipeline) error {
	if err := r.validateTransform(); err != nil {
		return err
	}

	ctx = r.callStart(ctx)

	var err error
	defer func() { r.callStop(ctx, p, err) }()

	// Load checkpoint if configured
	var cursor C
	if r.checkpointer != nil {
		var loadedStats *Stats
		cursor, loadedStats, err = r.checkpointer.Load(ctx)
		if err != nil {
			return err
		}
		if loadedStats != nil {
			p.stats.restore(loadedStats)
		}
		// Initialize cursor tracker with loaded cursor
		r.setCursor(cursor)
	}

	// Start time-based features (report interval, batch timeout)
	timers := startTimers(ctx, p.cfg, r.progressReporter, p.stats)
	defer timers.stop()

	fs := &failureSignal{}

	if r.checkpointer == nil {
		err = r.runStreaming(ctx, p, cursor, fs, timers.flushCh())
	} else {
		err = r.runCheckpointed(ctx, p, cursor, fs, timers.flushCh())
	}

	return finalizeCheckpoint(ctx, p, r.checkpointer, r.getCursor, err)
}

func (r *pageRunner[S, T, C]) runStreaming(
	ctx context.Context,
	p *Pipeline,
	cursor C,
	fs *failureSignal,
	flushCh <-chan struct{},
) error {
	col := buildCollector[T](p.cfg)
	batchCh, loadWg := r.startLoadWorkers(ctx, p, fs)
	srcCh, transformWg := r.startTransformWorkersWithFlush(ctx, p, col, batchCh, fs, flushCh)

	r.pageAndDispatch(ctx, p, srcCh, fs, cursor)

	close(srcCh)
	if err := waitWithTimeout(transformWg, p.cfg.drainTimeout); err != nil {
		return err
	}
	close(batchCh)
	if err := waitWithTimeout(loadWg, p.cfg.drainTimeout); err != nil {
		return err
	}

	return fs.err
}

func (r *pageRunner[S, T, C]) runCheckpointed(
	ctx context.Context,
	p *Pipeline,
	cursor C,
	fs *failureSignal,
	flushCh <-chan struct{},
) error {
	// Checkpoint mutex shared between interval ticker and checkpointEvery triggers.
	var checkpointMu sync.Mutex
	var loadedSinceCheckpoint int64

	// Time-based checkpointing always persists the last committed cursor.
	stopCheckpointTicker := startCheckpointTicker(
		ctx,
		p.cfg.clock,
		p.cfg.checkpointInterval,
		&checkpointMu,
		fs.shouldStop,
		func() {
			r.saveCheckpoint(ctx, p, r.getCursor(), fs)
		},
	)
	defer stopCheckpointTicker()

	if r.beforeExtract != nil {
		r.beforeExtract.BeforeExtract(ctx)
	}

	for !fs.shouldStop() {
		if ctx.Err() != nil {
			fs.fail(ctx.Err())
			break
		}

		// Fetch next page with resilience.
		var res PageResult[S, C]
		pageErr := executeWithResilience(ctx, p, StageExtract, func() error {
			var e error
			res, e = r.job.Page(ctx, cursor)
			return e
		})
		if pageErr != nil {
			if r.handleExtractError(ctx, p, pageErr) == ErrorModeFail {
				fs.fail(pageErr)
			}
			// Skip-mode cannot continue safely without a next cursor.
			break
		}

		if len(res.Records) == 0 {
			break
		}

		loadedBeforePage := p.stats.Loaded()
		if pageErr = r.processPageRecords(ctx, p, res.Records, flushCh); pageErr != nil {
			fs.fail(pageErr)
			break
		}

		// Commit cursor only after the entire page is fully loaded.
		cursor = res.Cursor
		r.setCursor(cursor)

		loadedSinceCheckpoint += p.stats.Loaded() - loadedBeforePage
		for p.cfg.checkpointEvery > 0 && loadedSinceCheckpoint >= int64(p.cfg.checkpointEvery) {
			checkpointMu.Lock()
			r.saveCheckpoint(ctx, p, r.getCursor(), fs)
			checkpointMu.Unlock()
			if fs.shouldStop() {
				break
			}
			loadedSinceCheckpoint -= int64(p.cfg.checkpointEvery)
		}

		var zero C
		if cursor == zero {
			break
		}
	}

	return fs.err
}

// processPageRecords transforms and loads a single page worth of records.
// It completes all in-flight work before returning.
func (r *pageRunner[S, T, C]) processPageRecords(
	ctx context.Context,
	p *Pipeline,
	records []S,
	flushCh <-chan struct{},
) error {
	col := buildCollector[T](p.cfg)
	fs := &failureSignal{}
	batchCh, loadWg := r.startLoadWorkers(ctx, p, fs)
	srcCh, transformWg := r.startTransformWorkersWithFlush(ctx, p, col, batchCh, fs, flushCh)

	for _, src := range records {
		if fs.shouldStop() {
			break
		}
		if !r.processExtracted(ctx, p, src) {
			continue
		}
		if dispatch(ctx, srcCh, src) {
			fs.fail(ctx.Err())
			break
		}
		r.reportProgress(ctx, p)
	}

	close(srcCh)
	if err := waitWithTimeout(transformWg, p.cfg.drainTimeout); err != nil {
		fs.fail(err)
	}
	close(batchCh)
	if err := waitWithTimeout(loadWg, p.cfg.drainTimeout); err != nil {
		fs.fail(err)
	}

	return fs.err
}

// pageAndDispatch fetches pages and sends items to transform workers.
func (r *pageRunner[S, T, C]) pageAndDispatch(
	ctx context.Context,
	p *Pipeline,
	srcCh chan<- S,
	fs *failureSignal,
	cursor C,
) {
	if r.beforeExtract != nil {
		r.beforeExtract.BeforeExtract(ctx)
	}

	for {
		if fs.shouldStop() {
			return
		}

		// Check context before fetching page
		select {
		case <-ctx.Done():
			fs.fail(ctx.Err())
			return
		default:
		}

		// Wrap page fetch with resilience (rate limit → circuit breaker → retry)
		var res PageResult[S, C]
		err := executeWithResilience(ctx, p, StageExtract, func() error {
			var e error
			res, e = r.job.Page(ctx, cursor)
			return e
		})
		if err != nil {
			if r.handleExtractError(ctx, p, err) == ErrorModeFail {
				fs.fail(err)
				return
			}
			// Skip this page on non-fatal error, but we can't continue
			// since we don't have a valid cursor for the next page
			return
		}

		// Empty page signals completion
		if len(res.Records) == 0 {
			return
		}

		// Process records in the page
		for _, src := range res.Records {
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

		// Update cursor for next page
		cursor = res.Cursor

		// Track cursor for epoch-based checkpointing (checkpoint after load)
		r.setCursor(cursor)

		// Zero cursor signals completion
		var zero C
		if cursor == zero {
			return
		}
	}
}

// saveCheckpoint saves the current cursor and stats with retry support.
func (r *pageRunner[S, T, C]) saveCheckpoint(ctx context.Context, p *Pipeline, cursor C, fs *failureSignal) {
	if r.beforeCheckpoint != nil {
		r.beforeCheckpoint.BeforeCheckpoint(ctx)
	}

	err := executeCheckpointWithRetry(ctx, p.cfg, func() error {
		return r.checkpointer.Save(ctx, cursor, p.stats)
	})
	if err != nil {
		if r.handleCheckpointError(ctx, p, err) == ErrorModeFail {
			fs.fail(err)
		}
		return
	}

	if r.afterCheckpoint != nil {
		r.afterCheckpoint.AfterCheckpoint(ctx)
	}
}

// handleCheckpointError uses cached handlers.
func (r *pageRunner[S, T, C]) handleCheckpointError(ctx context.Context, p *Pipeline, err error) ErrorMode {
	p.stats.incErrors()

	if r.checkpointErrorHandler != nil {
		return r.checkpointErrorHandler.OnCheckpointError(ctx, err)
	}

	// Default: fail on checkpoint errors (fail-safe)
	return ErrorModeFail
}

// setCursor updates the latest committed cursor (thread-safe).
func (r *pageRunner[S, T, C]) setCursor(cursor C) {
	r.cursorMu.Lock()
	r.latestCursor = cursor
	r.cursorMu.Unlock()
}

// getCursor returns the latest committed cursor (thread-safe).
func (r *pageRunner[S, T, C]) getCursor() C {
	r.cursorMu.RLock()
	defer r.cursorMu.RUnlock()
	return r.latestCursor
}
