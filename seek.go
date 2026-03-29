package etl

import (
	"context"
	"iter"
	"sync"
	"sync/atomic"
)

// seekRunner holds the job and cached interfaces.
type seekRunner[S, T, C comparable] struct {
	baseRunner[S, T]
	job          SeekJob[S, T, C]
	checkpointer Checkpointer[C] // cached at construction, not in hot path

	// Cursor tracking for epoch-based checkpointing
	cursorMu     sync.RWMutex
	latestCursor C
}

func newSeekRunner[S, T, C comparable](job SeekJob[S, T, C]) *seekRunner[S, T, C] {
	r := &seekRunner[S, T, C]{job: job}
	r.cacheInterfaces(job)
	r.load = job.Load
	return r
}

// Seek creates a pipeline for a SeekJob.
func Seek[S, T, C comparable](job SeekJob[S, T, C], opts ...Option) *Pipeline {
	p := newPipeline(opts...)
	r := newSeekRunner(job)

	// Cache typed checkpointer at construction, not in hot path
	if p.cfg.checkpointer != nil {
		r.checkpointer = p.cfg.checkpointer.(Checkpointer[C]) //nolint:forcetypeassert,errcheck // type guaranteed by WithCheckpoint
	}

	p.runFn = func(ctx context.Context) error {
		return r.run(ctx, p)
	}
	return p
}

func (r *seekRunner[S, T, C]) run(ctx context.Context, p *Pipeline) error {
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

	col := buildCollector[T](p.cfg)
	fs := &failureSignal{}

	// Checkpoint mutex shared between load workers and checkpoint interval ticker
	var checkpointMu sync.Mutex

	// Start checkpoint interval ticker if configured
	stopCheckpointTicker := startCheckpointTicker(ctx, p.cfg.clock, p.cfg.checkpointInterval, &checkpointMu, fs.shouldStop, func() {
		latestCursor := r.getCursor()
		r.saveCheckpoint(ctx, p, latestCursor, fs)
	})
	defer stopCheckpointTicker()

	// Use epoch-based load workers that checkpoint after load (not during extraction)
	batchCh, loadWg := r.startCheckpointingLoadWorkersWithMu(ctx, p, fs, &checkpointMu)
	srcCh, transformWg := r.startTransformWorkersWithFlush(ctx, p, col, batchCh, fs, timers.flushCh())

	r.seekAndDispatch(ctx, p, srcCh, fs, cursor)

	close(srcCh)
	if err = waitWithTimeout(transformWg, p.cfg.drainTimeout); err != nil {
		return err
	}
	close(batchCh)
	if err = waitWithTimeout(loadWg, p.cfg.drainTimeout); err != nil {
		return err
	}

	err = fs.err

	return finalizeCheckpoint(ctx, p, r.checkpointer, r.getCursor, err)
}

// startCheckpointingLoadWorkersWithMu creates load workers with a shared checkpoint mutex.
func (r *seekRunner[S, T, C]) startCheckpointingLoadWorkersWithMu(
	ctx context.Context,
	p *Pipeline,
	fs *failureSignal,
	checkpointMu *sync.Mutex,
) (chan []T, *sync.WaitGroup) {
	batchCh := make(chan []T, p.cfg.loadWorkers)
	var wg sync.WaitGroup

	// Track records loaded since last checkpoint (shared across workers)
	var loadedSinceCheckpoint atomic.Int64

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
					continue
				}

				// Epoch-based checkpointing: trigger after load completes
				if r.checkpointer != nil && p.cfg.checkpointEvery > 0 {
					count := loadedSinceCheckpoint.Add(int64(len(b)))
					for count >= int64(p.cfg.checkpointEvery) {
						checkpointMu.Lock()
						cursor := r.getCursor()
						r.saveCheckpoint(ctx, p, cursor, fs)
						checkpointMu.Unlock()
						if fs.shouldStop() {
							break
						}
						count = loadedSinceCheckpoint.Add(-int64(p.cfg.checkpointEvery))
					}
				}
			}
		}()
	}

	return batchCh, &wg
}

// seekAndDispatch runs the seek loop and sends items to transform workers.
func (r *seekRunner[S, T, C]) seekAndDispatch(
	ctx context.Context,
	p *Pipeline,
	srcCh chan<- S,
	fs *failureSignal,
	cursor C,
) {
	if r.beforeExtract != nil {
		r.beforeExtract.BeforeExtract(ctx)
	}

	// Convert push iterator to pull iterator for resilience control
	next, stop := iter.Pull2(r.job.Seek(ctx, cursor))
	defer stop()

	for {
		if fs.shouldStop() {
			return
		}

		var res SeekResult[S, C]
		var extractErr error
		var ok bool

		err := executeWithResilience(ctx, p, StageExtract, func() error {
			res, extractErr, ok = next()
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

		cursor = res.Cursor

		// Track cursor for epoch-based checkpointing (checkpoint after load)
		r.setCursor(cursor)

		if !r.processExtracted(ctx, p, res.Record) {
			continue // Filtered out
		}

		if dispatch(ctx, srcCh, res.Record) {
			fs.fail(ctx.Err())
			return
		}

		r.reportProgress(ctx, p)
	}
}

// setCursor updates the latest extracted cursor (thread-safe).
func (r *seekRunner[S, T, C]) setCursor(cursor C) {
	r.cursorMu.Lock()
	r.latestCursor = cursor
	r.cursorMu.Unlock()
}

// getCursor returns the latest extracted cursor (thread-safe).
func (r *seekRunner[S, T, C]) getCursor() C {
	r.cursorMu.RLock()
	defer r.cursorMu.RUnlock()
	return r.latestCursor
}

// saveCheckpoint saves the current cursor and stats with retry support.
func (r *seekRunner[S, T, C]) saveCheckpoint(ctx context.Context, p *Pipeline, cursor C, fs *failureSignal) {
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
func (r *seekRunner[S, T, C]) handleCheckpointError(ctx context.Context, p *Pipeline, err error) ErrorMode {
	p.stats.incErrors()

	if r.checkpointErrorHandler != nil {
		return r.checkpointErrorHandler.OnCheckpointError(ctx, err)
	}

	// Default: fail on checkpoint errors (fail-safe)
	return ErrorModeFail
}
