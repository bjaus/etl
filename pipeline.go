package etl

import (
	"context"

	"github.com/bjaus/etl/batch"
)

// Pipeline orchestrates the ETL flow.
type Pipeline struct {
	cfg   *config
	stats *Stats

	// Populated by constructors (Scan, Fetch, Seek, Page)
	runFn func(context.Context) error
}

// Run executes the pipeline.
func (p *Pipeline) Run(ctx context.Context) error {
	if err := p.cfg.validate(); err != nil {
		return err
	}
	p.stats = &Stats{}
	return p.runFn(ctx)
}

// Stats returns the current statistics.
func (p *Pipeline) Stats() *Stats {
	return p.stats
}

func newPipeline(opts ...Option) *Pipeline {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(cfg)
	}
	return &Pipeline{cfg: cfg, stats: &Stats{}}
}

// buildCollector creates the batch collector from config.
// If factory is set, returns nil (workers call factory directly).
// If transformWorkers > 1 and collector is shared, wraps with batch.Safe().
func buildCollector[T any](cfg *config) batch.Collector[T] {
	// Factory mode: each worker creates its own collector
	if cfg.collectorFactory != nil {
		return nil
	}

	// Shared collector mode
	var col batch.Collector[T]
	switch {
	case cfg.collector != nil:
		col = cfg.collector.(batch.Collector[T]) //nolint:forcetypeassert,errcheck // type guaranteed by WithBatchCollector
	case cfg.batchSize > 0:
		col = batch.Simple[T](cfg.batchSize)
	default:
		col = batch.Simple[T](1)
	}

	// Wrap with Safe() if multiple workers share the collector.
	// Safe() is smart: returns unchanged if collector implements ThreadSafe.
	if cfg.transformWorkers > 1 {
		col = batch.Safe(col)
	}

	return col
}

// createWorkerCollector returns a collector for a single worker.
// Called when using factory mode.
func createWorkerCollector[T any](cfg *config) batch.Collector[T] {
	if cfg.collectorFactory != nil {
		factory := cfg.collectorFactory.(func() batch.Collector[T]) //nolint:forcetypeassert,errcheck // type guaranteed by WithBatchCollectorFactory
		return factory()
	}
	return nil
}

// defaultErrorMode returns the default error mode when no handler is configured.
func (p *Pipeline) defaultErrorMode() ErrorMode {
	return ErrorModeFail
}

// resolveRetrier returns stage-specific or global retrier.
func (p *Pipeline) resolveRetrier(stage Stage) Retrier {
	switch stage {
	case StageExtract:
		if p.cfg.extractRetrier != nil {
			return p.cfg.extractRetrier
		}
	case StageTransform:
		if p.cfg.transformRetrier != nil {
			return p.cfg.transformRetrier
		}
	case StageLoad:
		if p.cfg.loadRetrier != nil {
			return p.cfg.loadRetrier
		}
	}
	return p.cfg.retrier
}

// resolveRateLimiter returns stage-specific or global rate limiter.
func (p *Pipeline) resolveRateLimiter(stage Stage) RateLimiter {
	switch stage {
	case StageExtract:
		if p.cfg.extractRateLimiter != nil {
			return p.cfg.extractRateLimiter
		}
	case StageTransform:
		if p.cfg.transformRateLimiter != nil {
			return p.cfg.transformRateLimiter
		}
	case StageLoad:
		if p.cfg.loadRateLimiter != nil {
			return p.cfg.loadRateLimiter
		}
	}
	return p.cfg.rateLimiter
}

// resolveCircuitBreaker returns stage-specific or global circuit breaker.
func (p *Pipeline) resolveCircuitBreaker(stage Stage) CircuitBreaker {
	switch stage {
	case StageExtract:
		if p.cfg.extractCircuitBreaker != nil {
			return p.cfg.extractCircuitBreaker
		}
	case StageTransform:
		if p.cfg.transformCircuitBreaker != nil {
			return p.cfg.transformCircuitBreaker
		}
	case StageLoad:
		if p.cfg.loadCircuitBreaker != nil {
			return p.cfg.loadCircuitBreaker
		}
	}
	return p.cfg.circuitBreaker
}
