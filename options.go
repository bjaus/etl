package etl

import (
	"fmt"
	"time"

	"github.com/bjaus/etl/batch"
)

// Option configures a Pipeline.
type Option func(*config)

type config struct {
	// Batching
	batchSize        int
	batchTimeout     time.Duration
	collector        any // batch.Collector[T] - shared across workers
	collectorFactory any // func() batch.Collector[T] - per-worker

	// Concurrency
	transformWorkers int
	loadWorkers      int

	// Graceful shutdown
	drainTimeout time.Duration

	// Progress
	reportEvery    int
	reportInterval time.Duration

	// Resilience
	retrier          Retrier
	extractRetrier   Retrier
	transformRetrier Retrier
	loadRetrier      Retrier

	rateLimiter          RateLimiter
	extractRateLimiter   RateLimiter
	transformRateLimiter RateLimiter
	loadRateLimiter      RateLimiter

	circuitBreaker          CircuitBreaker
	extractCircuitBreaker   CircuitBreaker
	transformCircuitBreaker CircuitBreaker
	loadCircuitBreaker      CircuitBreaker

	// Checkpoint resilience
	checkpointRetrier Retrier

	// Panic recovery
	panicRecovery bool

	// Checkpointing
	checkpointer       any // Checkpointer[C]
	checkpointEvery    int
	checkpointInterval time.Duration

	// Internal
	clock clock
}

func defaultConfig() *config {
	return &config{
		batchSize:        1,
		transformWorkers: 1,
		loadWorkers:      1,
		clock:            realClock{},
	}
}

// validate checks that config values are valid.
// Returns a wrapped ErrInvalidConfig if validation fails.
func (c *config) validate() error {
	if c.batchSize < 1 {
		return fmt.Errorf("%w: batchSize must be at least 1", ErrInvalidConfig)
	}
	if c.transformWorkers < 1 {
		return fmt.Errorf("%w: transformWorkers must be at least 1", ErrInvalidConfig)
	}
	if c.loadWorkers < 1 {
		return fmt.Errorf("%w: loadWorkers must be at least 1", ErrInvalidConfig)
	}
	if c.drainTimeout < 0 {
		return fmt.Errorf("%w: drainTimeout cannot be negative", ErrInvalidConfig)
	}
	// Checkpoint validation
	hasCheckpointTrigger := c.checkpointEvery > 0 || c.checkpointInterval > 0
	if c.checkpointer != nil && !hasCheckpointTrigger {
		return fmt.Errorf("%w: checkpointer requires WithCheckpointEvery or WithCheckpointInterval", ErrInvalidConfig)
	}
	if hasCheckpointTrigger && c.checkpointer == nil {
		return fmt.Errorf("%w: WithCheckpointEvery/WithCheckpointInterval requires WithCheckpointer", ErrInvalidConfig)
	}
	if c.checkpointInterval < 0 {
		return fmt.Errorf("%w: checkpointInterval cannot be negative", ErrInvalidConfig)
	}
	return nil
}

// ----------------------------------------------------------------------------
// Batching Options
// ----------------------------------------------------------------------------

// WithBatchSize sets the number of records per batch.
func WithBatchSize(size int) Option {
	return func(c *config) { c.batchSize = size }
}

// WithBatchTimeout sets the maximum time to wait before flushing a partial batch.
func WithBatchTimeout(d time.Duration) Option {
	return func(c *config) { c.batchTimeout = d }
}

// WithBatchBytes creates a size-based collector that flushes when byte limit is reached.
func WithBatchBytes[T any](maxBytes int, sizer func(T) int) Option {
	return func(c *config) {
		c.collector = batch.Sized(maxBytes, sizer)
	}
}

// WithBatchGrouping creates a grouped collector that batches by key.
func WithBatchGrouping[T any, K comparable](size int, keyFn func(T) K) Option {
	return func(c *config) {
		c.collector = batch.Grouped(size, keyFn)
	}
}

// WithBatchCollector sets a shared collector for all transform workers.
// If transformWorkers > 1, the collector is automatically wrapped with
// batch.Safe() unless it implements batch.ThreadSafe.
func WithBatchCollector[T any](col batch.Collector[T]) Option {
	return func(c *config) { c.collector = col }
}

// WithBatchCollectorFactory provides a factory to create per-worker collectors.
// Each transform worker gets its own collector, avoiding thread safety overhead.
// Use this for maximum performance with multiple transform workers.
// Do not use with Striped collectors (they're designed for sharing).
func WithBatchCollectorFactory[T any](factory func() batch.Collector[T]) Option {
	return func(c *config) { c.collectorFactory = factory }
}

// ----------------------------------------------------------------------------
// Concurrency Options
// ----------------------------------------------------------------------------

// WithTransformWorkers sets the number of concurrent transform workers.
func WithTransformWorkers(n int) Option {
	return func(c *config) { c.transformWorkers = n }
}

// WithLoadWorkers sets the number of concurrent load workers.
func WithLoadWorkers(n int) Option {
	return func(c *config) { c.loadWorkers = n }
}

// ----------------------------------------------------------------------------
// Graceful Shutdown
// ----------------------------------------------------------------------------

// WithDrainTimeout sets how long to wait for in-flight work during shutdown.
// When context is cancelled, the pipeline stops extracting and waits for
// transform and load workers to finish processing.
//
// Behavior:
//   - 0 (default): wait indefinitely for workers to finish
//   - > 0: wait up to the specified duration, return ErrDrainTimeout if exceeded
func WithDrainTimeout(d time.Duration) Option {
	return func(c *config) { c.drainTimeout = d }
}

// ----------------------------------------------------------------------------
// Progress Options
// ----------------------------------------------------------------------------

// WithReportEvery triggers progress reporting every n records.
func WithReportEvery(n int) Option {
	return func(c *config) { c.reportEvery = n }
}

// WithReportInterval triggers progress reporting at time intervals.
func WithReportInterval(d time.Duration) Option {
	return func(c *config) { c.reportInterval = d }
}

// ----------------------------------------------------------------------------
// Panic Recovery
// ----------------------------------------------------------------------------

// WithPanicRecovery enables panic recovery in pipeline stages.
func WithPanicRecovery() Option {
	return func(c *config) { c.panicRecovery = true }
}

// ----------------------------------------------------------------------------
// Resilience Options
// ----------------------------------------------------------------------------

// WithRetrier sets the default retrier for all stages.
func WithRetrier(r Retrier) Option {
	return func(c *config) { c.retrier = r }
}

// WithExtractRetrier sets the retrier for extract stage.
func WithExtractRetrier(r Retrier) Option {
	return func(c *config) { c.extractRetrier = r }
}

// WithTransformRetrier sets the retrier for transform stage.
func WithTransformRetrier(r Retrier) Option {
	return func(c *config) { c.transformRetrier = r }
}

// WithLoadRetrier sets the retrier for load stage.
func WithLoadRetrier(r Retrier) Option {
	return func(c *config) { c.loadRetrier = r }
}

// WithRateLimiter sets the default rate limiter for all stages.
func WithRateLimiter(rl RateLimiter) Option {
	return func(c *config) { c.rateLimiter = rl }
}

// WithExtractRateLimiter sets the rate limiter for extract stage.
func WithExtractRateLimiter(rl RateLimiter) Option {
	return func(c *config) { c.extractRateLimiter = rl }
}

// WithTransformRateLimiter sets the rate limiter for transform stage.
func WithTransformRateLimiter(rl RateLimiter) Option {
	return func(c *config) { c.transformRateLimiter = rl }
}

// WithLoadRateLimiter sets the rate limiter for load stage.
func WithLoadRateLimiter(rl RateLimiter) Option {
	return func(c *config) { c.loadRateLimiter = rl }
}

// WithCircuitBreaker sets the default circuit breaker for all stages.
func WithCircuitBreaker(cb CircuitBreaker) Option {
	return func(c *config) { c.circuitBreaker = cb }
}

// WithExtractCircuitBreaker sets the circuit breaker for extract stage.
func WithExtractCircuitBreaker(cb CircuitBreaker) Option {
	return func(c *config) { c.extractCircuitBreaker = cb }
}

// WithTransformCircuitBreaker sets the circuit breaker for transform stage.
func WithTransformCircuitBreaker(cb CircuitBreaker) Option {
	return func(c *config) { c.transformCircuitBreaker = cb }
}

// WithLoadCircuitBreaker sets the circuit breaker for load stage.
func WithLoadCircuitBreaker(cb CircuitBreaker) Option {
	return func(c *config) { c.loadCircuitBreaker = cb }
}

// WithCheckpointRetrier sets the retrier for checkpoint operations.
// Falls back to global retrier if not set.
func WithCheckpointRetrier(r Retrier) Option {
	return func(c *config) { c.checkpointRetrier = r }
}

// ----------------------------------------------------------------------------
// Checkpointing
// ----------------------------------------------------------------------------

// WithCheckpointer sets the checkpointer for resumable jobs (SeekJob, PageJob).
// Must be combined with WithCheckpointEvery or WithCheckpointInterval to trigger saves.
func WithCheckpointer[C comparable](cp Checkpointer[C]) Option {
	return func(c *config) { c.checkpointer = cp }
}

// WithCheckpointEvery saves a checkpoint every n records loaded.
// Requires WithCheckpointer to be set.
func WithCheckpointEvery(n int) Option {
	return func(c *config) { c.checkpointEvery = n }
}

// WithCheckpointInterval saves a checkpoint at time intervals within each epoch.
// Requires WithCheckpointer to be set.
func WithCheckpointInterval(d time.Duration) Option {
	return func(c *config) { c.checkpointInterval = d }
}
