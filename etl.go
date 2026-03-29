package etl

import (
	"errors"
	"sync/atomic"
	"time"
)

// Sentinel errors for pipeline-level conditions.
// Use errors.Is to check, wrap with fmt.Errorf or errors.Join.
var (
	ErrCircuitOpen   = errors.New("circuit breaker open")
	ErrDrainTimeout  = errors.New("drain timeout exceeded")
	ErrInvalidConfig = errors.New("invalid configuration")
	ErrPanic         = errors.New("panic recovered")
	ErrStopped       = errors.New("pipeline stopped")
)

// Stage represents a pipeline stage.
type Stage string

const (
	StageExtract   Stage = "extract"
	StageTransform Stage = "transform"
	StageLoad      Stage = "load"
)

// ErrorMode determines how errors are handled.
type ErrorMode int

const (
	ErrorModeFail       ErrorMode = iota // Stop pipeline (default)
	ErrorModeSkip                        // Skip record, continue
	ErrorModeDeadLetter                  // Send to DLQ, then skip
)

// Stats holds pipeline execution statistics.
// Contains only cumulative counters that can be checkpointed and restored.
// Timing is excluded; jobs track per-run timing in Start/Stop hooks.
type Stats struct {
	extracted   atomic.Int64
	filtered    atomic.Int64
	transformed atomic.Int64
	loaded      atomic.Int64
	errors      atomic.Int64
}

func (s *Stats) Extracted() int64 { return s.extracted.Load() }

func (s *Stats) Filtered() int64 { return s.filtered.Load() }

func (s *Stats) Transformed() int64 { return s.transformed.Load() }

func (s *Stats) Loaded() int64 { return s.loaded.Load() }

func (s *Stats) Errors() int64 { return s.errors.Load() }

func (s *Stats) incExtracted() { s.extracted.Add(1) }

func (s *Stats) incFiltered() { s.filtered.Add(1) }

func (s *Stats) incTransformed(n int64) { s.transformed.Add(n) }

func (s *Stats) incLoaded(n int64) { s.loaded.Add(n) }

func (s *Stats) incErrors() { s.errors.Add(1) }

func (s *Stats) restore(other *Stats) {
	s.extracted.Store(other.extracted.Load())
	s.filtered.Store(other.filtered.Load())
	s.transformed.Store(other.transformed.Load())
	s.loaded.Store(other.loaded.Load())
	s.errors.Store(other.errors.Load())
}

// clock provides time operations (internal use only).
type clock interface {
	Now() time.Time
	NewTicker(d time.Duration) ticker
}

// ticker abstracts time.Ticker.
type ticker interface {
	C() <-chan time.Time
	Stop()
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTicker(d time.Duration) ticker {
	return &realTicker{time.NewTicker(d)}
}

type realTicker struct{ *time.Ticker }

func (t *realTicker) C() <-chan time.Time { return t.Ticker.C }
