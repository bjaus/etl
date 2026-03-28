package resilience

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

// RampingCurve defines predefined ramping curve types.
type RampingCurve int

const (
	// RampingCurveLinear provides linear interpolation: rate = min + (max - min) * progress
	RampingCurveLinear RampingCurve = iota
	// RampingCurveExponential provides exponential growth: rate = min * (max/min)^progress
	RampingCurveExponential
	// RampingCurveStepped provides discrete step transitions
	RampingCurveStepped
	// RampingCurveEaseIn starts slow and accelerates (quadratic: p²)
	RampingCurveEaseIn
	// RampingCurveEaseOut starts fast and decelerates (quadratic: 1-(1-p)²)
	RampingCurveEaseOut
	// RampingCurveEaseInOut starts slow, speeds up, then slows down (S-curve)
	RampingCurveEaseInOut
)

// CurveFunc takes progress (0.0 to 1.0) and returns a rate multiplier (0.0 to 1.0)
// where 0.0 = minRate and 1.0 = maxRate.
type CurveFunc func(progress float64) float64

// RampingRateLimiter implements [etl.RateLimiter] with gradual rate increase.
// It wraps a TokenBucketLimiter and dynamically adjusts its rate over time.
//
// Use this for warming up caches, avoiding thundering herd problems, and
// gently increasing load on downstream systems.
type RampingRateLimiter struct {
	underlying *TokenBucketLimiter

	minRate   float64
	maxRate   float64
	duration  time.Duration
	curve     RampingCurve
	curveFunc CurveFunc
	baseBurst int
	steps     int
	onChange  func(float64)

	startOnce sync.Once
	startTime time.Time
	clock     Clock

	mu       sync.RWMutex
	lastRate float64
}

// Clock is an interface for time operations, exported for testing.
type Clock interface {
	Now() time.Time
}

type defaultClock struct{}

func (defaultClock) Now() time.Time { return time.Now() }

// RampingOption configures a RampingRateLimiter.
type RampingOption func(*rampingConfig)

type rampingConfig struct {
	curve     RampingCurve
	curveFunc CurveFunc
	burst     int
	steps     int
	onChange  func(float64)
	clock     Clock
}

// WithRampingCurve sets a predefined ramping curve.
func WithRampingCurve(c RampingCurve) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.curve = c
	}
}

// WithRampingCurveFunc sets a custom curve function for advanced use cases.
func WithRampingCurveFunc(fn CurveFunc) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.curveFunc = fn
	}
}

// WithRampingBurst sets the burst capacity at maximum rate.
// Burst scales proportionally with rate during ramping.
func WithRampingBurst(n int) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.burst = n
	}
}

// WithRampingSteps sets the number of discrete steps for the Stepped curve.
// Defaults to 4 if not specified.
func WithRampingSteps(n int) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.steps = n
	}
}

// WithRampingOnRateChange sets a callback that is invoked when the rate changes.
func WithRampingOnRateChange(fn func(rate float64)) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.onChange = fn
	}
}

// WithRampingClockForTesting sets the clock for testing.
func WithRampingClockForTesting(c Clock) RampingOption {
	return func(cfg *rampingConfig) {
		cfg.clock = c
	}
}

// NewRampingRateLimiter creates a rate limiter that gradually increases
// from minRate to maxRate over the specified duration.
//
// The ramping timer starts on the first Wait() call, not at construction time.
func NewRampingRateLimiter(minRate, maxRate float64, duration time.Duration, opts ...RampingOption) (*RampingRateLimiter, error) {
	if minRate <= 0 {
		return nil, fmt.Errorf("%w: minRate must be positive", ErrInvalidArgument)
	}
	if maxRate <= minRate {
		return nil, fmt.Errorf("%w: maxRate must be greater than minRate", ErrInvalidArgument)
	}
	if duration <= 0 {
		return nil, fmt.Errorf("%w: duration must be positive", ErrInvalidArgument)
	}

	cfg := &rampingConfig{
		curve: RampingCurveLinear,
		steps: 4,
		clock: defaultClock{},
	}
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.steps <= 0 {
		return nil, fmt.Errorf("%w: steps must be positive", ErrInvalidArgument)
	}
	if cfg.burst < 0 {
		return nil, fmt.Errorf("%w: burst must be non-negative", ErrInvalidArgument)
	}

	// Calculate initial burst (scales proportionally with rate)
	initialBurst := 1
	if cfg.burst > 0 {
		initialBurst = int(math.Ceil(float64(cfg.burst) * minRate / maxRate))
		if initialBurst < 1 {
			initialBurst = 1
		}
	}

	underlying, err := NewTokenBucketLimiter(minRate, initialBurst)
	if err != nil {
		return nil, err
	}

	return &RampingRateLimiter{
		underlying: underlying,
		minRate:    minRate,
		maxRate:    maxRate,
		duration:   duration,
		curve:      cfg.curve,
		curveFunc:  cfg.curveFunc,
		baseBurst:  cfg.burst,
		steps:      cfg.steps,
		onChange:   cfg.onChange,
		clock:      cfg.clock,
		lastRate:   minRate,
	}, nil
}

// Wait blocks until the rate limiter allows an event or the context is canceled.
// The ramping timer starts on the first call to Wait.
func (r *RampingRateLimiter) Wait(ctx context.Context) error {
	r.startOnce.Do(func() {
		r.mu.Lock()
		r.startTime = r.clock.Now()
		r.mu.Unlock()
	})

	r.updateRate()

	return r.underlying.Wait(ctx)
}

// CurrentRate returns the current rate limit.
func (r *RampingRateLimiter) CurrentRate() float64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastRate
}

// Progress returns the ramping progress from 0.0 (start) to 1.0 (complete).
func (r *RampingRateLimiter) Progress() float64 {
	r.mu.RLock()
	startTime := r.startTime
	r.mu.RUnlock()

	if startTime.IsZero() {
		return 0
	}

	elapsed := r.clock.Now().Sub(startTime)
	progress := float64(elapsed) / float64(r.duration)
	if progress > 1 {
		progress = 1
	}
	if progress < 0 {
		progress = 0
	}
	return progress
}

// IsRampComplete returns true if the rate has reached maximum.
func (r *RampingRateLimiter) IsRampComplete() bool {
	return r.Progress() >= 1
}

// Reset restarts the ramping process from the beginning.
func (r *RampingRateLimiter) Reset() {
	r.mu.Lock()
	r.startTime = time.Time{}
	r.lastRate = r.minRate
	r.mu.Unlock()

	// Reset startOnce so it triggers again
	r.startOnce = sync.Once{}

	// Reset underlying limiter to min rate
	r.underlying.SetLimit(r.minRate)
	initialBurst := 1
	if r.baseBurst > 0 {
		initialBurst = int(math.Ceil(float64(r.baseBurst) * r.minRate / r.maxRate))
		if initialBurst < 1 {
			initialBurst = 1
		}
	}
	r.underlying.SetBurst(initialBurst)
}

// updateRate calculates and applies the current rate based on elapsed time.
func (r *RampingRateLimiter) updateRate() {
	progress := r.Progress()
	multiplier := r.calculateMultiplier(progress)
	newRate := r.minRate + (r.maxRate-r.minRate)*multiplier

	r.mu.Lock()
	previousRate := r.lastRate
	r.lastRate = newRate
	r.mu.Unlock()

	// Only update if rate changed meaningfully (avoid floating point noise)
	if math.Abs(newRate-previousRate) > 0.001 {
		r.underlying.SetLimit(newRate)

		// Scale burst proportionally (always at least 1)
		if r.baseBurst > 0 {
			burstRatio := newRate / r.maxRate
			newBurst := int(math.Ceil(float64(r.baseBurst) * burstRatio))
			if newBurst < 1 {
				newBurst = 1
			}
			r.underlying.SetBurst(newBurst)
		}

		if r.onChange != nil {
			r.onChange(newRate)
		}
	}
}

// calculateMultiplier returns a value from 0.0 to 1.0 based on progress and curve.
func (r *RampingRateLimiter) calculateMultiplier(progress float64) float64 {
	// Custom curve function takes precedence
	if r.curveFunc != nil {
		m := r.curveFunc(progress)
		if m < 0 {
			m = 0
		}
		if m > 1 {
			m = 1
		}
		return m
	}

	switch r.curve {
	case RampingCurveExponential:
		if r.minRate <= 0 {
			return progress // fallback to linear if minRate is invalid
		}
		ratio := r.maxRate / r.minRate
		rateVal := r.minRate * math.Pow(ratio, progress)
		return (rateVal - r.minRate) / (r.maxRate - r.minRate)

	case RampingCurveStepped:
		if r.steps <= 0 {
			return progress
		}
		step := int(progress * float64(r.steps))
		if step >= r.steps {
			step = r.steps
		}
		return float64(step) / float64(r.steps)

	case RampingCurveEaseIn:
		return progress * progress

	case RampingCurveEaseOut:
		return 1 - (1-progress)*(1-progress)

	case RampingCurveEaseInOut:
		return progress * progress * (3 - 2*progress)

	default: // RampingCurveLinear
		return progress
	}
}
