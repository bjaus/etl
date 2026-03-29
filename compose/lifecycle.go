package compose

import (
	"context"
	"log/slog"
	"time"

	"github.com/bjaus/etl"
)

// Lifecycle implements [etl.Starter] and [etl.Stopper] with timing tracking.
//
// Embed in your job struct:
//
//	type MyJob struct {
//	    compose.Lifecycle
//	}
type Lifecycle struct {
	OnStart func(ctx context.Context)
	OnStop  func(ctx context.Context, stats *etl.Stats, err error, duration time.Duration)

	startTime time.Time
}

func (l *Lifecycle) Start(ctx context.Context) context.Context {
	l.startTime = time.Now()
	if l.OnStart != nil {
		l.OnStart(ctx)
	}
	return ctx
}

func (l *Lifecycle) Stop(ctx context.Context, stats *etl.Stats, err error) {
	duration := time.Duration(0)
	if !l.startTime.IsZero() {
		duration = time.Since(l.startTime)
	}
	if l.OnStop != nil {
		l.OnStop(ctx, stats, err, duration)
	}
}

// StartTime returns when Start was called.
func (l *Lifecycle) StartTime() time.Time {
	return l.startTime
}

// Duration returns the elapsed time since Start was called.
// Returns 0 if Start hasn't been called yet.
func (l *Lifecycle) Duration() time.Duration {
	if l.startTime.IsZero() {
		return 0
	}
	return time.Since(l.startTime)
}

// LifecycleWithLog returns a Lifecycle that logs start and stop with stats.
func LifecycleWithLog(logger *slog.Logger) *Lifecycle {
	return &Lifecycle{
		OnStart: func(ctx context.Context) {
			logger.InfoContext(ctx, "pipeline starting")
		},
		OnStop: func(ctx context.Context, stats *etl.Stats, err error, duration time.Duration) {
			if err != nil {
				logger.ErrorContext(ctx, "pipeline failed",
					"error", err,
					"duration", duration,
					"extracted", stats.Extracted(),
					"filtered", stats.Filtered(),
					"transformed", stats.Transformed(),
					"loaded", stats.Loaded(),
					"errors", stats.Errors(),
				)
			} else {
				logger.InfoContext(ctx, "pipeline completed",
					"duration", duration,
					"extracted", stats.Extracted(),
					"filtered", stats.Filtered(),
					"transformed", stats.Transformed(),
					"loaded", stats.Loaded(),
					"errors", stats.Errors(),
				)
			}
		},
	}
}

// LifecycleWithCallback returns a Lifecycle that calls a function on stop.
func LifecycleWithCallback(onStop func(ctx context.Context, stats *etl.Stats, err error, duration time.Duration)) *Lifecycle {
	return &Lifecycle{
		OnStop: onStop,
	}
}
