package compose

import (
	"context"
	"time"

	"github.com/bjaus/etl"
)

// ChainLifecycle combines multiple Lifecycle composables into one.
// All OnStart callbacks are called in order, then all OnStop callbacks.
func ChainLifecycle(lifecycles ...*Lifecycle) *Lifecycle {
	return &Lifecycle{
		OnStart: func(ctx context.Context) {
			for _, l := range lifecycles {
				if l != nil && l.OnStart != nil {
					l.OnStart(ctx)
				}
			}
		},
		OnStop: func(ctx context.Context, stats *etl.Stats, err error, duration time.Duration) {
			for _, l := range lifecycles {
				if l != nil && l.OnStop != nil {
					l.OnStop(ctx, stats, err, duration)
				}
			}
		},
	}
}

// ChainProgress combines multiple Progress composables into one.
// All callbacks are called in order on each progress update.
func ChainProgress(reporters ...*Progress) *Progress {
	return &Progress{
		Callback: func(ctx context.Context, stats *etl.Stats) {
			for _, p := range reporters {
				if p != nil && p.Callback != nil {
					p.Callback(ctx, stats)
				}
			}
		},
	}
}
