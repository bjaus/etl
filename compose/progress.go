package compose

import (
	"context"
	"log/slog"

	"github.com/bjaus/etl"
)

// Progress implements [etl.ProgressReporter] with callbacks.
//
// Embed in your job struct:
//
//	type MyJob struct {
//	    compose.Progress
//	}
type Progress struct {
	Callback func(ctx context.Context, stats *etl.Stats)
}

func (p *Progress) OnProgress(ctx context.Context, stats *etl.Stats) {
	if p.Callback != nil {
		p.Callback(ctx, stats)
	}
}

// ProgressWithLog returns a Progress that logs stats periodically.
func ProgressWithLog(logger *slog.Logger) *Progress {
	return &Progress{
		Callback: func(ctx context.Context, stats *etl.Stats) {
			logger.InfoContext(ctx, "pipeline progress",
				"extracted", stats.Extracted(),
				"filtered", stats.Filtered(),
				"transformed", stats.Transformed(),
				"loaded", stats.Loaded(),
				"errors", stats.Errors(),
			)
		},
	}
}

// ProgressWithCallback returns a Progress with a custom callback.
func ProgressWithCallback(callback func(ctx context.Context, stats *etl.Stats)) *Progress {
	return &Progress{
		Callback: callback,
	}
}
