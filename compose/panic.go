package compose

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/bjaus/etl"
)

// PanicSkip implements [etl.PanicHandler] and recovers from all panics.
type PanicSkip struct {
	OnRecover func(ctx context.Context, stage etl.Stage, recovered any)
}

func (p *PanicSkip) OnPanic(ctx context.Context, stage etl.Stage, recovered any) error {
	if p.OnRecover != nil {
		p.OnRecover(ctx, stage, recovered)
	}
	return nil
}

// PanicSkipAll returns a PanicSkip with no callback.
func PanicSkipAll() *PanicSkip {
	return &PanicSkip{}
}

// PanicSkipWithLog returns a PanicSkip that logs each recovered panic.
func PanicSkipWithLog(logger *slog.Logger) *PanicSkip {
	return &PanicSkip{
		OnRecover: func(ctx context.Context, stage etl.Stage, recovered any) {
			logger.ErrorContext(ctx, "recovered from panic",
				"stage", stage,
				"panic", recovered,
			)
		},
	}
}

// PanicFail implements [etl.PanicHandler] and fails on all panics after
// optional logging.
type PanicFail struct {
	OnRecover func(ctx context.Context, stage etl.Stage, recovered any)
}

func (p *PanicFail) OnPanic(ctx context.Context, stage etl.Stage, recovered any) error {
	if p.OnRecover != nil {
		p.OnRecover(ctx, stage, recovered)
	}
	return fmt.Errorf("panic in %s: %v", stage, recovered)
}

// PanicFailAll returns a PanicFail with no callback.
func PanicFailAll() *PanicFail {
	return &PanicFail{}
}

// PanicFailWithLog returns a PanicFail that logs before failing.
func PanicFailWithLog(logger *slog.Logger) *PanicFail {
	return &PanicFail{
		OnRecover: func(ctx context.Context, stage etl.Stage, recovered any) {
			logger.ErrorContext(ctx, "fatal panic",
				"stage", stage,
				"panic", recovered,
			)
		},
	}
}
