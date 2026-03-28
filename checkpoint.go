package etl

import "context"

// finalizeCheckpoint handles checkpoint cleanup/persistence based on run outcome.
// On success it clears checkpoint state. On context-cancelled shutdown it attempts
// a best-effort final save using a drain context.
func finalizeCheckpoint[C comparable](
	ctx context.Context,
	p *Pipeline,
	checkpointer Checkpointer[C],
	cursorFn func() C,
	runErr error,
) error {
	if checkpointer == nil {
		return runErr
	}

	if runErr == nil {
		return checkpointer.Clear(ctx)
	}

	if ctx.Err() != nil {
		// Save final checkpoint on graceful shutdown (context cancelled).
		// Use drain context with timeout since original context is cancelled.
		drainCtx, drainCancel := drainContext(p.cfg.drainTimeout)
		defer drainCancel()

		finalCursor := cursorFn()
		_ = checkpointer.Save(drainCtx, finalCursor, p.stats) //nolint:errcheck // best-effort save during shutdown
	}

	return runErr
}
