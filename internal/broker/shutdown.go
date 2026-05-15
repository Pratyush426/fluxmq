// Package broker — graceful shutdown orchestration.
// Shutdown catches OS signals and coordinates a clean broker stop:
//   1. Stop accepting new connections
//   2. Signal all connection goroutines via context cancellation
//   3. Wait for in-flight connections to drain (with timeout)
//   4. (Phase 2+) Flush partition logs to disk
package broker

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// WaitForShutdown blocks until SIGTERM or SIGINT is received, then initiates
// a graceful shutdown sequence. Returns when shutdown is complete or the
// timeout expires.
//
// Usage in main():
//
//	ctx, cancel := context.WithCancel(context.Background())
//	go server.Serve(ctx)
//	WaitForShutdown(cancel, server, logger)
//
// Why cancel() before waiting?
// Cancelling the context signals all goroutines that use it (connection
// readers, background tasks) to stop. Then we wait for confirmation that
// they've actually stopped — via server.wg.Wait() inside Serve().
func WaitForShutdown(cancel context.CancelFunc, srv *Server, logger *slog.Logger) {
	// Buffer size 2: both SIGTERM and SIGINT can arrive simultaneously.
	// An unbuffered channel here would drop the second signal if the
	// goroutine hasn't started its select yet — a real (rare) production bug.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh) // deregister on return — no goroutine leak

	sig := <-sigCh
	logger.Info("shutdown signal received", "signal", sig.String())

	// Step 1: cancel context → stops accept loop and sets read deadlines
	// to past on all connections → reader loops exit → writer goroutines exit.
	cancel()

	// Step 2: wait for all connections to drain, with a hard timeout.
	// After defaultShutdownTimeout, any remaining connections are force-closed
	// by the OS when the process exits.
	//
	// [PROD NOTE] Production brokers add a "drain" phase here: they stop
	// accepting PRODUCE requests but continue serving FETCH until consumers
	// catch up, then close. We skip this for scope — it's worth mentioning
	// in interviews as a known limitation.
	drained := make(chan struct{})
	go func() {
		srv.wg.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		logger.Info("graceful shutdown complete")
	case <-time.After(srv.cfg.ShutdownTimeout):
		logger.Warn("shutdown timeout exceeded, force closing",
			"timeout", srv.cfg.ShutdownTimeout,
			"activeConnections", srv.ActiveConnections(),
		)
	}
}
