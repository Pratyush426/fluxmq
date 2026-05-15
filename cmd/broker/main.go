// cmd/broker/main.go — FluxMQ broker entrypoint.
// Wires configuration → logger → handler → server → shutdown.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/fluxmq/fluxmq/internal/broker"
	"github.com/fluxmq/fluxmq/internal/topic"
)

func main() {
	// ── Logger ────────────────────────────────────────────────────────────────
	// JSON structured logging in production. Every log line carries the
	// component, brokerID, and any request-scoped fields added by With().
	// [PROD NOTE] In production, log level comes from env var LOG_LEVEL.
	// We default to DEBUG here so every frame operation is visible during dev.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})).With("brokerID", "broker-1")

	// ── Config ────────────────────────────────────────────────────────────────
	// Phase 5 will load this from YAML + env vars. For now: sensible defaults.
	cfg := broker.ServerConfig{
		ListenAddr: getEnv("FLUXMQ_LISTEN_ADDR", ":9092"),
	}
	dataDir := getEnv("FLUXMQ_DATA_DIR", "data")

	// ── Wire dependencies ─────────────────────────────────────────────────────
	reg, err := topic.NewRegistry(dataDir)
	if err != nil {
		logger.Error("failed to init topic registry", "err", err)
		os.Exit(1)
	}
	defer reg.Close()

	handler := broker.NewHandler(logger, reg)
	server := broker.NewServer(cfg, handler, logger)

	// ── Start ─────────────────────────────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())

	// Run server in a background goroutine so WaitForShutdown can block the
	// main goroutine on OS signals. server.Serve() returns after drain.
	// [GOROUTINE EXIT CONDITION] Serve() exits when ctx is cancelled and all
	// connections drain — triggered by cancel() in WaitForShutdown.
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ctx)
	}()

	logger.Info("FluxMQ broker started", "addr", cfg.ListenAddr)

	// Block until SIGTERM/SIGINT, then drain.
	broker.WaitForShutdown(cancel, server, logger)

	// Check if Serve() returned an error (e.g. port already in use).
	select {
	case err := <-serverErr:
		if err != nil {
			logger.Error("server error", "err", err)
			os.Exit(1)
		}
	default:
		// Serve still running — that's fine, OS will reclaim resources.
	}

	logger.Info("broker exited cleanly")
}

// getEnv returns the environment variable value or a fallback default.
func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
