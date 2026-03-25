package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/getsentry/sentry-go"
	"github.com/solidstate-db/solidstate/internal/logger"
	"github.com/solidstate-db/solidstate/internal/server"
)

// waitForSignal blocks until SIGINT or SIGTERM is received, then gracefully
// shuts down the server. Sentry is flushed before the process exits.
func waitForSignal(log *logger.Logger, srv *server.Server) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	sig := <-quit
	log.Info("shutdown signal received", zap.String("signal", sig.String()))

	srv.Shutdown()

	// Flush any buffered Sentry events before exit.
	sentry.Flush(2 * time.Second)
}
