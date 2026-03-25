// Package logger provides the structured logging layer for SolidState.
//
// It wraps go.uber.org/zap and integrates with Sentry for automatic error
// and panic capture. All application code should use this package rather than
// importing zap directly, so that the logging pipeline remains centrally configurable.
package logger

import (
	"fmt"

	"github.com/getsentry/sentry-go"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/solidstate-db/solidstate/internal/config"
)

// Logger is the application-wide structured logger handle.
type Logger struct {
	zl *zap.Logger
}

// New constructs a Logger from the provided config.
// If cfg.Sentry.DSN is non-empty, Sentry is initialised for panic/error capture.
func New(cfg *config.Server) (*Logger, error) {
	if err := initSentry(cfg); err != nil {
		return nil, fmt.Errorf("logger: sentry init: %w", err)
	}

	zl, err := buildZap(cfg)
	if err != nil {
		return nil, fmt.Errorf("logger: zap init: %w", err)
	}
	return &Logger{zl: zl}, nil
}

// Sync flushes any buffered log entries. Call on shutdown.
func (l *Logger) Sync() { _ = l.zl.Sync() }

// Debug logs a message at DEBUG level.
func (l *Logger) Debug(msg string, fields ...zap.Field) { l.zl.Debug(msg, fields...) }

// Info logs a message at INFO level.
func (l *Logger) Info(msg string, fields ...zap.Field) { l.zl.Info(msg, fields...) }

// Warn logs a message at WARN level.
func (l *Logger) Warn(msg string, fields ...zap.Field) { l.zl.Warn(msg, fields...) }

// Error logs a message at ERROR level and optionally sends it to Sentry.
func (l *Logger) Error(msg string, fields ...zap.Field) {
	l.zl.Error(msg, fields...)
}

// Fatal logs a message at FATAL level, flushes, then calls os.Exit(1).
func (l *Logger) Fatal(msg string, fields ...zap.Field) { l.zl.Fatal(msg, fields...) }

// With returns a child Logger with the given fields pre-attached.
func (l *Logger) With(fields ...zap.Field) *Logger {
	return &Logger{zl: l.zl.With(fields...)}
}

// Named returns a child Logger with an additional name segment.
func (l *Logger) Named(name string) *Logger {
	return &Logger{zl: l.zl.Named(name)}
}

// Zap exposes the underlying *zap.Logger for callers that need the raw handle
// (e.g. passing to third-party libraries).
func (l *Logger) Zap() *zap.Logger { return l.zl }

// CaptureError sends err to Sentry if it is non-nil. It is safe to call even
// when Sentry is disabled (the hub will be a no-op).
func CaptureError(err error) {
	if err == nil {
		return
	}
	sentry.CaptureException(err)
}

// ---- internal helpers ---------------------------------------------------- //

func buildZap(cfg *config.Server) (*zap.Logger, error) {
	level, err := zapcore.ParseLevel(cfg.Logging.Level)
	if err != nil {
		return nil, err
	}

	var zapCfg zap.Config
	if cfg.Logging.Format == "text" {
		zapCfg = zap.NewDevelopmentConfig()
	} else {
		zapCfg = zap.NewProductionConfig()
	}
	zapCfg.Level = zap.NewAtomicLevelAt(level)

	// Attach node ID and release as static fields on every log entry.
	zapCfg.InitialFields = map[string]any{
		"node":    cfg.Node.ID,
		"release": cfg.Sentry.Release,
	}

	return zapCfg.Build(zap.AddCallerSkip(0))
}

func initSentry(cfg *config.Server) error {
	if cfg.Sentry.DSN == "" {
		return nil // Sentry disabled; no-op
	}
	return sentry.Init(sentry.ClientOptions{
		Dsn:              cfg.Sentry.DSN,
		Environment:      cfg.Sentry.Environment,
		Release:          cfg.Sentry.Release,
		AttachStacktrace: true,
	})
}
