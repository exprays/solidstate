// Package config defines the SolidState server configuration structure
// and provides helpers for loading it from environment variables and config files.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Server holds the complete runtime configuration for a SolidState node.
type Server struct {
	// Node identifies this node within the cluster.
	Node NodeConfig

	// Network contains TCP listener settings.
	Network NetworkConfig

	// Logging controls structured log output.
	Logging LogConfig

	// Sentry configures error reporting.
	Sentry SentryConfig
}

// NodeConfig holds per-node identity settings.
type NodeConfig struct {
	// ID is the unique node identifier. Defaults to the hostname.
	ID string
}

// NetworkConfig holds TCP listener settings.
type NetworkConfig struct {
	// BindAddr is the address the RACK TCP server listens on.
	// Default: "0.0.0.0:6379"
	BindAddr string

	// ReadTimeout is the per-connection read deadline.
	ReadTimeout time.Duration

	// WriteTimeout is the per-connection write deadline.
	WriteTimeout time.Duration

	// MaxConnections is the maximum number of concurrent client connections.
	// 0 means unlimited.
	MaxConnections int
}

// LogConfig controls the structured logger.
type LogConfig struct {
	// Level is one of "debug", "info", "warn", "error". Default: "info".
	Level string

	// Format is "json" or "text". Default: "json".
	Format string
}

// SentryConfig holds Sentry SDK settings.
type SentryConfig struct {
	// DSN is the Sentry project DSN. Leave empty to disable Sentry.
	DSN string

	// Environment labels events (e.g. "production", "staging").
	Environment string

	// Release is the current build version attached to events.
	Release string

	// FlushTimeout is how long to wait for buffered events on shutdown.
	FlushTimeout time.Duration
}

// Default returns a Server populated with sensible defaults.
func Default() *Server {
	hostname, _ := os.Hostname()
	return &Server{
		Node: NodeConfig{
			ID: hostname,
		},
		Network: NetworkConfig{
			BindAddr:       "0.0.0.0:6379",
			ReadTimeout:    30 * time.Second,
			WriteTimeout:   30 * time.Second,
			MaxConnections: 0,
		},
		Logging: LogConfig{
			Level:  "info",
			Format: "json",
		},
		Sentry: SentryConfig{
			Environment:  "development",
			Release:      "solidstate@dev",
			FlushTimeout: 2 * time.Second,
		},
	}
}

// FromEnv overlays environment variables onto cfg, returning any validation errors.
//
// Supported environment variables:
//
//	SOLIDSTATE_BIND_ADDR          e.g. "0.0.0.0:6379"
//	SOLIDSTATE_NODE_ID            e.g. "node-1"
//	SOLIDSTATE_LOG_LEVEL          e.g. "debug"
//	SOLIDSTATE_LOG_FORMAT         e.g. "text"
//	SOLIDSTATE_MAX_CONNECTIONS    e.g. "1000"
//	SOLIDSTATE_SENTRY_DSN         e.g. "https://..."
//	SOLIDSTATE_SENTRY_ENV         e.g. "production"
//	SOLIDSTATE_SENTRY_RELEASE     e.g. "solidstate@1.0.0"
func FromEnv(cfg *Server) error {
	if v := os.Getenv("SOLIDSTATE_BIND_ADDR"); v != "" {
		cfg.Network.BindAddr = v
	}
	if v := os.Getenv("SOLIDSTATE_NODE_ID"); v != "" {
		cfg.Node.ID = v
	}
	if v := os.Getenv("SOLIDSTATE_LOG_LEVEL"); v != "" {
		cfg.Logging.Level = v
	}
	if v := os.Getenv("SOLIDSTATE_LOG_FORMAT"); v != "" {
		cfg.Logging.Format = v
	}
	if v := os.Getenv("SOLIDSTATE_MAX_CONNECTIONS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("config: invalid SOLIDSTATE_MAX_CONNECTIONS %q: %w", v, err)
		}
		cfg.Network.MaxConnections = n
	}
	if v := os.Getenv("SOLIDSTATE_SENTRY_DSN"); v != "" {
		cfg.Sentry.DSN = v
	}
	if v := os.Getenv("SOLIDSTATE_SENTRY_ENV"); v != "" {
		cfg.Sentry.Environment = v
	}
	if v := os.Getenv("SOLIDSTATE_SENTRY_RELEASE"); v != "" {
		cfg.Sentry.Release = v
	}
	return nil
}

// Validate checks cfg for required values and consistency constraints.
func Validate(cfg *Server) error {
	if cfg.Node.ID == "" {
		return fmt.Errorf("config: node ID must not be empty")
	}
	if cfg.Network.BindAddr == "" {
		return fmt.Errorf("config: bind address must not be empty")
	}
	validLevels := map[string]bool{"debug": true, "info": true, "warn": true, "error": true}
	if !validLevels[cfg.Logging.Level] {
		return fmt.Errorf("config: invalid log level %q (want debug|info|warn|error)", cfg.Logging.Level)
	}
	if cfg.Network.ReadTimeout <= 0 {
		return fmt.Errorf("config: read timeout must be positive")
	}
	return nil
}
