// Command solidstate is the SolidState server binary.
//
// Usage:
//
//	solidstate server          Start the SolidState RACK server
//	solidstate server --help   Show server flags
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/solidstate-db/solidstate/internal/config"
	"github.com/solidstate-db/solidstate/internal/kvstore"
	"github.com/solidstate-db/solidstate/internal/logger"
	"github.com/solidstate-db/solidstate/internal/server"
)

var version = "dev" // overridden at build time with -ldflags

func main() {
	root := &cobra.Command{
		Use:     "solidstate",
		Short:   "SolidState — distributed key-value store",
		Version: version,
	}

	root.AddCommand(serverCmd())
	root.AddCommand(versionCmd())

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// ---- server sub-command --------------------------------------------------- //

func serverCmd() *cobra.Command {
	cfg := config.Default()

	cmd := &cobra.Command{
		Use:   "server",
		Short: "Start the SolidState RACK TCP server",
		RunE: func(cmd *cobra.Command, args []string) error {
			// Overlay environment variables on top of flags.
			if err := config.FromEnv(cfg); err != nil {
				return err
			}
			if err := config.Validate(cfg); err != nil {
				return err
			}
			return runServer(cfg)
		},
	}

	f := cmd.Flags()
	f.StringVar(&cfg.Network.BindAddr, "bind", cfg.Network.BindAddr, "TCP address to listen on")
	f.StringVar(&cfg.Node.ID, "node-id", cfg.Node.ID, "Unique node identifier")
	f.StringVar(&cfg.Logging.Level, "log-level", cfg.Logging.Level, "Log level (debug|info|warn|error)")
	f.StringVar(&cfg.Logging.Format, "log-format", cfg.Logging.Format, "Log format (json|text)")
	f.StringVar(&cfg.Sentry.DSN, "sentry-dsn", "", "Sentry DSN for error reporting (optional)")
	f.StringVar(&cfg.Sentry.Environment, "sentry-env", cfg.Sentry.Environment, "Sentry environment label")

	return cmd
}

func runServer(cfg *config.Server) error {
	log, err := logger.New(cfg)
	if err != nil {
		return fmt.Errorf("logger init: %w", err)
	}
	defer log.Sync()

	store := kvstore.New()
	defer store.Close()

	srv := server.New(cfg, log, store)
	if err := srv.Start(); err != nil {
		return fmt.Errorf("server start: %w", err)
	}

	// Block until interrupted.
	waitForSignal(log, srv)
	return nil
}

// ---- version sub-command -------------------------------------------------- //

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the SolidState version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("solidstate %s\n", version)
		},
	}
}
