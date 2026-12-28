// Command broker starts the GoMQ broker process.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/network"
	"github.com/LeinXbit/GoMQ/internal/observability"
)

const (
	defaultConfigPath = "configs/gomq.yaml"
	shutdownTimeout   = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gomq-broker", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", defaultConfigPath, "path to YAML config file")
	host := fs.String("host", "", "override broker.host")
	port := fs.Int("port", 0, "override broker.port")
	httpPort := fs.Int("http-port", 0, "override broker.http_port")
	dataDir := fs.String("data-dir", "", "override broker.data_dir")
	syncPolicy := fs.String("sync-policy", "", "override storage.sync_policy (sync|batch)")
	logLevel := fs.String("log-level", "", "override log.level (debug|info|warn|error)")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	var overrides config.Overrides
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "host":
			overrides.Host = host
		case "port":
			overrides.Port = port
		case "http-port":
			overrides.HTTPPort = httpPort
		case "data-dir":
			overrides.DataDir = dataDir
		case "sync-policy":
			overrides.SyncPolicy = syncPolicy
		case "log-level":
			overrides.LogLevel = logLevel
		}
	})

	cfg, err := config.Load(*configPath, os.LookupEnv, overrides)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: %v\n", err)
		return 2
	}

	logger, err := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, stdout)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: %v\n", err)
		return 2
	}

	b, err := broker.New(*cfg, logger)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: %v\n", err)
		return 2
	}
	if err := b.Start(context.Background()); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		return 1
	}
	srv, err := network.NewServer(b, logger)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		_ = b.Shutdown(context.Background())
		return 1
	}
	if err := srv.Start(context.Background()); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		_ = b.Shutdown(context.Background())
		return 1
	}

	<-ctx.Done()
	logger.Info("shutdown signal received")

	stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: server shutdown failed: %v\n", err)
		return 1
	}
	if err := b.Shutdown(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: shutdown failed: %v\n", err)
		return 1
	}
	logger.Info("gomq-broker exited")
	return 0
}
