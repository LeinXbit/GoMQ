// Command broker starts the GoMQ broker process.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/httpapi"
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

	metrics := observability.NewMetrics()
	b, err := broker.New(*cfg, logger)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: %v\n", err)
		return 2
	}
	b.SetMetrics(metrics)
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
	srv.SetMetrics(metrics)
	if err := srv.Start(context.Background()); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		_ = b.Shutdown(context.Background())
		return 1
	}

	apiSrv, err := httpapi.New(b, srv, metrics, logger)
	if err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		_ = srv.Shutdown(context.Background())
		_ = b.Shutdown(context.Background())
		return 1
	}
	if err := apiSrv.Start(context.Background()); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
		_ = srv.Shutdown(context.Background())
		_ = b.Shutdown(context.Background())
		return 1
	}

	var prom *prometheusServer
	if cfg.Metrics.Enabled {
		prom, err = startPrometheusServer(*cfg, metrics, logger)
		if err != nil {
			fmt.Fprintf(stderr, "gomq-broker: start failed: %v\n", err)
			_ = apiSrv.Shutdown(context.Background())
			_ = srv.Shutdown(context.Background())
			_ = b.Shutdown(context.Background())
			return 1
		}
	}

	var promErrCh <-chan error
	if prom != nil {
		promErrCh = prom.errCh
	}
	failed := false
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-promErrCh:
		failed = true
		logger.Error("metrics server failed", "error", err)
		fmt.Fprintf(stderr, "gomq-broker: metrics server failed: %v\n", err)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := apiSrv.Shutdown(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: http api shutdown failed: %v\n", err)
		failed = true
	}
	if prom != nil {
		if err := prom.srv.Shutdown(stopCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(stderr, "gomq-broker: metrics server shutdown failed: %v\n", err)
			failed = true
		} else {
			logger.Info("metrics server stopped")
		}
	}
	if err := srv.Shutdown(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: server shutdown failed: %v\n", err)
		failed = true
	}
	if err := b.Shutdown(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gomq-broker: shutdown failed: %v\n", err)
		failed = true
	}
	if failed {
		return 1
	}
	logger.Info("gomq-broker exited")
	return 0
}

type prometheusServer struct {
	srv   *http.Server
	ln    net.Listener
	errCh <-chan error
}

func startPrometheusServer(cfg config.Config, metrics *observability.Metrics, logger *slog.Logger) (*prometheusServer, error) {
	addr := net.JoinHostPort(cfg.Broker.Host, strconv.Itoa(cfg.Metrics.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Handler:           metrics.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server serve failed", "error", err)
			errCh <- err
		}
	}()
	logger.Info("metrics server listening", "addr", ln.Addr().String())
	return &prometheusServer{srv: srv, ln: ln, errCh: errCh}, nil
}
