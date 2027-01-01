package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/network"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startTestBroker(t *testing.T) string {
	t.Helper()
	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Broker.Port = freePort(t)
	cfg.Broker.DataDir = t.TempDir()
	cfg.Metrics.Enabled = false
	cfg.Storage.FlushInterval = config.Duration(2 * time.Millisecond)
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	b, err := broker.New(cfg, logger)
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	srv, err := network.NewServer(b, logger)
	if err != nil {
		t.Fatalf("network.NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("network.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(stopCtx)
		_ = b.Shutdown(stopCtx)
	})
	return srv.Addr().String()
}

func TestUsageAndArgumentErrors(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantOutput string
	}{
		{name: "no args", args: nil, wantCode: 2, wantOutput: "Usage:"},
		{name: "unknown command", args: []string{"nope"}, wantCode: 2, wantOutput: "unknown command"},
		{name: "help", args: []string{"help"}, wantCode: 0, wantOutput: "Usage:"},
		{name: "publish missing topic", args: []string{"publish"}, wantCode: 2, wantOutput: "-topic is required"},
		{name: "publish invalid header", args: []string{"publish", "-topic", "orders", "-header", "novalue"}, wantCode: 2, wantOutput: "invalid -header"},
		{name: "fetch missing topic", args: []string{"fetch"}, wantCode: 2, wantOutput: "-topic is required"},
		{name: "fetch negative max", args: []string{"fetch", "-topic", "orders", "-max", "-1"}, wantCode: 2, wantOutput: "-max must be >= 0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(tc.args, &stdout, &stderr)
			if code != tc.wantCode {
				t.Fatalf("exit code = %d, want %d (stderr=%q)", code, tc.wantCode, stderr.String())
			}
			combined := stdout.String() + stderr.String()
			if !strings.Contains(combined, tc.wantOutput) {
				t.Fatalf("output = %q, want substring %q", combined, tc.wantOutput)
			}
		})
	}
}

func TestPingPublishFetchEndToEnd(t *testing.T) {
	addr := startTestBroker(t)

	var stdout, stderr bytes.Buffer
	code := run([]string{"ping", "-addr", addr, "-client-id", "ctl-ping"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("ping code = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "PONG") {
		t.Fatalf("ping stdout = %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = run([]string{
		"publish", "-addr", addr, "-client-id", "ctl-publisher",
		"-topic", "orders", "-partition", "0",
		"-key", "k1", "-value", "hello-cli", "-message-id", "m1",
		"-header", "env=test", "-header", "trace=abc",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("publish code = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "published topic=orders partition=0 offset=0") {
		t.Fatalf("publish stdout = %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = run([]string{
		"fetch", "-addr", addr, "-client-id", "ctl-consumer",
		"-group", "cli-group", "-topic", "orders", "-partition", "0", "-max", "10",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("fetch code = %d, stderr=%s", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"committed=0 high_watermark=1 count=1",
		`offset=0`,
		`key="k1" value="hello-cli"`,
		`headers=env=test,trace=abc`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("fetch stdout missing %q:\n%s", want, out)
		}
	}

	// The CLI fetch command does not ACK; when its connection closes ownership
	// is released and the unacknowledged message is redelivered to the next
	// consumer in the same group (at-least-once).
	stdout.Reset()
	stderr.Reset()
	code = run([]string{
		"fetch", "-addr", addr, "-group", "cli-group", "-topic", "orders", "-partition", "0", "-max", "10",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("second fetch code = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "committed=0 high_watermark=1 count=1") {
		t.Fatalf("second fetch stdout = %q, want redelivery count=1 committed=0", stdout.String())
	}
}

func TestUniqueClientID(t *testing.T) {
	a := uniqueClientID("gomqctl-ping")
	b := uniqueClientID("gomqctl-ping")
	if a == b {
		t.Fatalf("uniqueClientID returned duplicate %q", a)
	}
	for _, id := range []string{a, b} {
		if !strings.HasPrefix(id, "gomqctl-ping-") {
			t.Errorf("client id %q missing expected prefix", id)
		}
		if !strings.Contains(id, fmt.Sprintf("-%d-", os.Getpid())) {
			t.Errorf("client id %q should include pid %d", id, os.Getpid())
		}
	}
}

func TestPingDefaultClientIDsAllowConcurrentRuns(t *testing.T) {
	addr := startTestBroker(t)
	const workers = 12
	var wg sync.WaitGroup
	failures := make(chan string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var stdout, stderr bytes.Buffer
			code := run([]string{"ping", "-addr", addr}, &stdout, &stderr)
			if code != 0 || !strings.Contains(stdout.String(), "PONG") {
				failures <- fmt.Sprintf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
			}
		}()
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Errorf("concurrent default-ID ping failed: %s", failure)
	}
}

func TestPingUnreachableReturns1(t *testing.T) {
	port := freePort(t)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	var stdout, stderr bytes.Buffer
	code := run([]string{"ping", "-addr", addr, "-timeout", "200ms"}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 (stderr=%s)", code, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout should be empty on failure: %q", stdout.String())
	}
}
