package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/observability"
	"github.com/LeinXbit/GoMQ/pkg/client"
)

func freePorts(t *testing.T, n int) []int {
	t.Helper()
	lns := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range lns {
				_ = l.Close()
			}
			t.Fatalf("allocate free port: %v", err)
		}
		lns = append(lns, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	return ports
}

// brokerConfigBody returns a minimal YAML config with ephemeral ports so tests
// never collide with a real broker or with each other.
func brokerConfigBody(t *testing.T, dataDir string) string {
	t.Helper()
	ports := freePorts(t, 3)
	return fmt.Sprintf("broker:\n  data_dir: %q\n  port: %d\n  http_port: %d\nmetrics:\n  port: %d\nlog:\n  level: debug\n  format: text\n",
		filepath.ToSlash(dataDir), ports[0], ports[1], ports[2])
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gomq.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func cancelAfter(d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(d, cancel)
	return ctx, cancel
}

func TestRunGracefulShutdown(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	cfgPath := writeConfig(t, brokerConfigBody(t, dataDir))

	ctx, cancel := cancelAfter(80 * time.Millisecond)
	defer cancel()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{"tcp server listening", "broker started", "shutdown signal received", "tcp server stopped", "broker stopping", "broker stopped", "gomq-broker exited"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout missing %q:\n%s", want, out)
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("unexpected stderr: %s", stderr.String())
	}
	if info, err := os.Stat(filepath.Join(dataDir, "meta")); err != nil || !info.IsDir() {
		t.Errorf("metadata dir not created: %v", err)
	}
	if info, err := os.Stat(filepath.Join(dataDir, "consumer_offsets")); err != nil || !info.IsDir() {
		t.Errorf("consumer_offsets dir not created: %v", err)
	}
}

func TestRunInvalidConfigReturns2(t *testing.T) {
	cfgPath := writeConfig(t, "broker:\n  port: 0\n")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "broker.port") {
		t.Errorf("stderr should mention broker.port, got: %s", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout should be empty on config failure: %s", stdout.String())
	}
}

func TestRunUnknownYAMLFieldReturns2(t *testing.T) {
	cfgPath := writeConfig(t, "broker:\n  no_such_field: 1\n")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "no_such_field") {
		t.Errorf("stderr should mention unknown field, got: %s", stderr.String())
	}
}

func TestRunMissingConfigFileReturns2(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", missing}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "read config file") {
		t.Errorf("unexpected stderr: %s", stderr.String())
	}
}

func TestRunInvalidFlagReturns2(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-definitely-not-a-flag"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
}

func TestRunFlagOverridesConfigFile(t *testing.T) {
	fileDir := filepath.Join(t.TempDir(), "file-data")
	flagDir := filepath.Join(t.TempDir(), "flag-data")
	cfgPath := writeConfig(t, brokerConfigBody(t, fileDir))

	ctx, cancel := cancelAfter(80 * time.Millisecond)
	defer cancel()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"-config", cfgPath, "-data-dir", flagDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if info, err := os.Stat(filepath.Join(flagDir, "meta")); err != nil || !info.IsDir() {
		t.Errorf("flag data dir should be used, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(fileDir, "meta")); !os.IsNotExist(err) {
		t.Errorf("file data dir should not be used when -data-dir is set, stat err=%v", err)
	}
}

func TestRunStartFailureReturns1(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocked, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeConfig(t, "broker:\n  data_dir: \""+filepath.ToSlash(blocked)+"\"\n")

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "start failed") {
		t.Errorf("stderr should mention start failure, got: %s", stderr.String())
	}
}

func TestRunPortInUseReturns1(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	busyPort := ln.Addr().(*net.TCPAddr).Port
	others := freePorts(t, 2)
	dataDir := filepath.Join(t.TempDir(), "data")
	body := fmt.Sprintf("broker:\n  data_dir: %q\n  port: %d\n  http_port: %d\nmetrics:\n  port: %d\n",
		filepath.ToSlash(dataDir), busyPort, others[0], others[1])
	cfgPath := writeConfig(t, body)

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "start failed") {
		t.Errorf("stderr should mention start failure, got: %s", stderr.String())
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitForHTTP(t *testing.T, url string) *http.Response {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			return resp
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("GET %s did not become available: %v", url, lastErr)
	return nil
}

func TestRunServesManagementAPIAndMetrics(t *testing.T) {
	ports := freePorts(t, 3)
	dataDir := filepath.Join(t.TempDir(), "data")
	body := fmt.Sprintf("broker:\n  data_dir: %q\n  port: %d\n  http_port: %d\nmetrics:\n  port: %d\nlog:\n  level: info\n  format: text\n",
		filepath.ToSlash(dataDir), ports[0], ports[1], ports[2])
	cfgPath := writeConfig(t, body)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr lockedBuffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-config", cfgPath}, &stdout, &stderr) }()

	apiBase := fmt.Sprintf("http://127.0.0.1:%d", ports[1])
	resp := waitForHTTP(t, apiBase+"/api/v1/health")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()

	topicReq, err := http.NewRequest(http.MethodPost, apiBase+"/api/v1/topics", bytes.NewBufferString(`{"name":"orders","partitions":1}`))
	if err != nil {
		t.Fatal(err)
	}
	topicReq.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(topicReq)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("create topic status = %d body=%s", resp.StatusCode, raw)
	}
	_ = resp.Body.Close()

	// A real TCP client publishes and consumes through the running broker.
	addr := fmt.Sprintf("127.0.0.1:%d", ports[0])
	cl, err := client.Dial(ctx, addr, client.Options{ClientID: "main-integration-client", Role: client.RoleBoth})
	if err != nil {
		t.Fatalf("client.Dial: %v", err)
	}
	defer func() { _ = cl.Close() }()
	result, err := cl.Publish(ctx, "orders", 0, client.Message{MessageID: []byte("m-1"), Value: []byte("hello")})
	if err != nil || result.Offset != 0 {
		t.Fatalf("Publish offset=%d err=%v", result.Offset, err)
	}
	fetched, err := cl.Fetch(ctx, "main-group", "orders", 0, 10, 0)
	if err != nil || len(fetched.Messages) != 1 || string(fetched.Messages[0].Value) != "hello" {
		t.Fatalf("Fetch messages=%d err=%v", len(fetched.Messages), err)
	}
	if committed, err := cl.Ack(ctx, "main-group", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("Ack committed=%d err=%v", committed, err)
	}

	promResp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", ports[2]))
	if err != nil {
		t.Fatalf("GET prometheus /metrics: %v", err)
	}
	promBody, _ := io.ReadAll(promResp.Body)
	_ = promResp.Body.Close()
	if promResp.StatusCode != http.StatusOK {
		t.Fatalf("prometheus status = %d", promResp.StatusCode)
	}
	for _, want := range []string{
		`gomq_messages_published_total{partition="0",topic="orders"} 1`,
		`gomq_messages_consumed_total{group="main-group",partition="0",topic="orders"} 1`,
		`gomq_active_connections`,
	} {
		if !strings.Contains(string(promBody), want) {
			t.Errorf("prometheus output missing %q:\n%s", want, promBody)
		}
	}

	metricsResp, err := http.Get(apiBase + "/api/v1/metrics")
	if err != nil {
		t.Fatalf("GET /api/v1/metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK || !strings.Contains(string(metricsBody), `"messages_published_total":1`) {
		t.Fatalf("unexpected API metrics status=%d body=%s", metricsResp.StatusCode, metricsBody)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run exit code = %d, want 0; stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("broker did not shut down; stdout=%s", stdout.String())
	}
}

func TestStartPrometheusServerReportsServeFailure(t *testing.T) {
	ports := freePorts(t, 1)
	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Metrics.Port = ports[0]
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	prom, err := startPrometheusServer(cfg, observability.NewMetrics(), logger)
	if err != nil {
		t.Fatalf("startPrometheusServer: %v", err)
	}
	defer func() { _ = prom.srv.Close() }()
	if prom.srv.ReadHeaderTimeout != 5*time.Second || prom.srv.ReadTimeout != 10*time.Second ||
		prom.srv.WriteTimeout != 10*time.Second || prom.srv.IdleTimeout != 60*time.Second {
		t.Fatalf("metrics server timeouts = header %v read %v write %v idle %v, want 5s/10s/10s/60s",
			prom.srv.ReadHeaderTimeout, prom.srv.ReadTimeout, prom.srv.WriteTimeout, prom.srv.IdleTimeout)
	}
	if err := prom.ln.Close(); err != nil {
		t.Fatalf("close metrics listener: %v", err)
	}
	select {
	case err := <-prom.errCh:
		if err == nil {
			t.Fatal("metrics Serve error channel delivered nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("metrics Serve failure was not reported to errCh")
	}
}

func TestRunMetricsDisabledSkipsPrometheusPort(t *testing.T) {
	ports := freePorts(t, 3)
	dataDir := filepath.Join(t.TempDir(), "data")
	body := fmt.Sprintf("broker:\n  data_dir: %q\n  port: %d\n  http_port: %d\nmetrics:\n  enabled: false\n  port: %d\nlog:\n  level: info\n  format: text\n",
		filepath.ToSlash(dataDir), ports[0], ports[1], ports[2])
	cfgPath := writeConfig(t, body)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr lockedBuffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-config", cfgPath}, &stdout, &stderr) }()

	apiBase := fmt.Sprintf("http://127.0.0.1:%d", ports[1])
	resp := waitForHTTP(t, apiBase+"/api/v1/health")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", resp.StatusCode)
	}
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", ports[2]), 200*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("metrics port %d should not be listening when metrics.enabled=false", ports[2])
	}
	if strings.Contains(stdout.String(), "metrics server listening") {
		t.Errorf("metrics server should not log listening when disabled: %s", stdout.String())
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run exit code = %d, want 0; stderr=%s", code, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("broker did not shut down; stdout=%s", stdout.String())
	}
}
