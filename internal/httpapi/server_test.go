package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/httpapi"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/observability"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func newTestConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Broker.Port = freePort(t)
	cfg.Broker.HTTPPort = freePort(t)
	cfg.Metrics.Port = freePort(t)
	cfg.Broker.DataDir = t.TempDir()
	cfg.Log.Level = "error"
	return cfg
}

func decodeMap(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode JSON %q: %v", raw, err)
	}
	return out
}

func requireContentTypeJSON(t *testing.T, resp *http.Response) {
	t.Helper()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
}

func TestHTTPAPIEndpointsAndMetrics(t *testing.T) {
	cfg := newTestConfig(t)
	b, err := broker.New(cfg, testLogger())
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	metrics := observability.NewMetrics()
	b.SetMetrics(metrics)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer func() { _ = b.Shutdown(context.Background()) }()

	api, err := httpapi.New(b, nil, metrics, testLogger())
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(api.Handler())
	defer ts.Close()

	// Health and broker info.
	resp, err := http.Get(ts.URL + "/api/v1/health")
	if err != nil {
		t.Fatalf("GET health: %v", err)
	}
	requireContentTypeJSON(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", resp.StatusCode)
	}
	body := decodeMap(t, resp)
	if body["status"] != "ok" || body["broker_id"].(float64) != 1 {
		t.Fatalf("unexpected health body: %#v", body)
	}

	resp, err = http.Get(ts.URL + "/api/v1/brokers")
	if err != nil {
		t.Fatalf("GET brokers: %v", err)
	}
	body = decodeMap(t, resp)
	if body["state"] != "running" || body["version"] == "" || body["topics"].(float64) != 0 {
		t.Fatalf("unexpected broker info: %#v", body)
	}

	// Create topic, duplicate conflict, strict unknown-field rejection.
	resp, err = http.Post(ts.URL+"/api/v1/topics", "application/json", bytes.NewBufferString(`{"name":"order.created","partitions":3}`))
	if err != nil {
		t.Fatalf("POST topic: %v", err)
	}
	requireContentTypeJSON(t, resp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create topic status = %d, want 201", resp.StatusCode)
	}
	body = decodeMap(t, resp)
	if body["name"] != "order.created" || body["partitions"].(float64) != 3 {
		t.Fatalf("unexpected create topic body: %#v", body)
	}
	if _, err := time.Parse(time.RFC3339, body["created_at"].(string)); err != nil {
		t.Fatalf("created_at %q is not RFC3339: %v", body["created_at"], err)
	}

	resp, err = http.Post(ts.URL+"/api/v1/topics", "application/json", bytes.NewBufferString(`{"name":"order.created","partitions":1}`))
	if err != nil {
		t.Fatalf("POST duplicate topic: %v", err)
	}
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate topic status = %d, want 409", resp.StatusCode)
	}
	body = decodeMap(t, resp)
	errObj := body["error"].(map[string]any)
	if errObj["code"] != "TOPIC_ALREADY_EXISTS" || !strings.Contains(errObj["message"].(string), "order.created") {
		t.Fatalf("unexpected duplicate error: %#v", body)
	}

	resp, err = http.Post(ts.URL+"/api/v1/topics", "application/json", bytes.NewBufferString(`{"name":"other","partitions":1,"unknown":true}`))
	if err != nil {
		t.Fatalf("POST unknown field: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field status = %d, want 400", resp.StatusCode)
	}
	body = decodeMap(t, resp)
	if body["error"].(map[string]any)["code"] != "INVALID_REQUEST" {
		t.Fatalf("unexpected unknown field error: %#v", body)
	}

	resp, err = http.Post(ts.URL+"/api/v1/topics", "application/json", bytes.NewBufferString(`{"name":"__internal","partitions":1}`))
	if err != nil {
		t.Fatalf("POST invalid topic: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid topic status = %d, want 400", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// Topic list and detail / not found.
	resp, err = http.Get(ts.URL + "/api/v1/topics")
	if err != nil {
		t.Fatalf("GET topics: %v", err)
	}
	body = decodeMap(t, resp)
	topics := body["topics"].([]any)
	if len(topics) != 1 {
		t.Fatalf("topics length = %d, want 1", len(topics))
	}
	resp, err = http.Get(ts.URL + "/api/v1/topics/order.created")
	if err != nil {
		t.Fatalf("GET topic: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get topic status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp, err = http.Get(ts.URL + "/api/v1/topics/missing")
	if err != nil {
		t.Fatalf("GET missing topic: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing topic status = %d, want 404", resp.StatusCode)
	}
	body = decodeMap(t, resp)
	if body["error"].(map[string]any)["code"] != "TOPIC_NOT_FOUND" {
		t.Fatalf("unexpected not found error: %#v", body)
	}

	// Produce and consume so consumers offsets and metrics are populated.
	now := time.Now().UTC()
	if _, err := b.PublishMessage(context.Background(), "order.created", 1, &model.Message{
		ID: "msg-1", Key: []byte("k"), Value: []byte("payload"), Timestamp: now,
	}); err != nil {
		t.Fatalf("PublishMessage: %v", err)
	}
	fetch, err := b.Fetch(context.Background(), "order-service", "order.created", 1, 10, 0, 0)
	if err != nil || len(fetch.Messages) != 1 {
		t.Fatalf("Fetch messages=%d err=%v", len(fetch.Messages), err)
	}
	if committed, err := b.Ack(context.Background(), "order-service", "order.created", 1, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("Ack committed=%d err=%v", committed, err)
	}

	resp, err = http.Get(ts.URL + "/api/v1/consumers")
	if err != nil {
		t.Fatalf("GET consumers: %v", err)
	}
	body = decodeMap(t, resp)
	groups := body["groups"].([]any)
	if len(groups) != 1 {
		t.Fatalf("groups length = %d, want 1", len(groups))
	}
	group := groups[0].(map[string]any)
	offsets := group["offsets"].(map[string]any)
	if group["name"] != "order-service" || group["topic"] != "order.created" || offsets["1"].(float64) != 1 {
		t.Fatalf("unexpected consumer group: %#v", group)
	}

	resp, err = http.Get(ts.URL + "/api/v1/metrics")
	if err != nil {
		t.Fatalf("GET metrics: %v", err)
	}
	body = decodeMap(t, resp)
	if body["messages_published_total"].(float64) != 1 ||
		body["messages_consumed_total"].(float64) != 1 ||
		body["topics"].(float64) != 1 ||
		body["partitions"].(float64) != 3 {
		t.Fatalf("unexpected metrics snapshot: %#v", body)
	}
	if body["storage_bytes"].(float64) <= 0 {
		t.Fatalf("storage_bytes should be > 0, got %#v", body["storage_bytes"])
	}

	// Prometheus text exposition includes core metric families.
	promResp := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.Handler().ServeHTTP(promResp, req)
	if promResp.Code != http.StatusOK {
		t.Fatalf("prometheus /metrics status = %d", promResp.Code)
	}
	promBody := promResp.Body.String()
	for _, want := range []string{
		`gomq_messages_published_total{partition="1",topic="order.created"} 1`,
		`gomq_messages_consumed_total{group="order-service",partition="1",topic="order.created"} 1`,
		`gomq_storage_bytes{partition="1",topic="order.created"}`,
		`gomq_consumer_lag{group="order-service",partition="1",topic="order.created"} 0`,
		`gomq_active_connections 0`,
		`go_goroutines`,
	} {
		if !strings.Contains(promBody, want) {
			t.Errorf("prometheus body missing %q\n%s", want, promBody)
		}
	}
}

func TestHTTPAPIStartServeAndShutdown(t *testing.T) {
	cfg := newTestConfig(t)
	b, err := broker.New(cfg, testLogger())
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	metrics := observability.NewMetrics()
	b.SetMetrics(metrics)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer func() { _ = b.Shutdown(context.Background()) }()

	api, err := httpapi.New(b, nil, metrics, testLogger())
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	if err := api.Start(context.Background()); err != nil {
		t.Fatalf("api.Start: %v", err)
	}
	url := "http://127.0.0.1:" + strconv.Itoa(cfg.Broker.HTTPPort) + "/api/v1/health"
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()
	if err := api.Shutdown(context.Background()); err != nil {
		t.Fatalf("api.Shutdown: %v", err)
	}
	if err := api.Shutdown(context.Background()); err != nil {
		t.Fatalf("second api.Shutdown: %v", err)
	}
}

func TestHTTPAPIJSONNotFoundAndMethodNotAllowed(t *testing.T) {
	cfg := newTestConfig(t)
	b, err := broker.New(cfg, testLogger())
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	api, err := httpapi.New(b, nil, observability.NewMetrics(), testLogger())
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(api.Handler())
	defer ts.Close()

	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantCode   string
		wantAllow  string
	}{
		{name: "topics wrong method", method: http.MethodDelete, path: "/api/v1/topics", wantStatus: http.StatusMethodNotAllowed, wantCode: "METHOD_NOT_ALLOWED", wantAllow: "GET, POST"},
		{name: "health wrong method", method: http.MethodPost, path: "/api/v1/health", wantStatus: http.StatusMethodNotAllowed, wantCode: "METHOD_NOT_ALLOWED", wantAllow: "GET"},
		{name: "topic detail wrong method", method: http.MethodDelete, path: "/api/v1/topics/orders", wantStatus: http.StatusMethodNotAllowed, wantCode: "METHOD_NOT_ALLOWED", wantAllow: "GET"},
		{name: "unknown get", method: http.MethodGet, path: "/api/v1/missing", wantStatus: http.StatusNotFound, wantCode: "NOT_FOUND"},
		{name: "unknown post", method: http.MethodPost, path: "/api/v1/missing", wantStatus: http.StatusNotFound, wantCode: "NOT_FOUND"},
	}
	client := &http.Client{Timeout: 2 * time.Second}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, ts.URL+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("%s %s: %v", tc.method, tc.path, err)
			}
			requireContentTypeJSON(t, resp)
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
			if tc.wantAllow != "" && resp.Header.Get("Allow") != tc.wantAllow {
				t.Fatalf("Allow = %q, want %q", resp.Header.Get("Allow"), tc.wantAllow)
			}
			body := decodeMap(t, resp)
			errObj, ok := body["error"].(map[string]any)
			if !ok || errObj["code"] != tc.wantCode {
				t.Fatalf("error body = %#v, want code %s", body, tc.wantCode)
			}
		})
	}
}

func TestHTTPAPIInternalErrorDoesNotLeakDetails(t *testing.T) {
	cfg := newTestConfig(t)
	b, err := broker.New(cfg, testLogger())
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	defer func() { _ = b.Shutdown(context.Background()) }()
	api, err := httpapi.New(b, nil, observability.NewMetrics(), testLogger())
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	ts := httptest.NewServer(api.Handler())
	defer ts.Close()

	// A regular file where the topic directory should be forces CreateTopic to
	// fail with a filesystem path in the underlying error.
	blocker := filepath.Join(cfg.Broker.DataDir, "leak.topic")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("create blocker: %v", err)
	}
	resp, err := http.Post(ts.URL+"/api/v1/topics", "application/json", bytes.NewBufferString(`{"name":"leak.topic","partitions":1}`))
	if err != nil {
		t.Fatalf("POST topic: %v", err)
	}
	defer resp.Body.Close()
	requireContentTypeJSON(t, resp)
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", resp.StatusCode, raw)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode body %q: %v", raw, err)
	}
	errObj := body["error"].(map[string]any)
	if errObj["code"] != "INTERNAL_ERROR" || errObj["message"] != "internal server error" {
		t.Fatalf("error body = %#v, want generic INTERNAL_ERROR", body)
	}
	text := string(raw)
	for _, forbidden := range []string{cfg.Broker.DataDir, filepath.ToSlash(cfg.Broker.DataDir), "leak.topic", "partition-", "mkdir"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("response leaked internal detail %q: %s", forbidden, text)
		}
	}
}

func TestHTTPAPIHealthUnavailableWhenNotRunning(t *testing.T) {
	cfg := newTestConfig(t)
	b, err := broker.New(cfg, testLogger())
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	metrics := observability.NewMetrics()
	api, err := httpapi.New(b, nil, metrics, testLogger())
	if err != nil {
		t.Fatalf("httpapi.New: %v", err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/health", nil)
	api.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("health status = %d, want 503", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health error: %v", err)
	}
	if body["error"].(map[string]any)["code"] != "BROKER_NOT_RUNNING" {
		t.Fatalf("unexpected health error body: %#v", body)
	}
}
