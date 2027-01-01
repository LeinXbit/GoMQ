package observability

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsRecordAndSnapshot(t *testing.T) {
	m := NewMetrics()
	m.RecordPublish("orders", 0, 2*time.Millisecond, nil)
	m.RecordPublish("orders", 0, time.Millisecond, errors.New("storage failure"))
	m.RecordFetch("g", "orders", 0, 3, 5*time.Millisecond, nil)
	m.RecordFetch("g", "orders", 0, 0, time.Millisecond, errors.New("fetch failure"))
	m.RecordAck("g", "orders", 0, time.Millisecond, nil)
	m.RecordAck("g", "orders", 0, time.Millisecond, errors.New("ack failure"))
	m.RecordNack("g", "orders", 0, true, false, nil)
	m.RecordNack("g", "orders", 0, false, true, nil)
	m.RecordNack("g", "orders", 0, false, false, errors.New("nack failure"))
	m.SetActiveConnections(4)
	m.SetActiveSessions(2)
	m.SetStorageBytes("orders", 0, 4096)
	m.SetConsumerLag("g", "orders", 0, 7)

	snap := m.Snapshot()
	if snap.MessagesPublishedTotal != 1 || snap.PublishFailuresTotal != 1 ||
		snap.MessagesConsumedTotal != 3 || snap.ConsumeFailuresTotal != 3 ||
		snap.RetriesTotal != 1 || snap.DLQMessagesTotal != 1 ||
		snap.ActiveConnections != 4 || snap.ActiveSessions != 2 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`gomq_messages_published_total{partition="0",topic="orders"} 1`,
		`gomq_publish_failures_total{partition="0",topic="orders"} 1`,
		`gomq_messages_consumed_total{group="g",partition="0",topic="orders"} 3`,
		`gomq_consume_failures_total{group="g",partition="0",topic="orders"} 3`,
		`gomq_retries_total{group="g",partition="0",topic="orders"} 1`,
		`gomq_dlq_messages_total{group="g",partition="0",topic="orders"} 1`,
		`gomq_active_connections 4`,
		`gomq_active_sessions 2`,
		`gomq_storage_bytes{partition="0",topic="orders"} 4096`,
		`gomq_consumer_lag{group="g",partition="0",topic="orders"} 7`,
		`gomq_publish_duration_seconds_count{partition="0",topic="orders"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q\n%s", want, body)
		}
	}
}

func TestMetricsInvalidPartitionLabel(t *testing.T) {
	m := NewMetrics()
	m.RecordPublish("orders", -1, time.Millisecond, nil)
	m.RecordFetch("g", "orders", 64, 1, time.Millisecond, nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, `partition="_invalid"`) {
		t.Fatalf("expected invalid partition labels to collapse to _invalid\n%s", body)
	}
	if strings.Contains(body, `partition="-1"`) || strings.Contains(body, `partition="64"`) {
		t.Fatalf("out-of-range partition leaked as numeric label\n%s", body)
	}
}

func TestMetricsNilSafe(t *testing.T) {
	var m *Metrics
	m.RecordPublish("t", 0, time.Millisecond, nil)
	m.RecordFetch("g", "t", 0, 1, time.Millisecond, nil)
	m.RecordAck("g", "t", 0, time.Millisecond, nil)
	m.RecordNack("g", "t", 0, true, false, nil)
	m.SetActiveConnections(1)
	m.SetActiveSessions(1)
	m.SetStorageBytes("t", 0, 1)
	m.SetConsumerLag("g", "t", 0, 1)
	if snap := m.Snapshot(); snap != (Snapshot{}) {
		t.Fatalf("nil metrics snapshot = %+v, want zero", snap)
	}
	if m.Registry() != nil {
		t.Fatalf("nil metrics registry should be nil")
	}
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("nil metrics handler status = %d, want 404", rec.Code)
	}
}
