package observability

import (
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/LeinXbit/GoMQ/internal/model"
)

var latencyBuckets = []float64{
	0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005,
	0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
}

// Metrics owns the Prometheus registry and core GoMQ runtime counters.
// All methods are nil-safe so instrumentation can stay optional in tests.
type Metrics struct {
	registry *prometheus.Registry

	published       *prometheus.CounterVec
	consumed        *prometheus.CounterVec
	publishFailures *prometheus.CounterVec
	consumeFailures *prometheus.CounterVec
	retries         *prometheus.CounterVec
	dlqMessages     *prometheus.CounterVec

	publishDuration *prometheus.HistogramVec
	fetchDuration   *prometheus.HistogramVec
	ackDuration     *prometheus.HistogramVec

	activeConnections prometheus.Gauge
	activeSessions    prometheus.Gauge
	storageBytes      *prometheus.GaugeVec
	consumerLag       *prometheus.GaugeVec

	totalPublished       atomic.Int64
	totalConsumed        atomic.Int64
	totalPublishFailures atomic.Int64
	totalConsumeFailures atomic.Int64
	totalRetries         atomic.Int64
	totalDLQ             atomic.Int64
	totalConnections     atomic.Int64
	totalSessions        atomic.Int64
}

// Snapshot is a JSON-friendly point-in-time view of aggregate counters.
type Snapshot struct {
	MessagesPublishedTotal int64 `json:"messages_published_total"`
	MessagesConsumedTotal  int64 `json:"messages_consumed_total"`
	PublishFailuresTotal   int64 `json:"publish_failures_total"`
	ConsumeFailuresTotal   int64 `json:"consume_failures_total"`
	RetriesTotal           int64 `json:"retries_total"`
	DLQMessagesTotal       int64 `json:"dlq_messages_total"`
	ActiveConnections      int64 `json:"active_connections"`
	ActiveSessions         int64 `json:"active_sessions"`
}

// NewMetrics creates a fresh registry and registers all GoMQ metrics.
func NewMetrics() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		published: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "messages_published_total",
			Help: "Total messages successfully published and persisted.",
		}, []string{"topic", "partition"}),
		consumed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "messages_consumed_total",
			Help: "Total messages delivered to consumers by FETCH.",
		}, []string{"group", "topic", "partition"}),
		publishFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "publish_failures_total",
			Help: "Total failed publish attempts.",
		}, []string{"topic", "partition"}),
		consumeFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "consume_failures_total",
			Help: "Total failed consumer operations (FETCH, ACK, NACK).",
		}, []string{"group", "topic", "partition"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "retries_total",
			Help: "Total NACKs scheduled for retry.",
		}, []string{"group", "topic", "partition"}),
		dlqMessages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "gomq", Name: "dlq_messages_total",
			Help: "Total messages moved to dead-letter topics.",
		}, []string{"group", "topic", "partition"}),
		publishDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "gomq", Name: "publish_duration_seconds",
			Help: "PUBLISH request latency in seconds.", Buckets: latencyBuckets,
		}, []string{"topic", "partition"}),
		fetchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "gomq", Name: "fetch_duration_seconds",
			Help: "FETCH request latency in seconds (including long-poll wait).", Buckets: latencyBuckets,
		}, []string{"group", "topic", "partition"}),
		ackDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "gomq", Name: "ack_duration_seconds",
			Help: "ACK request latency in seconds.", Buckets: latencyBuckets,
		}, []string{"group", "topic", "partition"}),
		activeConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "gomq", Name: "active_connections",
			Help: "Current number of active TCP connections.",
		}),
		activeSessions: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "gomq", Name: "active_sessions",
			Help: "Current number of active ClientID sessions.",
		}),
		storageBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "gomq", Name: "storage_bytes",
			Help: "Current WAL log bytes per topic partition.",
		}, []string{"topic", "partition"}),
		consumerLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "gomq", Name: "consumer_lag",
			Help: "Uncommitted messages per consumer group partition.",
		}, []string{"group", "topic", "partition"}),
	}

	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.published,
		m.consumed,
		m.publishFailures,
		m.consumeFailures,
		m.retries,
		m.dlqMessages,
		m.publishDuration,
		m.fetchDuration,
		m.ackDuration,
		m.activeConnections,
		m.activeSessions,
		m.storageBytes,
		m.consumerLag,
	)
	return m
}

// Registry exposes the underlying Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler returns the HTTP handler serving Prometheus text exposition.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func partitionLabel(partition int32) string {
	if partition < 0 || partition >= model.MaxPartitionsPerTopic {
		return "_invalid"
	}
	return strconv.FormatInt(int64(partition), 10)
}

// RecordPublish records one publish attempt and its latency.
func (m *Metrics) RecordPublish(topic string, partition int32, d time.Duration, err error) {
	if m == nil {
		return
	}
	p := partitionLabel(partition)
	if err != nil {
		m.publishFailures.WithLabelValues(topic, p).Inc()
		m.totalPublishFailures.Add(1)
	} else {
		m.published.WithLabelValues(topic, p).Inc()
		m.totalPublished.Add(1)
	}
	if d < 0 {
		d = 0
	}
	m.publishDuration.WithLabelValues(topic, p).Observe(d.Seconds())
}

// RecordFetch records one FETCH attempt, delivered message count and latency.
func (m *Metrics) RecordFetch(group, topic string, partition int32, count int, d time.Duration, err error) {
	if m == nil {
		return
	}
	p := partitionLabel(partition)
	if err != nil {
		m.consumeFailures.WithLabelValues(group, topic, p).Inc()
		m.totalConsumeFailures.Add(1)
	} else if count > 0 {
		m.consumed.WithLabelValues(group, topic, p).Add(float64(count))
		m.totalConsumed.Add(int64(count))
	}
	if d < 0 {
		d = 0
	}
	m.fetchDuration.WithLabelValues(group, topic, p).Observe(d.Seconds())
}

// RecordAck records one ACK attempt and its latency.
func (m *Metrics) RecordAck(group, topic string, partition int32, d time.Duration, err error) {
	if m == nil {
		return
	}
	p := partitionLabel(partition)
	if err != nil {
		m.consumeFailures.WithLabelValues(group, topic, p).Inc()
		m.totalConsumeFailures.Add(1)
	}
	if d < 0 {
		d = 0
	}
	m.ackDuration.WithLabelValues(group, topic, p).Observe(d.Seconds())
}

// RecordNack records one NACK attempt. Successful retries and DLQ moves are
// counted separately; failures count as consume failures.
func (m *Metrics) RecordNack(group, topic string, partition int32, retried, deadLettered bool, err error) {
	if m == nil {
		return
	}
	p := partitionLabel(partition)
	if err != nil {
		m.consumeFailures.WithLabelValues(group, topic, p).Inc()
		m.totalConsumeFailures.Add(1)
		return
	}
	if retried {
		m.retries.WithLabelValues(group, topic, p).Inc()
		m.totalRetries.Add(1)
	}
	if deadLettered {
		m.dlqMessages.WithLabelValues(group, topic, p).Inc()
		m.totalDLQ.Add(1)
	}
}

// SetActiveConnections updates the active connection gauge.
func (m *Metrics) SetActiveConnections(n int) {
	if m == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	m.totalConnections.Store(int64(n))
	m.activeConnections.Set(float64(n))
}

// SetActiveSessions updates the active ClientID session gauge.
func (m *Metrics) SetActiveSessions(n int) {
	if m == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	m.totalSessions.Store(int64(n))
	m.activeSessions.Set(float64(n))
}

// SetStorageBytes updates the WAL byte gauge for a topic partition.
func (m *Metrics) SetStorageBytes(topic string, partition int32, bytes int64) {
	if m == nil {
		return
	}
	if bytes < 0 {
		bytes = 0
	}
	m.storageBytes.WithLabelValues(topic, partitionLabel(partition)).Set(float64(bytes))
}

// SetConsumerLag updates the uncommitted message gauge for a group partition.
func (m *Metrics) SetConsumerLag(group, topic string, partition int32, lag uint64) {
	if m == nil {
		return
	}
	m.consumerLag.WithLabelValues(group, topic, partitionLabel(partition)).Set(float64(lag))
}

// Snapshot returns aggregate counters for the HTTP JSON metrics endpoint.
func (m *Metrics) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{}
	}
	return Snapshot{
		MessagesPublishedTotal: m.totalPublished.Load(),
		MessagesConsumedTotal:  m.totalConsumed.Load(),
		PublishFailuresTotal:   m.totalPublishFailures.Load(),
		ConsumeFailuresTotal:   m.totalConsumeFailures.Load(),
		RetriesTotal:           m.totalRetries.Load(),
		DLQMessagesTotal:       m.totalDLQ.Load(),
		ActiveConnections:      m.totalConnections.Load(),
		ActiveSessions:         m.totalSessions.Load(),
	}
}
