package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/observability"
)

func TestMetricLabelCardinalityBounds(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	metrics := observability.NewMetrics()
	b.SetMetrics(metrics)
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if got := b.metricTopicLabel("orders"); got != "orders" {
		t.Fatalf("existing topic label = %q", got)
	}
	if got := b.metricTopicLabel("missing_topic"); got != "_unknown" {
		t.Fatalf("missing topic label = %q, want _unknown", got)
	}
	if got := b.metricTopicLabel("bad topic!"); got != "_invalid" {
		t.Fatalf("invalid topic label = %q, want _invalid", got)
	}
	if got := b.metricPublishTopicLabel("__dlq.orders"); got != "_invalid" {
		t.Fatalf("internal publish topic label = %q, want _invalid", got)
	}
	if got := b.metricGroupLabel("bad group!"); got != "_invalid" {
		t.Fatalf("invalid group label = %q, want _invalid", got)
	}

	for i := 0; i < maxMetricGroupLabels+20; i++ {
		g := fmt.Sprintf("grp-%03d", i)
		got := b.metricGroupLabel(g)
		if i < maxMetricGroupLabels {
			if got != g {
				t.Fatalf("group %d label = %q, want %q", i, got, g)
			}
		} else if got != "_other" {
			t.Fatalf("group %d label = %q, want _other", i, got)
		}
	}
	if got := b.metricGroupLabel("grp-000"); got != "grp-000" {
		t.Fatalf("already registered group label = %q", got)
	}
	metrics.RecordFetch(b.metricGroupLabel("grp-299"), "orders", 0, 1, time.Millisecond, nil)

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var groupLabels []string
	for _, fam := range families {
		if fam.GetName() != "gomq_messages_consumed_total" {
			continue
		}
		for _, metric := range fam.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "group" {
					groupLabels = append(groupLabels, label.GetValue())
				}
			}
		}
	}
	if len(groupLabels) != 1 || groupLabels[0] != "_other" {
		t.Fatalf("consumed metric group labels = %v, want [_other]", groupLabels)
	}
}

func TestConsumerIdleStateEvictedAndCommittedReloaded(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	b.consumerIdleTTL = 20 * time.Millisecond
	b.consumerSweepEvery = 5 * time.Millisecond
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("x")}); err != nil {
		t.Fatalf("PublishMessage: %v", err)
	}
	out, err := b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0)
	if err != nil || len(out.Messages) != 1 {
		t.Fatalf("Fetch = %+v, %v; want one message", out, err)
	}
	if _, err := b.Ack(ctx, "g1", "orders", 0, []uint64{0}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	b.ReleaseSession(localSessionID)

	deadline := time.Now().Add(2 * time.Second)
	for len(b.snapshotConsumerStates()) != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := len(b.snapshotConsumerStates()); n != 0 {
		t.Fatalf("idle consumer state not evicted: %d states remain", n)
	}
	if ol := b.offsetsLogSnapshot(); ol == nil || ol.Lookup("g1", "orders", 0) != 1 {
		t.Fatalf("committed offset not durable after eviction")
	}

	out, err = b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch after eviction: %v", err)
	}
	if out.CommittedOffset != 1 || out.HighWatermark != 1 || len(out.Messages) != 0 {
		t.Fatalf("Fetch after eviction = %+v, want committed=1 hw=1 no messages", out)
	}
}

func TestCleanupIdleConsumerRespectsActiveReference(t *testing.T) {
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	key := consumerKey{group: "g", topic: "orders", partition: 0}
	st, _ := b.getConsumerStateAndOffsets(key)
	future := time.Now().Add(time.Hour)
	if removed := b.cleanupIdleConsumerStates(future, time.Millisecond); removed != 0 {
		t.Fatalf("removed %d referenced states, want 0", removed)
	}
	b.releaseConsumerState(st)
	if removed := b.cleanupIdleConsumerStates(future, time.Millisecond); removed != 1 {
		t.Fatalf("removed %d idle states, want 1", removed)
	}
	if len(b.snapshotConsumerStates()) != 0 {
		t.Fatalf("registry not empty after cleanup")
	}
}
