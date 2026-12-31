package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

func TestPublishBatchAppendsContiguousAndPersists(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Storage.SyncPolicy = "sync"
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 2); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	specified := time.UnixMilli(1700000123456).UTC()
	msgs := []*model.Message{
		{ID: "m0", Value: []byte("v0"), Timestamp: specified},
		{ID: "m1", Value: []byte("v1")},
		{ID: "m2", Value: []byte("v2")},
	}
	outcomes, err := b.PublishBatch(ctx, "orders", 1, msgs)
	if err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if len(outcomes) != len(msgs) {
		t.Fatalf("outcomes = %d, want %d", len(outcomes), len(msgs))
	}
	for i, out := range outcomes {
		if out.Partition != 1 || out.Offset != uint64(i) {
			t.Fatalf("outcome[%d] = %+v, want partition 1 offset %d", i, out, i)
		}
		if out.Timestamp.IsZero() {
			t.Fatalf("outcome[%d] has zero timestamp", i)
		}
	}
	if got := outcomes[0].Timestamp.UnixMilli(); got != specified.UnixMilli() {
		t.Fatalf("outcome[0] timestamp = %d, want %d", got, specified.UnixMilli())
	}

	res, err := b.Fetch(ctx, "g", "orders", 1, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.HighWatermark != uint64(len(msgs)) || len(res.Messages) != len(msgs) {
		t.Fatalf("fetch hw=%d messages=%d, want %d", res.HighWatermark, len(res.Messages), len(msgs))
	}
	for i, msg := range res.Messages {
		if msg.Offset != uint64(i) || msg.ID != msgs[i].ID || string(msg.Value) != string(msgs[i].Value) {
			t.Fatalf("message[%d] = %+v, want offset %d id %q value %q", i, msg, i, msgs[i].ID, msgs[i].Value)
		}
	}
}

func TestPublishBatchStorageFailureIsAtomic(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	topic, ok := b.Topic("orders")
	if !ok {
		t.Fatal("orders topic missing")
	}
	p, ok := topic.Partition(0)
	if !ok {
		t.Fatal("orders partition 0 missing")
	}
	if err := p.log.Close(ctx); err != nil {
		t.Fatalf("close partition log: %v", err)
	}
	msgs := []*model.Message{
		{ID: "m0", Value: []byte("v0")},
		{ID: "m1", Value: []byte("v1")},
	}
	if _, err := b.PublishBatch(ctx, "orders", 0, msgs); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("PublishBatch on closed log err = %v, want ErrStorageFailure", err)
	}
	if hw := p.log.HighWatermark(); hw != 0 {
		t.Fatalf("high watermark after failed batch = %d, want 0", hw)
	}
}
