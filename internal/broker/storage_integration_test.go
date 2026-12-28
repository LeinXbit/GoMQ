package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

func TestBrokerRestartReadsPersistedHistory(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Broker.MaxMessageSize = 1024
	cfg.Storage.SegmentSize = 5120
	cfg.Storage.IndexInterval = 128

	b1 := newTestBroker(t, cfg)
	if err := b1.Start(ctx); err != nil {
		t.Fatalf("b1.Start: %v", err)
	}
	if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	explicitTS := time.UnixMilli(1700000000123).UTC()
	out0, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{
		ID:        "m0",
		Key:       []byte("k0"),
		Value:     []byte("v0"),
		Headers:   map[string][]byte{"trace": []byte("t0")},
		Timestamp: explicitTS,
	})
	if err != nil {
		t.Fatalf("publish m0: %v", err)
	}
	if out0.Offset != 0 || !out0.Timestamp.Equal(explicitTS) {
		t.Fatalf("m0 outcome = %+v", out0)
	}
	if _, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{ID: "m1", Value: []byte("v1")}); err != nil {
		t.Fatalf("publish m1: %v", err)
	}
	if _, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{ID: "m2", Value: []byte("v2")}); err != nil {
		t.Fatalf("publish m2: %v", err)
	}
	if err := b1.Shutdown(ctx); err != nil {
		t.Fatalf("b1.Shutdown: %v", err)
	}

	b2 := newTestBroker(t, cfg)
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("b2.Start: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()
	topic, ok := b2.Topic("orders")
	if !ok {
		t.Fatal("topic orders missing after restart")
	}
	p, ok := topic.Partition(0)
	if !ok {
		t.Fatal("partition 0 missing after restart")
	}
	if segs := p.log.Segments(); len(segs) != 1 || segs[0].RecordCount != 3 || segs[0].LastOffset != 2 {
		t.Fatalf("restored segments = %+v", segs)
	}
	if hw := p.log.HighWatermark(); hw != 3 {
		t.Fatalf("restored high watermark = %d, want 3", hw)
	}

	res, err := b2.Fetch(ctx, "restart-reader", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch after restart: %v", err)
	}
	if res.CommittedOffset != 3 || res.HighWatermark != 3 || len(res.Messages) != 3 {
		t.Fatalf("fetch = committed %d hw %d len %d", res.CommittedOffset, res.HighWatermark, len(res.Messages))
	}
	m0 := res.Messages[0]
	if m0.ID != "m0" || m0.Topic != "orders" || m0.Partition != 0 || m0.Offset != 0 {
		t.Fatalf("m0 metadata = %+v", m0)
	}
	if string(m0.Key) != "k0" || string(m0.Value) != "v0" || string(m0.Headers["trace"]) != "t0" || !m0.Timestamp.Equal(explicitTS) {
		t.Fatalf("m0 restored fields = %+v", m0)
	}
	if res.Messages[1].Offset != 1 || string(res.Messages[1].Value) != "v1" || res.Messages[1].Timestamp.IsZero() {
		t.Fatalf("m1 = %+v", res.Messages[1])
	}
	if res.Messages[2].Offset != 2 || string(res.Messages[2].Value) != "v2" || res.Messages[2].Timestamp.IsZero() {
		t.Fatalf("m2 = %+v", res.Messages[2])
	}

	// Offsets must continue after restart.
	out3, err := b2.PublishMessage(ctx, "orders", 0, &model.Message{ID: "m3", Value: []byte("v3")})
	if err != nil {
		t.Fatalf("publish after restart: %v", err)
	}
	if out3.Offset != 3 {
		t.Fatalf("post-restart offset = %d, want 3", out3.Offset)
	}
	res2, err := b2.Fetch(ctx, "second-group", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("second Fetch: %v", err)
	}
	if len(res2.Messages) != 4 || res2.Messages[3].Offset != 3 || string(res2.Messages[3].Value) != "v3" {
		t.Fatalf("second fetch = %+v", res2)
	}
}

func TestBrokerPersistsAcrossSegmentRolling(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Broker.MaxMessageSize = 1024
	cfg.Storage.SegmentSize = 5120
	cfg.Storage.IndexInterval = 128

	b1 := newTestBroker(t, cfg)
	if err := b1.Start(ctx); err != nil {
		t.Fatalf("b1.Start: %v", err)
	}
	if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	const total = 40
	values := make([][]byte, total)
	for i := 0; i < total; i++ {
		values[i] = []byte(fmt.Sprintf("%03d-%s", i, strings.Repeat("v", 246)))
		out, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{
			ID:    fmt.Sprintf("m%02d", i),
			Key:   []byte("k"),
			Value: values[i],
		})
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		if out.Offset != uint64(i) {
			t.Fatalf("publish %d offset = %d", i, out.Offset)
		}
	}
	topic, _ := b1.Topic("orders")
	p, _ := topic.Partition(0)
	segs := p.log.Segments()
	if len(segs) < 2 {
		t.Fatalf("expected multiple segments for rolling, got %d", len(segs))
	}
	var records uint64
	for _, s := range segs {
		records += s.RecordCount
		if s.Size > cfg.Storage.SegmentSize {
			t.Fatalf("segment %06d size %d exceeds %d", s.ID, s.Size, cfg.Storage.SegmentSize)
		}
	}
	if records != total {
		t.Fatalf("segment record count sum = %d, want %d", records, total)
	}
	if err := b1.Shutdown(ctx); err != nil {
		t.Fatalf("b1.Shutdown: %v", err)
	}

	b2 := newTestBroker(t, cfg)
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("b2.Start: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()
	res, err := b2.Fetch(ctx, "after-roll", "orders", 0, 100, 0, 0)
	if err != nil {
		t.Fatalf("Fetch after rolling restart: %v", err)
	}
	if len(res.Messages) != total || res.CommittedOffset != total || res.HighWatermark != total {
		t.Fatalf("fetch = len %d committed %d hw %d", len(res.Messages), res.CommittedOffset, res.HighWatermark)
	}
	for i, m := range res.Messages {
		if m.Offset != uint64(i) || !bytes.Equal(m.Value, values[i]) || string(m.Key) != "k" {
			t.Fatalf("message %d = offset %d key %q value len %d", i, m.Offset, m.Key, len(m.Value))
		}
	}

	// Oversized payloads are rejected with ErrMessageTooLarge by the storage boundary.
	tooLarge := &model.Message{Value: bytes.Repeat([]byte("x"), int(cfg.Broker.MaxMessageSize)+1)}
	if _, err := b2.PublishMessage(ctx, "orders", 0, tooLarge); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("oversized PublishMessage error = %v, want ErrMessageTooLarge", err)
	}
}
