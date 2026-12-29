package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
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
	if res.CommittedOffset != 0 || res.HighWatermark != 3 || len(res.Messages) != 3 {
		t.Fatalf("fetch = committed %d hw %d len %d, want 0/3/3", res.CommittedOffset, res.HighWatermark, len(res.Messages))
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
	if len(res.Messages) != total || res.CommittedOffset != 0 || res.HighWatermark != total {
		t.Fatalf("fetch = len %d committed %d hw %d, want 40/0/40", len(res.Messages), res.CommittedOffset, res.HighWatermark)
	}
	for i, m := range res.Messages {
		if m.Offset != uint64(i) || !bytes.Equal(m.Value, values[i]) || string(m.Key) != "k" {
			t.Fatalf("message %d = offset %d key %q value len %d", i, m.Offset, m.Key, len(m.Value))
		}
	}
	if committed, err := b2.Ack(ctx, "after-roll", "orders", 0, messageOffsets(res.Messages)); err != nil || committed != total {
		t.Fatalf("ack all after rolling restart committed=%d err=%v, want %d", committed, err, total)
	}

	// Oversized payloads are rejected with ErrMessageTooLarge by the storage boundary.
	tooLarge := &model.Message{Value: bytes.Repeat([]byte("x"), int(cfg.Broker.MaxMessageSize)+1)}
	if _, err := b2.PublishMessage(ctx, "orders", 0, tooLarge); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("oversized PublishMessage error = %v, want ErrMessageTooLarge", err)
	}
}

func TestBrokerRecoveryRepairsTornTailAndLogsDuration(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Broker.MaxMessageSize = 1024
	cfg.Storage.SegmentSize = 5120
	cfg.Storage.IndexInterval = 128

	var logs1 bytes.Buffer
	b1, err := New(cfg, slog.New(slog.NewTextHandler(&logs1, nil)))
	if err != nil {
		t.Fatalf("New b1: %v", err)
	}
	if err := b1.Start(ctx); err != nil {
		t.Fatalf("b1.Start: %v", err)
	}
	if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{
			ID:    fmt.Sprintf("m%d", i),
			Value: bytes.Repeat([]byte{'v'}, 80),
		}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := b1.Shutdown(ctx); err != nil {
		t.Fatalf("b1.Shutdown: %v", err)
	}

	logPath := filepath.Join(storage.PartitionDir(cfg.Broker.DataDir, "orders", 0), "000001.log")
	st, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat segment: %v", err)
	}
	if err := os.Truncate(logPath, st.Size()-17); err != nil {
		t.Fatalf("truncate segment tail: %v", err)
	}

	var logs2 bytes.Buffer
	b2, err := New(cfg, slog.New(slog.NewTextHandler(&logs2, nil)))
	if err != nil {
		t.Fatalf("New b2: %v", err)
	}
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("b2.Start after torn tail: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()

	text := logs2.String()
	for _, want := range []string{
		"partition log recovered",
		"topic=orders",
		"partition=0",
		"truncated_bytes=",
		"recovery_duration=",
		`msg="broker started"`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("recovery logs missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "truncated_bytes=0") {
		t.Fatalf("recovery log reports no truncated bytes after torn tail:\n%s", text)
	}
	res, err := b2.Fetch(ctx, "after-tail-repair", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch after tail repair: %v", err)
	}
	if len(res.Messages) != 2 || res.Messages[0].ID != "m0" || res.Messages[1].ID != "m1" {
		t.Fatalf("recovered messages = %+v", res.Messages)
	}
	out, err := b2.PublishMessage(ctx, "orders", 0, &model.Message{ID: "m-new", Value: []byte("new")})
	if err != nil {
		t.Fatalf("publish after recovery: %v", err)
	}
	if out.Offset != 2 {
		t.Fatalf("post-recovery offset = %d, want 2", out.Offset)
	}
}

func TestBrokerStartFailsFastOnCorruptMiddleSegment(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Broker.MaxMessageSize = 1024
	cfg.Storage.SegmentSize = 5120

	b1 := newTestBroker(t, cfg)
	if err := b1.Start(ctx); err != nil {
		t.Fatalf("b1.Start: %v", err)
	}
	if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := b1.PublishMessage(ctx, "orders", 0, &model.Message{
			ID:    fmt.Sprintf("m%d", i),
			Value: bytes.Repeat([]byte{'v'}, 80),
		}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := b1.Shutdown(ctx); err != nil {
		t.Fatalf("b1.Shutdown: %v", err)
	}

	logPath := filepath.Join(storage.PartitionDir(cfg.Broker.DataDir, "orders", 0), "000001.log")
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	data[20] ^= 0xff // corrupt first record while a second complete record follows
	if err := os.WriteFile(logPath, data, 0o644); err != nil {
		t.Fatalf("write corrupt segment: %v", err)
	}

	var logs bytes.Buffer
	b2, err := New(cfg, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatalf("New b2: %v", err)
	}
	err = b2.Start(ctx)
	if !errors.Is(err, storage.ErrCorruptStorage) || !errors.Is(err, storage.ErrCRCMismatch) {
		t.Fatalf("b2.Start error = %v, want corruption + CRC mismatch", err)
	}
	if !strings.Contains(err.Error(), "000001.log") || !strings.Contains(err.Error(), "byte 0") {
		t.Fatalf("b2.Start error lacks segment/position: %v", err)
	}
	if b2.State() != StateStopped {
		t.Fatalf("b2 state = %s, want stopped", b2.State())
	}
	text := logs.String()
	for _, want := range []string{"partition log recovery failed", "broker start failed", "000001.log", "byte 0", "recovery_duration="} {
		if !strings.Contains(text, want) {
			t.Fatalf("failure logs missing %q:\n%s", want, text)
		}
	}
	if got, err := os.Stat(logPath); err != nil || got.Size() != int64(len(data)) {
		t.Fatalf("corrupt segment was modified: stat=%v err=%v", got, err)
	}
}
