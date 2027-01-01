package broker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

func TestRetryBackoffCalculation(t *testing.T) {
	cfg := testConfig(t)
	cfg.Retry.InitialBackoff = config.Duration(20 * time.Millisecond)
	cfg.Retry.MaxBackoff = config.Duration(50 * time.Millisecond)
	b := &Broker{cfg: cfg}
	cases := []struct {
		attempt uint16
		want    time.Duration
	}{
		{1, 20 * time.Millisecond},
		{2, 40 * time.Millisecond},
		{3, 50 * time.Millisecond},
		{4, 50 * time.Millisecond},
		{100, 50 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := b.retryBackoff(tc.attempt); got != tc.want {
			t.Errorf("retryBackoff(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}
}

func TestNackRetryBackoffThenDLQAndOrdering(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retry.MaxRetries = 3
	cfg.Retry.InitialBackoff = config.Duration(120 * time.Millisecond)
	cfg.Retry.MaxBackoff = config.Duration(300 * time.Millisecond)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 2); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	originalTS := time.UnixMilli(1700000000123).UTC()
	if _, err := b.PublishMessage(ctx, "orders", 1, &model.Message{
		ID:        "poison-id",
		Key:       []byte("pk"),
		Value:     []byte("bad"),
		Headers:   map[string][]byte{"trace": []byte("t-1"), "gomq-injected": []byte("must-not-propagate")},
		Timestamp: originalTS,
	}); err != nil {
		t.Fatalf("publish poison: %v", err)
	}
	for i, id := range []string{"ok-1", "ok-2"} {
		if _, err := b.PublishMessage(ctx, "orders", 1, &model.Message{
			ID:    id,
			Value: []byte("v" + strconv.Itoa(i+1)),
		}); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}

	ctxG := WithClientSession(ctx, 701, "retry-consumer")
	res, err := b.Fetch(ctxG, "g", "orders", 1, 1, 0, 0)
	if err != nil || len(res.Messages) != 1 {
		t.Fatalf("initial Fetch = %+v err=%v", res, err)
	}
	poison := res.Messages[0]
	if poison.Offset != 0 || poison.Attempt != 0 || poison.ID != "poison-id" {
		t.Fatalf("initial delivery = %+v, want offset 0 attempt 0", poison)
	}

	// First failure: attempt 1, retry after 120ms. New messages are paused.
	out, err := b.Nack(ctxG, "g", "orders", 1, 0, "disk full")
	if err != nil {
		t.Fatalf("Nack 1: %v", err)
	}
	if out.Attempt != 1 || out.MaxRetries != 3 || out.RetryAfterMs != 120 || !out.WillRetry || out.DeadLettered || out.CommittedOffset != 0 {
		t.Fatalf("Nack 1 outcome = %+v", out)
	}
	res, err = b.Fetch(ctxG, "g", "orders", 1, 10, 0, 0)
	if err != nil || len(res.Messages) != 0 || res.CommittedOffset != 0 || res.HighWatermark != 3 {
		t.Fatalf("immediate Fetch during backoff = %+v err=%v, want paused partition", res, err)
	}

	// Long poll wakes at the backoff deadline and returns only the retried
	// poison message (normal messages at offsets 1 and 2 are not delivered).
	start := time.Now()
	res, err = b.Fetch(ctxG, "g", "orders", 1, 10, 0, time.Second)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Fetch after backoff 1: %v", err)
	}
	if len(res.Messages) != 1 || res.Messages[0].Offset != 0 || res.Messages[0].Attempt != 1 {
		t.Fatalf("redelivery 1 = %+v, want only offset 0 attempt 1", res.Messages)
	}
	if elapsed < 50*time.Millisecond || elapsed > 900*time.Millisecond {
		t.Fatalf("retry 1 wakeup after %v, want ~120ms backoff", elapsed)
	}

	// Second failure: attempt 2, retry after 240ms.
	out, err = b.Nack(ctxG, "g", "orders", 1, 0, "still failing")
	if err != nil {
		t.Fatalf("Nack 2: %v", err)
	}
	if out.Attempt != 2 || out.RetryAfterMs != 240 || !out.WillRetry || out.DeadLettered || out.CommittedOffset != 0 {
		t.Fatalf("Nack 2 outcome = %+v", out)
	}
	res, err = b.Fetch(ctxG, "g", "orders", 1, 10, 0, time.Second)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 0 || res.Messages[0].Attempt != 2 {
		t.Fatalf("redelivery 2 = %+v err=%v, want only offset 0 attempt 2", res, err)
	}

	// Third failure: attempt 3 (max retries), backoff capped at max_backoff.
	out, err = b.Nack(ctxG, "g", "orders", 1, 0, "still failing")
	if err != nil {
		t.Fatalf("Nack 3: %v", err)
	}
	if out.Attempt != 3 || out.RetryAfterMs != 300 || !out.WillRetry || out.DeadLettered || out.CommittedOffset != 0 {
		t.Fatalf("Nack 3 outcome = %+v", out)
	}
	res, err = b.Fetch(ctxG, "g", "orders", 1, 10, 0, time.Second)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 0 || res.Messages[0].Attempt != 3 {
		t.Fatalf("redelivery 3 = %+v err=%v, want only offset 0 attempt 3", res, err)
	}

	// Fourth failure exceeds max_retries=3: write DLQ, then commit original offset.
	out, err = b.Nack(ctxG, "g", "orders", 1, 0, "disk full final")
	if err != nil {
		t.Fatalf("Nack 4 (DLQ): %v", err)
	}
	if out.Attempt != 4 || out.MaxRetries != 3 || out.RetryAfterMs != 0 || out.WillRetry || !out.DeadLettered || out.CommittedOffset != 1 {
		t.Fatalf("Nack 4 outcome = %+v", out)
	}
	if got := b.offsetsLog.Lookup("g", "orders", 1); got != 1 {
		t.Fatalf("persisted committed offset after DLQ = %d, want 1", got)
	}

	// Normal messages are delivered in order after the poison is dead-lettered.
	res, err = b.Fetch(ctxG, "g", "orders", 1, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch normal messages: %v", err)
	}
	if len(res.Messages) != 2 || res.Messages[0].Offset != 1 || res.Messages[1].Offset != 2 ||
		res.Messages[0].Attempt != 0 || res.Messages[1].Attempt != 0 {
		t.Fatalf("normal messages = %+v, want offsets 1,2 attempt 0 in order", res.Messages)
	}
	if committed, err := b.Ack(ctxG, "g", "orders", 1, []uint64{1, 2}); err != nil || committed != 3 {
		t.Fatalf("Ack normal messages = %d, %v; want 3", committed, err)
	}
	// DLQ cannot be reused as a user topic and has the source partition layout.
	dlqTopic, ok := b.Topic("__dlq.orders")
	if !ok || dlqTopic.NumPartitions() != 2 {
		t.Fatalf("dlq topic = %+v ok=%v, want 2 partitions", dlqTopic, ok)
	}
	if _, ok := dlqTopic.Partition(1); !ok {
		t.Fatal("dlq topic missing source partition 1")
	}

	// Inspect the DLQ record and all broker metadata headers.
	audit, err := b.Fetch(ctx, "audit", "__dlq.orders", 1, 10, 0, 0)
	if err != nil || len(audit.Messages) != 1 {
		t.Fatalf("audit DLQ fetch = %+v err=%v, want one message", audit, err)
	}
	dlqMsg := audit.Messages[0]
	if dlqMsg.ID != "poison-id" || string(dlqMsg.Key) != "pk" || string(dlqMsg.Value) != "bad" {
		t.Fatalf("dlq payload = id=%q key=%q value=%q", dlqMsg.ID, dlqMsg.Key, dlqMsg.Value)
	}
	if dlqMsg.Attempt != 0 {
		t.Fatalf("dlq consumed attempt = %d, want 0 (DLQ record is a fresh message)", dlqMsg.Attempt)
	}
	wantHeaders := map[string]string{
		"trace":                    "t-1",
		dlqHeaderOriginalTopic:     "orders",
		dlqHeaderOriginalPartition: "1",
		dlqHeaderOriginalOffset:    "0",
		dlqHeaderOriginalTimestamp: strconv.FormatInt(originalTS.UnixMilli(), 10),
		dlqHeaderOriginalMessageID: "poison-id",
		dlqHeaderGroup:             "g",
		dlqHeaderError:             "disk full final",
		dlqHeaderAttempts:          "4",
		dlqHeaderFailedAt:          strconv.FormatInt(dlqMsg.Timestamp.UnixMilli(), 10),
	}
	for key, want := range wantHeaders {
		if got := string(dlqMsg.Headers[key]); got != want {
			t.Errorf("dlq header %s = %q, want %q", key, got, want)
		}
	}
	if _, leaked := dlqMsg.Headers["gomq-injected"]; leaked {
		t.Error("reserved original header gomq-injected must not be copied to DLQ")
	}
	if len(dlqMsg.Headers) != len(wantHeaders) {
		t.Errorf("dlq header count = %d, want %d: %v", len(dlqMsg.Headers), len(wantHeaders), dlqMsg.Headers)
	}
}

func TestNackRetryStateResetOnReleaseFencingAndRestart(t *testing.T) {
	ctx := context.Background()

	t.Run("release and fencing reset attempt to initial delivery", func(t *testing.T) {
		cfg := testConfig(t)
		cfg.Retry.MaxRetries = 3
		cfg.Retry.InitialBackoff = config.Duration(500 * time.Millisecond)
		cfg.Retry.MaxBackoff = config.Duration(time.Second)
		b := newTestBroker(t, cfg)
		if err := b.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = b.Shutdown(ctx) })
		if err := b.CreateTopic(ctx, "orders", 1); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		publishConsumerMessages(t, b, 2)

		ctxA := WithClientSession(ctx, 801, "retry-a")
		if res, err := b.Fetch(ctxA, "g", "orders", 0, 1, 0, 0); err != nil || len(res.Messages) != 1 || res.Messages[0].Attempt != 0 {
			t.Fatalf("A fetch = %+v err=%v", res, err)
		}
		if out, err := b.Nack(ctxA, "g", "orders", 0, 0, "fail"); err != nil || out.Attempt != 1 || !out.WillRetry {
			t.Fatalf("A nack = %+v err=%v", out, err)
		}
		// Disconnect releases ownership and clears RetryPending: B gets a fresh
		// initial delivery immediately, without waiting for the 500ms backoff.
		b.ReleaseSession(801)
		ctxB := WithClientSession(ctx, 802, "retry-b")
		start := time.Now()
		res, err := b.Fetch(ctxB, "g", "orders", 0, 1, 0, 0)
		if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 0 || res.Messages[0].Attempt != 0 {
			t.Fatalf("B fetch after release = %+v err=%v, want offset 0 attempt 0", res, err)
		}
		if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
			t.Fatalf("B fetch after release took %v, want immediate (retry cleared)", elapsed)
		}
		// Advance to offset 1, then simulate same-ClientID fencing.
		if committed, err := b.Ack(ctxB, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
			t.Fatalf("B ack 0 = %d, %v", committed, err)
		}
		res, err = b.Fetch(ctxB, "g", "orders", 0, 1, 0, 0)
		if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 1 || res.Messages[0].Attempt != 0 {
			t.Fatalf("B fetch offset 1 = %+v err=%v", res, err)
		}
		if out, err := b.Nack(ctxB, "g", "orders", 0, 1, "fail again"); err != nil || out.Attempt != 1 {
			t.Fatalf("B nack offset 1 = %+v err=%v", out, err)
		}
		b.AttachClientSession("retry-b", 803)
		ctxC := WithClientSession(ctx, 803, "retry-b")
		res, err = b.Fetch(ctxC, "g", "orders", 0, 1, 0, 0)
		if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 1 || res.Messages[0].Attempt != 0 {
			t.Fatalf("C fetch after fencing = %+v err=%v, want offset 1 attempt 0", res, err)
		}
	})

	t.Run("restart redelivers unacknowledged retry with attempt reset", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := testConfig(t)
		cfg.Broker.DataDir = dataDir
		cfg.Retry.MaxRetries = 3
		cfg.Retry.InitialBackoff = config.Duration(500 * time.Millisecond)
		cfg.Retry.MaxBackoff = config.Duration(time.Second)

		b1 := newTestBroker(t, cfg)
		if err := b1.Start(ctx); err != nil {
			t.Fatalf("b1 Start: %v", err)
		}
		if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		publishConsumerMessages(t, b1, 2)
		res, err := b1.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
		if err != nil || len(res.Messages) != 2 {
			t.Fatalf("b1 fetch = %+v err=%v", res, err)
		}
		if out, err := b1.Nack(ctx, "g", "orders", 0, 0, "pending retry"); err != nil || !out.WillRetry {
			t.Fatalf("b1 nack = %+v err=%v", out, err)
		}
		if err := b1.Shutdown(ctx); err != nil {
			t.Fatalf("b1 Shutdown: %v", err)
		}

		b2 := newTestBroker(t, cfg)
		if err := b2.Start(ctx); err != nil {
			t.Fatalf("b2 Start: %v", err)
		}
		defer func() { _ = b2.Shutdown(ctx) }()
		res, err = b2.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
		if err != nil {
			t.Fatalf("b2 Fetch: %v", err)
		}
		if len(res.Messages) != 2 || res.Messages[0].Offset != 0 || res.Messages[1].Offset != 1 ||
			res.Messages[0].Attempt != 0 || res.Messages[1].Attempt != 0 {
			t.Fatalf("after restart = %+v, want offsets 0,1 attempt 0 (retry/in-flight are in-memory)", res.Messages)
		}
		if res.CommittedOffset != 0 || res.HighWatermark != 2 {
			t.Fatalf("after restart committed=%d hw=%d, want 0/2", res.CommittedOffset, res.HighWatermark)
		}
	})
}

func TestNackValidationOwnershipAndOutOfOrderRetry(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Retry.MaxRetries = 1
		cfg.Retry.InitialBackoff = config.Duration(20 * time.Millisecond)
		cfg.Retry.MaxBackoff = config.Duration(50 * time.Millisecond)
	})
	publishConsumerMessages(t, b, 2)
	ctxA := WithClientSession(ctx, 901, "validate-a")
	ctxB := WithClientSession(ctx, 902, "validate-b")

	res, err := b.Fetch(ctxA, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 2 {
		t.Fatalf("A fetch = %+v err=%v", res, err)
	}
	if _, err := b.Nack(ctxB, "g", "orders", 0, 0, "x"); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("non-owner Nack err = %v, want ErrNotPartitionOwner", err)
	}
	if _, err := b.Nack(ctxA, "g", "orders", 0, 2, "x"); !errors.Is(err, ErrInvalidAckOffset) {
		t.Fatalf("Nack above high watermark err = %v, want ErrInvalidAckOffset", err)
	}
	if _, err := b.Nack(ctxA, "g", "orders", 0, 0, strings.Repeat("e", model.MaxNackErrorLen+1)); !errors.Is(err, ErrInvalidNackMessage) {
		t.Fatalf("oversized Nack message err = %v, want ErrInvalidNackMessage", err)
	}
	if _, err := b.Nack(ctxA, "bad group!", "orders", 0, 0, "x"); !errors.Is(err, model.ErrInvalidGroupName) {
		t.Fatalf("invalid group Nack err = %v, want ErrInvalidGroupName", err)
	}

	// NACK a non-head in-flight offset. The retry entry is tracked per offset;
	// while it is pending, new messages are paused and the lowest retry offset
	// takes precedence on redelivery.
	out, err := b.Nack(ctxA, "g", "orders", 0, 1, "later failed")
	if err != nil {
		t.Fatalf("Nack offset 1: %v", err)
	}
	if out.Attempt != 1 || out.MaxRetries != 1 || out.RetryAfterMs != 20 || !out.WillRetry || out.DeadLettered || out.CommittedOffset != 0 {
		t.Fatalf("Nack offset 1 outcome = %+v", out)
	}
	if _, err := b.Nack(ctxA, "g", "orders", 0, 1, "duplicate"); !errors.Is(err, ErrInvalidAckOffset) {
		t.Fatalf("duplicate Nack while pending err = %v, want ErrInvalidAckOffset", err)
	}
	res, err = b.Fetch(ctxA, "g", "orders", 0, 10, 0, 300*time.Millisecond)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 1 || res.Messages[0].Attempt != 1 {
		t.Fatalf("retry fetch = %+v err=%v, want only offset 1 attempt 1", res, err)
	}
	// ACKing both in-flight offsets commits the contiguous prefix and clears the retry entry.
	if committed, err := b.Ack(ctxA, "g", "orders", 0, []uint64{0, 1}); err != nil || committed != 2 {
		t.Fatalf("Ack offsets 0,1 = %d, %v; want 2", committed, err)
	}
	st := lockConsumerStateForTest(t, b, consumerKey{group: "g", topic: "orders", partition: 0})
	retriesLeft := len(st.retries)
	inflightLeft := len(st.inflight)
	st.mu.Unlock()
	if retriesLeft != 0 || inflightLeft != 0 {
		t.Fatalf("state after ack retries=%d inflight=%d, want 0/0", retriesLeft, inflightLeft)
	}
}

// TestNackDLQCreationFailureKeepsStateAndRetries simulates a DLQ write failure
// by blocking creation of the internal DLQ topic directory. The original
// in-flight message and committed offset must stay untouched, allowing a later
// NACK to succeed after the failure is cleared.
func TestNackDLQCreationFailureKeepsStateAndRetries(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retry.MaxRetries = 0
	cfg.Consumer.VisibilityTimeout = config.Duration(5 * time.Second)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	publishConsumerMessages(t, b, 1)
	if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
		t.Fatalf("Fetch = %+v err=%v", res, err)
	}

	blocker := filepath.Join(cfg.Broker.DataDir, "__dlq.orders")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("create blocker: %v", err)
	}
	if _, err := b.Nack(ctx, "g", "orders", 0, 0, "boom"); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("Nack with blocked DLQ err = %v, want ErrStorageFailure", err)
	}
	if _, ok := b.Topic("__dlq.orders"); ok {
		t.Fatal("DLQ topic must not be registered after failed creation")
	}
	metas, err := storage.LoadTopics(cfg.Broker.DataDir)
	if err != nil {
		t.Fatalf("LoadTopics: %v", err)
	}
	if len(metas) != 1 || metas[0].Name != "orders" {
		t.Fatalf("persisted topics after rollback = %+v, want only orders", metas)
	}
	st := lockConsumerStateForTest(t, b, consumerKey{group: "g", topic: "orders", partition: 0})
	committed := st.committed
	_, inFlight := st.inflight[0]
	retries := len(st.retries)
	st.mu.Unlock()
	if committed != 0 || !inFlight || retries != 0 {
		t.Fatalf("state mutated after DLQ failure: committed=%d inflight=%v retries=%d", committed, inFlight, retries)
	}
	if got := b.offsetsLog.Lookup("g", "orders", 0); got != 0 {
		t.Fatalf("persisted offset after DLQ failure = %d, want 0", got)
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatalf("remove blocker: %v", err)
	}
	out, err := b.Nack(ctx, "g", "orders", 0, 0, "boom")
	if err != nil {
		t.Fatalf("Nack after clearing DLQ failure: %v", err)
	}
	if out.Attempt != 1 || out.MaxRetries != 0 || !out.DeadLettered || out.WillRetry || out.CommittedOffset != 1 {
		t.Fatalf("Nack outcome = %+v", out)
	}
	dlq, err := b.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0, 0)
	if err != nil || len(dlq.Messages) != 1 {
		t.Fatalf("DLQ fetch = %+v err=%v, want one message", dlq, err)
	}
}

// TestNackExistingDLQWriteFailureKeepsState covers a write failure on an
// already-created DLQ topic log (closed partition log).
func TestNackExistingDLQWriteFailureKeepsState(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retry.MaxRetries = 0
	cfg.Consumer.VisibilityTimeout = config.Duration(5 * time.Second)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	publishConsumerMessages(t, b, 1)

	// Group g1 creates the DLQ topic successfully.
	if _, err := b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0); err != nil {
		t.Fatalf("g1 Fetch: %v", err)
	}
	if out, err := b.Nack(ctx, "g1", "orders", 0, 0, "first"); err != nil || !out.DeadLettered {
		t.Fatalf("g1 Nack = %+v err=%v", out, err)
	}
	dlqTopic, ok := b.Topic("__dlq.orders")
	if !ok {
		t.Fatal("DLQ topic missing after first dead-letter")
	}
	dlqPartition, _ := dlqTopic.Partition(0)
	if err := dlqPartition.log.Close(ctx); err != nil {
		t.Fatalf("close DLQ partition log: %v", err)
	}

	// Group g2 fails over the same source offset; DLQ append now fails.
	if _, err := b.Fetch(ctx, "g2", "orders", 0, 10, 0, 0); err != nil {
		t.Fatalf("g2 Fetch: %v", err)
	}
	if _, err := b.Nack(ctx, "g2", "orders", 0, 0, "second"); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("g2 Nack with closed DLQ log err = %v, want ErrStorageFailure", err)
	}
	st := lockConsumerStateForTest(t, b, consumerKey{group: "g2", topic: "orders", partition: 0})
	committed := st.committed
	_, inFlight := st.inflight[0]
	st.mu.Unlock()
	if committed != 0 || !inFlight {
		t.Fatalf("g2 state mutated after DLQ write failure: committed=%d inflight=%v", committed, inFlight)
	}
	if got := b.offsetsLog.Lookup("g2", "orders", 0); got != 0 {
		t.Fatalf("g2 persisted offset = %d, want 0", got)
	}
	msgs, err := dlqPartition.read(0, 10, 0)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("DLQ records = %+v err=%v, want exactly 1", msgs, err)
	}
}

func messagePayloadSize(m *model.Message) int64 {
	size := int64(len(m.ID) + len(m.Key) + len(m.Value))
	for k, v := range m.Headers {
		size += int64(6 + len(k) + len(v))
	}
	return size
}

func TestDLQLongTopicNameAndConsume(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retry.MaxRetries = 0
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })

	topic := strings.Repeat("a", model.MaxTopicNameLen-1) + "z"
	if err := b.CreateTopic(ctx, topic, 1); err != nil {
		t.Fatalf("CreateTopic(long): %v", err)
	}
	if _, err := b.PublishMessage(ctx, topic, 0, &model.Message{
		ID:    "long-topic-msg",
		Key:   []byte("k"),
		Value: []byte("bad"),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if res, err := b.Fetch(ctx, "g", topic, 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
		t.Fatalf("Fetch = %+v err=%v", res, err)
	}
	out, err := b.Nack(ctx, "g", topic, 0, 0, "boom")
	if err != nil {
		t.Fatalf("Nack: %v", err)
	}
	if !out.DeadLettered || out.CommittedOffset != 1 {
		t.Fatalf("Nack outcome = %+v, want dead-lettered and committed 1", out)
	}
	dlqName, err := model.DLQTopicName(topic)
	if err != nil {
		t.Fatalf("DLQTopicName: %v", err)
	}
	if len(dlqName) > model.MaxTopicNameLen {
		t.Fatalf("DLQ topic name length = %d, want <= %d", len(dlqName), model.MaxTopicNameLen)
	}
	if dlqName == model.DLQPrefix+topic {
		t.Fatal("long source topic should use a compact DLQ topic name")
	}
	if _, ok := b.Topic(dlqName); !ok {
		t.Fatalf("DLQ topic %q not registered", dlqName)
	}
	audit, err := b.Fetch(ctx, "audit", dlqName, 0, 10, 0, 0)
	if err != nil || len(audit.Messages) != 1 {
		t.Fatalf("audit Fetch = %+v err=%v, want one DLQ message", audit, err)
	}
	msg := audit.Messages[0]
	if msg.ID != "long-topic-msg" || string(msg.Key) != "k" || string(msg.Value) != "bad" {
		t.Fatalf("DLQ payload = id=%q key=%q value=%q", msg.ID, msg.Key, msg.Value)
	}
	if got := string(msg.Headers[dlqHeaderOriginalTopic]); got != topic {
		t.Fatalf("original topic header length = %d, want full %d-byte topic", len(got), len(topic))
	}
	if got := string(msg.Headers[dlqHeaderOriginalMessageID]); got != "long-topic-msg" {
		t.Fatalf("original message id header = %q", got)
	}
	if got := string(msg.Headers[dlqHeaderError]); got != "boom" {
		t.Fatalf("error header = %q, want boom", got)
	}
}

func TestDLQMessageBudget(t *testing.T) {
	const maxMessageSize = 1024

	t.Run("exact max payload preserves original and still dead-letters", func(t *testing.T) {
		ctx := context.Background()
		cfg := testConfig(t)
		cfg.Broker.MaxMessageSize = maxMessageSize
		cfg.Retry.MaxRetries = 0
		b := newTestBroker(t, cfg)
		if err := b.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = b.Shutdown(ctx) })
		if err := b.CreateTopic(ctx, "orders", 1); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		id := strings.Repeat("i", 32)
		key := "key1234567"
		userVal := "u-123456"
		valueLen := maxMessageSize - len(id) - len(key) - (6 + len("user") + len(userVal))
		orig := &model.Message{
			ID:      id,
			Key:     []byte(key),
			Value:   []byte(strings.Repeat("v", valueLen)),
			Headers: map[string][]byte{"user": []byte(userVal)},
		}
		if got := messagePayloadSize(orig); got != maxMessageSize {
			t.Fatalf("test message payload = %d, want %d", got, maxMessageSize)
		}
		if _, err := b.PublishMessage(ctx, "orders", 0, orig); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
			t.Fatalf("Fetch = %+v err=%v", res, err)
		}
		out, err := b.Nack(ctx, "g", "orders", 0, 0, strings.Repeat("e", model.MaxNackErrorLen))
		if err != nil {
			t.Fatalf("Nack at max message size: %v", err)
		}
		if !out.DeadLettered || out.CommittedOffset != 1 {
			t.Fatalf("Nack outcome = %+v, want dead-lettered/committed 1", out)
		}
		audit, err := b.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0, 0)
		if err != nil || len(audit.Messages) != 1 {
			t.Fatalf("audit Fetch = %+v err=%v", audit, err)
		}
		msg := audit.Messages[0]
		if msg.ID != orig.ID || string(msg.Key) != string(orig.Key) || string(msg.Value) != string(orig.Value) {
			t.Fatalf("original ID/Key/Value not preserved: id=%q key=%q valueLen=%d", msg.ID, msg.Key, len(msg.Value))
		}
		if string(msg.Headers["user"]) != userVal {
			t.Fatalf("user header = %q, want %q", msg.Headers["user"], userVal)
		}
		if got := messagePayloadSize(&msg); got > maxMessageSize {
			t.Fatalf("DLQ payload = %d, exceeds max %d", got, maxMessageSize)
		}
		for k := range msg.Headers {
			if strings.HasPrefix(k, "gomq-") {
				t.Errorf("unexpected metadata header %q on full-budget DLQ message", k)
			}
		}
	})

	t.Run("long error message is truncated within budget", func(t *testing.T) {
		ctx := context.Background()
		cfg := testConfig(t)
		cfg.Broker.MaxMessageSize = maxMessageSize
		cfg.Retry.MaxRetries = 0
		b := newTestBroker(t, cfg)
		if err := b.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = b.Shutdown(ctx) })
		if err := b.CreateTopic(ctx, "orders", 1); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		id := "trunc-id-1"
		key := "tk"
		valueLen := 600 - len(id) - len(key)
		orig := &model.Message{ID: id, Key: []byte(key), Value: []byte(strings.Repeat("v", valueLen))}
		if got := messagePayloadSize(orig); got != 600 {
			t.Fatalf("test message payload = %d, want 600", got)
		}
		if _, err := b.PublishMessage(ctx, "orders", 0, orig); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
			t.Fatalf("Fetch = %+v err=%v", res, err)
		}
		longErr := strings.Repeat("e", model.MaxNackErrorLen)
		out, err := b.Nack(ctx, "g", "orders", 0, 0, longErr)
		if err != nil || !out.DeadLettered {
			t.Fatalf("Nack = %+v err=%v, want dead-lettered", out, err)
		}
		audit, err := b.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0, 0)
		if err != nil || len(audit.Messages) != 1 {
			t.Fatalf("audit Fetch = %+v err=%v", audit, err)
		}
		msg := audit.Messages[0]
		if msg.ID != id || string(msg.Key) != key || string(msg.Value) != string(orig.Value) {
			t.Fatalf("original ID/Key/Value not preserved")
		}
		errVal, ok := msg.Headers[dlqHeaderError]
		if !ok {
			t.Fatal("DLQ message missing error header")
		}
		if len(errVal) == 0 || len(errVal) >= len(longErr) {
			t.Fatalf("error header length = %d, want truncated within (0,%d)", len(errVal), len(longErr))
		}
		if !strings.HasPrefix(longErr, string(errVal)) {
			t.Fatalf("truncated error is not a prefix of original error")
		}
		if got := messagePayloadSize(&msg); got > maxMessageSize {
			t.Fatalf("DLQ payload = %d, exceeds max %d", got, maxMessageSize)
		}
	})

	t.Run("64 original headers still dead-letter without extra metadata", func(t *testing.T) {
		ctx := context.Background()
		cfg := testConfig(t)
		cfg.Broker.MaxMessageSize = maxMessageSize
		cfg.Retry.MaxRetries = 0
		b := newTestBroker(t, cfg)
		if err := b.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = b.Shutdown(ctx) })
		if err := b.CreateTopic(ctx, "orders", 1); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		headers := make(map[string][]byte, model.MaxHeaders)
		headerCost := 0
		for i := 0; i < model.MaxHeaders; i++ {
			k := "h" + strconv.Itoa(i)
			headers[k] = []byte("v")
			headerCost += 6 + len(k) + 1
		}
		id := "hdr"
		key := "k"
		valueLen := maxMessageSize - len(id) - len(key) - headerCost
		orig := &model.Message{ID: id, Key: []byte(key), Value: []byte(strings.Repeat("x", valueLen)), Headers: headers}
		if got := messagePayloadSize(orig); got != maxMessageSize {
			t.Fatalf("test message payload = %d, want %d", got, maxMessageSize)
		}
		if _, err := b.PublishMessage(ctx, "orders", 0, orig); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
			t.Fatalf("Fetch = %+v err=%v", res, err)
		}
		out, err := b.Nack(ctx, "g", "orders", 0, 0, "boom")
		if err != nil || !out.DeadLettered {
			t.Fatalf("Nack = %+v err=%v, want dead-lettered", out, err)
		}
		audit, err := b.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0, 0)
		if err != nil || len(audit.Messages) != 1 {
			t.Fatalf("audit Fetch = %+v err=%v", audit, err)
		}
		msg := audit.Messages[0]
		if len(msg.Headers) != model.MaxHeaders {
			t.Fatalf("DLQ header count = %d, want %d", len(msg.Headers), model.MaxHeaders)
		}
		for k := range msg.Headers {
			if strings.HasPrefix(k, "gomq-") {
				t.Errorf("unexpected DLQ metadata header %q when original has %d headers", k, model.MaxHeaders)
			}
		}
		if msg.ID != id || string(msg.Value) != string(orig.Value) {
			t.Fatalf("original ID/Value not preserved")
		}
		if got := messagePayloadSize(&msg); got > maxMessageSize {
			t.Fatalf("DLQ payload = %d, exceeds max %d", got, maxMessageSize)
		}
	})
}

// TestNackOffsetsFailureAfterDLQAllowsDuplicate simulates the crash window
// after the DLQ append succeeded but before offsets.log committed the original
// offset. Retrying NACK after storage recovery produces a duplicate DLQ entry
// (allowed) and then advances the original offset exactly once.
func TestNackOffsetsFailureAfterDLQAllowsDuplicate(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Retry.MaxRetries = 0
	cfg.Consumer.VisibilityTimeout = config.Duration(5 * time.Second)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{
		ID:    "dup-poison",
		Key:   []byte("k"),
		Value: []byte("bad"),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 1 {
		t.Fatalf("Fetch = %+v err=%v", res, err)
	}

	// Simulate offsets.log unavailable after DLQ write would succeed.
	if err := b.offsetsLog.Close(); err != nil {
		t.Fatalf("close offsets log: %v", err)
	}
	if _, err := b.Nack(ctx, "g", "orders", 0, 0, "boom"); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("Nack with closed offsets log err = %v, want ErrStorageFailure", err)
	}
	st := lockConsumerStateForTest(t, b, consumerKey{group: "g", topic: "orders", partition: 0})
	committed := st.committed
	_, inFlight := st.inflight[0]
	retries := len(st.retries)
	st.mu.Unlock()
	if committed != 0 || !inFlight || retries != 0 {
		t.Fatalf("state mutated after offsets failure: committed=%d inflight=%v retries=%d", committed, inFlight, retries)
	}
	dlqTopic, ok := b.Topic("__dlq.orders")
	if !ok {
		t.Fatal("DLQ topic missing after DLQ append")
	}
	dlqPartition, _ := dlqTopic.Partition(0)
	msgs, err := dlqPartition.read(0, 10, 0)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("DLQ before commit recovery = %+v err=%v, want 1 duplicate candidate", msgs, err)
	}

	// Reopen offsets log (equivalent to recovery after the crash window) and retry NACK.
	offsetsLog, err := storage.OpenOffsetsLog(cfg.Broker.DataDir)
	if err != nil {
		t.Fatalf("reopen offsets log: %v", err)
	}
	b.consumerMu.Lock()
	b.offsetsLog = offsetsLog
	b.consumerMu.Unlock()

	out, err := b.Nack(ctx, "g", "orders", 0, 0, "boom")
	if err != nil {
		t.Fatalf("retry Nack: %v", err)
	}
	if out.Attempt != 1 || !out.DeadLettered || out.CommittedOffset != 1 {
		t.Fatalf("retry Nack outcome = %+v", out)
	}
	if got := offsetsLog.Lookup("g", "orders", 0); got != 1 {
		t.Fatalf("persisted committed offset = %d, want 1", got)
	}
	msgs, err = dlqPartition.read(0, 10, 0)
	if err != nil || len(msgs) != 2 {
		t.Fatalf("DLQ after duplicate window = %+v err=%v, want 2 (duplicates allowed)", msgs, err)
	}
	for i, m := range msgs {
		if m.ID != "dup-poison" || string(m.Headers[dlqHeaderOriginalOffset]) != "0" ||
			string(m.Headers[dlqHeaderAttempts]) != "1" || string(m.Headers[dlqHeaderGroup]) != "g" ||
			string(m.Headers[dlqHeaderError]) != "boom" {
			t.Errorf("duplicate DLQ record %d metadata = %+v", i, m.Headers)
		}
	}
}
