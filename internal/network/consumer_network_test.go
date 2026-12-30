package network

import (
	"strconv"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/pkg/client"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

func TestConsumerNetworkOutOfOrderAckAndGroupIsolation(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-ack-producer", client.RoleProducer)
	consumerA := dialSDK(t, addr, "net-ack-consumer-a", client.RoleConsumer)
	consumerB := dialSDK(t, addr, "net-ack-consumer-b", client.RoleConsumer)

	for i := 0; i < 5; i++ {
		if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	// Two groups consume the same topic independently, both starting at offset 0.
	resA, err := consumerA.Fetch(ctx, "group-a", "orders", 0, 10, 0)
	if err != nil || len(resA.Messages) != 5 || resA.CommittedOffset != 0 || resA.HighWatermark != 5 {
		t.Fatalf("group-a first fetch = %+v err=%v", resA, err)
	}
	resB, err := consumerB.Fetch(ctx, "group-b", "orders", 0, 10, 0)
	if err != nil || len(resB.Messages) != 5 || resB.CommittedOffset != 0 || resB.HighWatermark != 5 {
		t.Fatalf("group-b first fetch = %+v err=%v", resB, err)
	}

	// Group-a: offsets 0✓ 1✓ 2✗ 3✓ 4✓ -> committed stays at 2 across TCP.
	committed, err := consumerA.Ack(ctx, "group-a", "orders", 0, []uint64{0, 1, 3, 4})
	if err != nil || committed != 2 {
		t.Fatalf("group-a out-of-order Ack = %d, %v; want 2", committed, err)
	}
	// Group-b progress is independent and can advance all the way to 5.
	committed, err = consumerB.Ack(ctx, "group-b", "orders", 0, []uint64{0, 1, 2, 3, 4})
	if err != nil || committed != 5 {
		t.Fatalf("group-b Ack = %d, %v; want 5", committed, err)
	}
	// Repeat ACK of an already acked (not yet committed) offset is idempotent.
	if committed, err = consumerA.Ack(ctx, "group-a", "orders", 0, []uint64{3}); err != nil || committed != 2 {
		t.Fatalf("group-a repeat Ack = %d, %v; want 2", committed, err)
	}
	// Filling the gap advances across the previously acked offsets.
	if committed, err = consumerA.Ack(ctx, "group-a", "orders", 0, []uint64{2}); err != nil || committed != 5 {
		t.Fatalf("group-a gap Ack = %d, %v; want 5", committed, err)
	}
	if committed, err = consumerB.Ack(ctx, "group-b", "orders", 0, []uint64{0}); err != nil || committed != 5 {
		t.Fatalf("group-b idempotent Ack = %d, %v; want 5", committed, err)
	}

	// Another session in the same group cannot fetch/ack while A holds ownership.
	_, err = consumerB.Fetch(ctx, "group-a", "orders", 0, 1, 0)
	if se := statusError(t, err); se.Status != protocol.StatusPartitionOwnedByOther {
		t.Fatalf("non-owner Fetch status = %s, want PARTITION_OWNED_BY_OTHER", se.Status)
	}
	_, err = consumerB.Ack(ctx, "group-a", "orders", 0, []uint64{0})
	if se := statusError(t, err); se.Status != protocol.StatusNotPartitionOwner {
		t.Fatalf("non-owner Ack status = %s, want NOT_PARTITION_OWNER", se.Status)
	}
	// Offsets beyond the high watermark remain invalid for the owner.
	if _, err = consumerA.Ack(ctx, "group-a", "orders", 0, []uint64{5}); err == nil {
		t.Fatal("Ack at high watermark succeeded")
	} else if se := statusError(t, err); se.Status != protocol.StatusInvalidAckOffset {
		t.Fatalf("Ack invalid status = %s, want INVALID_ACK_OFFSET", se.Status)
	}
}

func TestConsumerNetworkDisconnectReleasesOwnershipAndRedelivers(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Consumer.VisibilityTimeout = config.Duration(2 * time.Second)
	})
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-disc-producer", client.RoleProducer)
	consumerA := dialSDK(t, addr, "net-disc-consumer-a", client.RoleConsumer)
	consumerB := dialSDK(t, addr, "net-disc-consumer-b", client.RoleConsumer)

	for i := 0; i < 3; i++ {
		if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	res, err := consumerA.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(res.Messages) != 3 {
		t.Fatalf("A fetch = %+v err=%v", res, err)
	}
	if committed, err := consumerA.Ack(ctx, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("A ack 0 = %d, %v; want 1", committed, err)
	}
	// B is blocked while A owns the partition.
	_, err = consumerB.Fetch(ctx, "g", "orders", 0, 10, 0)
	if se := statusError(t, err); se.Status != protocol.StatusPartitionOwnedByOther {
		t.Fatalf("B fetch while owned status = %s, want PARTITION_OWNED_BY_OTHER", se.Status)
	}

	// Abruptly close A's TCP connection; unacked in-flight offsets 1 and 2 must
	// be redelivered to B while committed offset 1 survives.
	if err := consumerA.Close(); err != nil {
		t.Fatalf("close A: %v", err)
	}
	waitFor(t, 2*time.Second, "A session released", func() bool {
		return srv.ActiveSessions() == 2 // producer + consumerB
	})
	waitFor(t, 2*time.Second, "A connection released", func() bool {
		return srv.ActiveConnections() == 2
	})
	res, err = consumerB.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("B fetch after A disconnect: %v", err)
	}
	if len(res.Messages) != 2 || res.Messages[0].Offset != 1 || res.Messages[1].Offset != 2 || res.CommittedOffset != 1 {
		t.Fatalf("B redelivery = len %d committed %d, want offsets 1,2 committed 1", len(res.Messages), res.CommittedOffset)
	}
	if committed, err := consumerB.Ack(ctx, "g", "orders", 0, []uint64{1, 2}); err != nil || committed != 3 {
		t.Fatalf("B ack = %d, %v; want 3", committed, err)
	}
}

func TestConsumerNetworkFencingTransfersOwnership(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-fence-producer", client.RoleProducer)

	for i := 0; i < 3; i++ {
		if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	old := dialSDK(t, addr, "same-client-id", client.RoleConsumer)
	res, err := old.Fetch(ctx, "g", "orders", 0, 2, 0)
	if err != nil || len(res.Messages) != 2 {
		t.Fatalf("old fetch = %+v err=%v", res, err)
	}
	// Out-of-order ACK held only in memory.
	if committed, err := old.Ack(ctx, "g", "orders", 0, []uint64{1}); err != nil || committed != 0 {
		t.Fatalf("old out-of-order ack = %d, %v; want 0", committed, err)
	}

	// Same ClientID reconnect fences the old TCP connection and transfers
	// partition ownership to the new session.
	newConn := dialSDK(t, addr, "same-client-id", client.RoleConsumer)
	waitFor(t, 2*time.Second, "single active session for client id", func() bool {
		return srv.ActiveSessions() == 2 // producer + new consumer
	})
	if _, err := old.Fetch(ctx, "g", "orders", 0, 2, 0); err == nil {
		t.Fatal("fenced old connection Fetch succeeded")
	}
	res, err = newConn.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("new fetch: %v", err)
	}
	if len(res.Messages) != 3 || res.Messages[0].Offset != 0 || res.Messages[2].Offset != 2 || res.CommittedOffset != 0 {
		t.Fatalf("new fetch = %+v, want redelivery of 0..2 with committed 0", res)
	}
	if committed, err := newConn.Ack(ctx, "g", "orders", 0, []uint64{0, 1, 2}); err != nil || committed != 3 {
		t.Fatalf("new ack = %d, %v; want 3", committed, err)
	}
}

func TestConsumerNetworkVisibilityRedelivery(t *testing.T) {
	_, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(2 * time.Second)
		cfg.Consumer.VisibilityTimeout = config.Duration(80 * time.Millisecond)
	})
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-vis-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "net-vis-consumer", client.RoleConsumer)

	if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("v")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	first, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(first.Messages) != 1 || first.Messages[0].Offset != 0 {
		t.Fatalf("first fetch = %+v err=%v", first, err)
	}
	second, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(second.Messages) != 0 || second.CommittedOffset != 0 {
		t.Fatalf("fetch within visibility = %+v err=%v", second, err)
	}
	time.Sleep(130 * time.Millisecond)
	redelivered, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(redelivered.Messages) != 1 || redelivered.Messages[0].Offset != 0 {
		t.Fatalf("fetch after visibility expiry = %+v err=%v", redelivered, err)
	}
	if committed, err := consumer.Ack(ctx, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("Ack = %d, %v; want 1", committed, err)
	}
}

func clientHeadersMap(headers []client.Header) map[string]string {
	out := make(map[string]string, len(headers))
	for _, h := range headers {
		out[h.Key] = string(h.Value)
	}
	return out
}

func TestConsumerNetworkNackRetryAndDLQ(t *testing.T) {
	_, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Retry.MaxRetries = 1
		cfg.Retry.InitialBackoff = config.Duration(120 * time.Millisecond)
		cfg.Retry.MaxBackoff = config.Duration(120 * time.Millisecond)
		cfg.Consumer.VisibilityTimeout = config.Duration(5 * time.Second)
		cfg.Consumer.SessionTimeout = config.Duration(5 * time.Second)
	})
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-nack-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "net-nack-consumer", client.RoleConsumer)
	other := dialSDK(t, addr, "net-nack-other", client.RoleConsumer)
	audit := dialSDK(t, addr, "net-nack-audit", client.RoleConsumer)

	origTS := time.UnixMilli(1700000000456).UTC()
	if _, err := producer.Publish(ctx, "orders", 0, client.Message{
		MessageID: []byte("net-poison"),
		Key:       []byte("pk"),
		Value:     []byte("bad"),
		Headers:   []client.Header{{Key: "trace", Value: []byte("net-trace")}},
		Timestamp: origTS,
	}); err != nil {
		t.Fatalf("publish poison: %v", err)
	}
	if _, err := producer.Publish(ctx, "orders", 0, client.Message{MessageID: []byte("net-ok"), Value: []byte("good")}); err != nil {
		t.Fatalf("publish normal: %v", err)
	}

	first, err := consumer.Fetch(ctx, "g", "orders", 0, 1, 0)
	if err != nil || len(first.Messages) != 1 || first.Messages[0].Offset != 0 || first.Messages[0].Attempt != 0 {
		t.Fatalf("first fetch = %+v err=%v", first, err)
	}
	// A non-owner cannot NACK the partition.
	if _, err := other.Nack(ctx, "g", "orders", 0, 0, "steal"); err == nil {
		t.Fatal("non-owner NACK succeeded")
	} else if se := statusError(t, err); se.Status != protocol.StatusNotPartitionOwner {
		t.Fatalf("non-owner NACK status = %s, want NOT_PARTITION_OWNER", se.Status)
	}

	// Attempt 1 <= max_retries=1: retry after 120ms.
	retry, err := consumer.Nack(ctx, "g", "orders", 0, 0, "transient failure")
	if err != nil {
		t.Fatalf("Nack 1: %v", err)
	}
	if retry.Attempt != 1 || retry.MaxRetries != 1 || retry.RetryAfterMs != 120 || !retry.WillRetry || retry.DeadLettered || retry.CommittedOffset != 0 {
		t.Fatalf("Nack 1 result = %+v", retry)
	}

	// Long-poll wakes at backoff and redelivers only the poison message; the
	// normal offset 1 stays paused until retry resolves.
	start := time.Now()
	second, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 2*time.Second)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Fetch after NACK: %v", err)
	}
	if len(second.Messages) != 1 || second.Messages[0].Offset != 0 || second.Messages[0].Attempt != 1 || second.CommittedOffset != 0 {
		t.Fatalf("retry fetch = %+v, want only offset 0 attempt 1 committed 0", second)
	}
	if elapsed < 50*time.Millisecond || elapsed > 1500*time.Millisecond {
		t.Fatalf("retry fetch waited %v, want ~120ms backoff", elapsed)
	}

	// Attempt 2 > max_retries=1: write DLQ then commit original offset 0.
	dlq, err := consumer.Nack(ctx, "g", "orders", 0, 0, "permanent failure")
	if err != nil {
		t.Fatalf("Nack 2: %v", err)
	}
	if dlq.Attempt != 2 || dlq.MaxRetries != 1 || dlq.RetryAfterMs != 0 || dlq.WillRetry || !dlq.DeadLettered || dlq.CommittedOffset != 1 {
		t.Fatalf("Nack 2 result = %+v", dlq)
	}
	// NACK on an already acknowledged / non-in-flight offset is rejected.
	if _, err := consumer.Nack(ctx, "g", "orders", 0, 0, "again"); err == nil {
		t.Fatal("NACK of non-in-flight offset succeeded")
	} else if se := statusError(t, err); se.Status != protocol.StatusInvalidAckOffset {
		t.Fatalf("stale NACK status = %s, want INVALID_ACK_OFFSET", se.Status)
	}

	next, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(next.Messages) != 1 || next.Messages[0].Offset != 1 || next.Messages[0].Attempt != 0 || next.CommittedOffset != 1 {
		t.Fatalf("normal message after DLQ = %+v err=%v", next, err)
	}
	if committed, err := consumer.Ack(ctx, "g", "orders", 0, []uint64{1}); err != nil || committed != 2 {
		t.Fatalf("Ack normal message = %d, %v; want 2", committed, err)
	}

	// The internal DLQ topic is readable like any topic and carries metadata headers.
	dlqRes, err := audit.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0)
	if err != nil || len(dlqRes.Messages) != 1 {
		t.Fatalf("DLQ fetch = %+v err=%v", dlqRes, err)
	}
	dlqMsg := dlqRes.Messages[0]
	if string(dlqMsg.MessageID) != "net-poison" || string(dlqMsg.Key) != "pk" || string(dlqMsg.Value) != "bad" {
		t.Fatalf("DLQ payload = id=%q key=%q value=%q", dlqMsg.MessageID, dlqMsg.Key, dlqMsg.Value)
	}
	headers := clientHeadersMap(dlqMsg.Headers)
	want := map[string]string{
		"trace":                        "net-trace",
		"gomq-dlq-original-topic":      "orders",
		"gomq-dlq-original-partition":  "0",
		"gomq-dlq-original-offset":     "0",
		"gomq-dlq-original-timestamp":  strconv.FormatInt(origTS.UnixMilli(), 10),
		"gomq-dlq-original-message-id": "net-poison",
		"gomq-dlq-group":               "g",
		"gomq-dlq-error":               "permanent failure",
		"gomq-dlq-attempts":            "2",
		"gomq-dlq-failed-at":           strconv.FormatInt(dlqMsg.Timestamp.UnixMilli(), 10),
	}
	for k, v := range want {
		if headers[k] != v {
			t.Errorf("DLQ header %s = %q, want %q", k, headers[k], v)
		}
	}
}
