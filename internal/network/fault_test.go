package network

import (
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/pkg/client"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

// TestFaultInjectionSendDisconnect aborts a producer connection in the middle
// of a PUBLISH frame. The broker must discard the partial frame, keep running,
// and accept/fetch subsequent valid messages without a phantom offset.
func TestFaultInjectionSendDisconnect(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	raw := dialRaw(t, addr)
	connectRaw(t, raw, "fault-send-disconnect")

	body, err := protocol.EncodePublishRequest(protocol.PublishRequest{
		Records: []protocol.PublishRecord{{
			Topic:     "orders",
			Partition: 0,
			Value:     []byte("partial-frame-must-not-appear"),
		}},
	})
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	wire, err := protocol.Encode(reqFrame(protocol.CmdPublish, 7, body))
	if err != nil {
		t.Fatalf("protocol.Encode: %v", err)
	}
	if err := raw.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if _, err := raw.Write(wire[:len(wire)/2]); err != nil {
		t.Fatalf("write partial frame: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("abrupt close: %v", err)
	}
	waitFor(t, 3*time.Second, "aborted connection cleanup", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})

	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "fault-healthy-producer", client.RoleProducer)
	pub, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("healthy-after-abort")})
	if err != nil {
		t.Fatalf("healthy Publish after aborted send: %v", err)
	}
	if pub.Offset != 0 {
		t.Fatalf("healthy publish offset = %d, want 0 (partial frame must not commit)", pub.Offset)
	}
	consumer := dialSDK(t, addr, "fault-healthy-consumer", client.RoleConsumer)
	fres, err := consumer.Fetch(ctx, "fault-check", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("Fetch after aborted send: %v", err)
	}
	if len(fres.Messages) != 1 || fres.Messages[0].Offset != 0 || string(fres.Messages[0].Value) != "healthy-after-abort" {
		t.Fatalf("fetched after aborted send = %+v, want only healthy offset 0", fres.Messages)
	}
	if fres.HighWatermark != 1 {
		t.Fatalf("high watermark = %d, want 1", fres.HighWatermark)
	}
}

// TestFaultInjectionACKLost simulates a consumer ACKing one offset and then
// disappearing before ACKing the next (ACK lost), followed by a reconnect that
// redelivers the unacknowledged offset and safely retries an already committed
// ACK idempotently.
func TestFaultInjectionACKLost(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 10*time.Second)
	producer := dialSDK(t, addr, "fault-ack-producer", client.RoleProducer)
	for i := 0; i < 2; i++ {
		if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte{byte('0' + i)}}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	_ = producer.Close()

	consumerA := dialSDK(t, addr, "fault-ack-consumer-a", client.RoleConsumer)
	first, err := consumerA.Fetch(ctx, "ack-lost", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("consumerA Fetch: %v", err)
	}
	if len(first.Messages) != 2 {
		t.Fatalf("consumerA fetched %d messages, want 2", len(first.Messages))
	}
	committed, err := consumerA.Ack(ctx, "ack-lost", "orders", 0, []uint64{0})
	if err != nil || committed != 1 {
		t.Fatalf("consumerA Ack(0) committed=%d err=%v, want 1", committed, err)
	}
	// Connection drops before ACK(1) reaches the broker and before its response
	// could be observed.
	if err := consumerA.Close(); err != nil {
		t.Fatalf("consumerA Close: %v", err)
	}
	waitFor(t, 3*time.Second, "consumerA release", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})

	consumerB := dialSDK(t, addr, "fault-ack-consumer-b", client.RoleConsumer)
	second, err := consumerB.Fetch(ctx, "ack-lost", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("consumerB Fetch: %v", err)
	}
	if second.CommittedOffset != 1 || second.HighWatermark != 2 {
		t.Fatalf("consumerB Fetch committed=%d hw=%d, want 1/2", second.CommittedOffset, second.HighWatermark)
	}
	if len(second.Messages) != 1 || second.Messages[0].Offset != 1 {
		t.Fatalf("consumerB redelivery = %+v, want only offset 1", second.Messages)
	}
	// Retry of an already committed ACK (as if the previous response was lost).
	committed, err = consumerB.Ack(ctx, "ack-lost", "orders", 0, []uint64{0})
	if err != nil || committed != 1 {
		t.Fatalf("idempotent retry Ack(0) committed=%d err=%v, want 1", committed, err)
	}
	committed, err = consumerB.Ack(ctx, "ack-lost", "orders", 0, []uint64{1})
	if err != nil || committed != 2 {
		t.Fatalf("consumerB Ack(1) committed=%d err=%v, want 2", committed, err)
	}
	empty, err := consumerB.Fetch(ctx, "ack-lost", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("final Fetch: %v", err)
	}
	if len(empty.Messages) != 0 || empty.CommittedOffset != 2 || empty.HighWatermark != 2 {
		t.Fatalf("final Fetch = %+v, want empty at committed=hw=2", empty)
	}
}
