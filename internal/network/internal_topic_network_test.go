package network

import (
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/pkg/client"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

func TestNetworkPublishRejectsInternalTopicWhileFetchRemainsAllowed(t *testing.T) {
	_, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Retry.MaxRetries = 0
	})
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "net-internal-producer", client.RoleBoth)
	consumer := dialSDK(t, addr, "net-internal-consumer", client.RoleConsumer)

	if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("bad")}); err != nil {
		t.Fatalf("Publish orders: %v", err)
	}
	res, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(res.Messages) != 1 {
		t.Fatalf("Fetch orders = %+v err=%v", res, err)
	}
	if out, err := consumer.Nack(ctx, "g", "orders", 0, 0, "boom"); err != nil || !out.DeadLettered {
		t.Fatalf("Nack = %+v err=%v, want dead-lettered", out, err)
	}

	// Client PUBLISH to broker-managed topics must be rejected per record.
	if _, err := producer.Publish(ctx, "__dlq.orders", 0, client.Message{Value: []byte("inject")}); err == nil {
		t.Fatal("Publish to __dlq.orders succeeded, want INVALID_TOPIC")
	} else if se := statusError(t, err); se.Status != protocol.StatusInvalidTopic {
		t.Fatalf("Publish to __dlq.orders status = %s, want INVALID_TOPIC", se.Status)
	}
	// The same connection remains usable for valid publishes.
	if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("ok")}); err != nil {
		t.Fatalf("Publish valid topic after rejection: %v", err)
	}
	// FETCH on the internal DLQ topic is still allowed for consumer/audit tools.
	audit, err := producer.Fetch(ctx, "audit", "__dlq.orders", 0, 10, 0)
	if err != nil || len(audit.Messages) != 1 || string(audit.Messages[0].Value) != "bad" {
		t.Fatalf("Fetch __dlq.orders = %+v err=%v, want one dead-lettered message", audit, err)
	}
}
