package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/LeinXbit/GoMQ/internal/model"
)

func TestPublishRejectsInternalTopics(t *testing.T) {
	ctx := context.Background()
	b := newTestBroker(t, testConfig(t))
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	for _, topic := range []string{"__dlq.orders", "__internal"} {
		if _, err := b.PublishMessage(ctx, topic, 0, &model.Message{Value: []byte("x")}); !errors.Is(err, model.ErrInvalidTopicName) {
			t.Errorf("PublishMessage(%q) err = %v, want ErrInvalidTopicName", topic, err)
		}
		if _, err := b.PublishBatch(ctx, topic, 0, []*model.Message{{Value: []byte("x")}}); !errors.Is(err, model.ErrInvalidTopicName) {
			t.Errorf("PublishBatch(%q) err = %v, want ErrInvalidTopicName", topic, err)
		}
		if _, ok := b.Topic(topic); ok {
			t.Errorf("internal topic %q should not be auto-created by publish", topic)
		}
	}
	if topics := b.Topics(); len(topics) != 1 || topics[0].Name != "orders" {
		t.Fatalf("topics after rejected publishes = %+v, want only orders", topics)
	}
}
