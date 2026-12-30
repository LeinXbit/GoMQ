package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

// TestConcurrentTopicCreateAndAccess creates unique topics, races duplicate
// topic creation, and concurrently resolves/reads topic metadata and publishes
// to an existing topic.
func TestConcurrentTopicCreateAndAccess(t *testing.T) {
	b := startTestBroker(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const (
		uniqueTopics    = 24
		duplicateRacers = 16
		publishers      = 6
		perPublisher    = 10
	)
	errCh := make(chan error, uniqueTopics+duplicateRacers+publishers+8)

	var duplicateWins atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < uniqueTopics; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := b.CreateTopic(ctx, fmt.Sprintf("concurrent-%02d", i), 2); err != nil {
				errCh <- fmt.Errorf("create unique topic %d: %w", i, err)
			}
		}(i)
	}
	for i := 0; i < duplicateRacers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := b.CreateTopic(ctx, "shared-race", 4)
			switch {
			case err == nil:
				duplicateWins.Add(1)
			case errors.Is(err, ErrTopicExists):
				// expected for every racer except the winner
			default:
				errCh <- fmt.Errorf("duplicate create unexpected error: %w", err)
			}
		}()
	}

	offsets := make(chan uint64, publishers*perPublisher)
	for i := 0; i < publishers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < perPublisher; j++ {
				out, err := b.PublishMessage(ctx, "orders", 0, &model.Message{
					Value: []byte(fmt.Sprintf("concurrent-%d-%d", id, j)),
				})
				if err != nil {
					errCh <- fmt.Errorf("publisher %d message %d: %w", id, j, err)
					return
				}
				offsets <- out.Offset
			}
		}(i)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				topics := b.Topics()
				if len(topics) == 0 {
					errCh <- errors.New("Topics returned empty slice")
					return
				}
				if _, err := b.ResolvePartition("orders", -1, nil); err != nil {
					errCh <- fmt.Errorf("ResolvePartition: %w", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(offsets)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent topic access: %v", err)
	}
	if got := duplicateWins.Load(); got != 1 {
		t.Fatalf("duplicate topic creators succeeded %d times, want exactly 1", got)
	}
	seen := make(map[uint64]bool, publishers*perPublisher)
	for off := range offsets {
		if seen[off] {
			t.Fatalf("duplicate publish offset %d", off)
		}
		seen[off] = true
	}
	wantTotal := publishers * perPublisher
	if len(seen) != wantTotal {
		t.Fatalf("distinct offsets = %d, want %d", len(seen), wantTotal)
	}
	for off := uint64(0); off < uint64(wantTotal); off++ {
		if !seen[off] {
			t.Fatalf("missing publish offset %d", off)
		}
	}
	shared, ok := b.Topic("shared-race")
	if !ok {
		t.Fatal("shared-race topic missing")
	}
	if shared.NumPartitions() != 4 {
		t.Fatalf("shared-race partitions = %d, want 4", shared.NumPartitions())
	}
	if got := len(b.Topics()); got != 1+uniqueTopics+1 {
		t.Fatalf("topics = %d, want %d", got, 1+uniqueTopics+1)
	}
}

// TestPublishStorageFailureDoesNotAdvanceHighWatermark closes the partition WAL
// and verifies a publish surfaces ErrStorageFailure without advancing state or
// closing the partition notification channel.
func TestPublishStorageFailureDoesNotAdvanceHighWatermark(t *testing.T) {
	b := startTestBroker(t, 1)
	ctx := context.Background()
	topic, ok := b.Topic("orders")
	if !ok {
		t.Fatal("orders topic missing")
	}
	partition, ok := topic.Partition(0)
	if !ok {
		t.Fatal("orders partition 0 missing")
	}
	if err := partition.log.Close(ctx); err != nil {
		t.Fatalf("close partition log: %v", err)
	}
	out, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("must-fail")})
	if !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("PublishMessage err = %v, want ErrStorageFailure", err)
	}
	if out.Offset != 0 {
		t.Fatalf("failed publish returned offset %d, want zero value", out.Offset)
	}
	if hw := partition.log.HighWatermark(); hw != 0 {
		t.Fatalf("high watermark after failed publish = %d, want 0", hw)
	}
	select {
	case <-partition.notifyCh:
		t.Fatal("failed publish closed notifyCh")
	default:
	}
}
