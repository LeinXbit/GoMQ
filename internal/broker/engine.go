package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

// PublishOutcome is the result of one successful append.
type PublishOutcome struct {
	Partition int32
	Offset    uint64
	Timestamp time.Time
}

// FetchOutcome is the result of one pull.
type FetchOutcome struct {
	CommittedOffset uint64
	HighWatermark   uint64
	Messages        []model.Message
}

// ResolvePartition maps a requested partition (>= 0 explicit, -1 routed) to a
// concrete partition ID in [0, partitions).
// Routing for -1: non-empty key uses FNV-1a 32-bit hash; empty key uses round-robin.
func (b *Broker) ResolvePartition(topic string, partition int32, key []byte) (int32, error) {
	if err := model.ValidateTopicName(topic); err != nil {
		return 0, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.state != StateRunning {
		return 0, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	t, ok := b.topics[topic]
	if !ok {
		return 0, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	count := uint32(len(t.partitions))
	if partition == -1 {
		if len(key) > 0 {
			h := fnv.New32a()
			_, _ = h.Write(key)
			return int32(h.Sum32() % count), nil
		}
		n := t.rr.Add(1) - 1
		return int32(n % count), nil
	}
	if partition < 0 || partition >= int32(count) {
		return 0, fmt.Errorf("%w: partition %d out of range [0,%d)", ErrInvalidPartition, partition, count)
	}
	return partition, nil
}

// PublishMessage appends a message to an explicit partition through the
// partition WAL writer (S3). Success is returned only after the record is
// fsynced according to storage.sync_policy.
func (b *Broker) PublishMessage(ctx context.Context, topic string, partition int32, msg *model.Message) (out PublishOutcome, err error) {
	start := time.Now()
	metricTopic := topic
	if model.ValidateTopicName(topic) != nil {
		metricTopic = "_invalid"
	}
	defer func() {
		b.metrics.RecordPublish(metricTopic, partition, time.Since(start), err)
	}()

	if err := ctx.Err(); err != nil {
		return PublishOutcome{}, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return PublishOutcome{}, err
	}
	b.mu.RLock()
	if b.state != StateRunning {
		b.mu.RUnlock()
		return PublishOutcome{}, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	t, ok := b.topics[topic]
	if !ok {
		b.mu.RUnlock()
		return PublishOutcome{}, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	p, ok := t.Partition(partition)
	if !ok {
		b.mu.RUnlock()
		return PublishOutcome{}, fmt.Errorf("%w: partition %d", ErrInvalidPartition, partition)
	}
	b.mu.RUnlock()

	stored, err := p.append(ctx, msg)
	if err != nil {
		if errors.Is(err, storage.ErrRecordTooLarge) {
			return PublishOutcome{}, fmt.Errorf("%w: %v", ErrMessageTooLarge, err)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return PublishOutcome{}, err
		}
		return PublishOutcome{}, fmt.Errorf("%w: %v", ErrStorageFailure, err)
	}
	b.metrics.SetStorageBytes(topic, partition, p.log.TotalSize())
	return PublishOutcome{Partition: stored.Partition, Offset: stored.Offset, Timestamp: stored.Timestamp}, nil
}
