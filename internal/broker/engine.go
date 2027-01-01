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
func (b *Broker) PublishMessage(ctx context.Context, topic string, partition int32, msg *model.Message) (PublishOutcome, error) {
	outcomes, err := b.PublishBatch(ctx, topic, partition, []*model.Message{msg})
	if err != nil {
		return PublishOutcome{}, err
	}
	if len(outcomes) != 1 {
		return PublishOutcome{}, fmt.Errorf("%w: unexpected publish outcome count %d", ErrStorageFailure, len(outcomes))
	}
	return outcomes[0], nil
}

// PublishBatch appends msgs to one explicit partition in a single storage
// writer request, assigning contiguous offsets in input order. In sync mode
// the batch is fsynced once before success is returned; in batch mode it is
// one group-commit request rather than one request per record.
func (b *Broker) PublishBatch(ctx context.Context, topic string, partition int32, msgs []*model.Message) (outcomes []PublishOutcome, err error) {
	start := time.Now()
	metricTopic := topic
	if model.ValidateUserTopicName(topic) != nil {
		metricTopic = "_invalid"
	}
	defer func() {
		for range msgs {
			b.metrics.RecordPublish(metricTopic, partition, time.Since(start), err)
		}
	}()
	if len(msgs) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := model.ValidateUserTopicName(topic); err != nil {
		return nil, err
	}
	b.mu.RLock()
	if b.state != StateRunning {
		state := b.state
		b.mu.RUnlock()
		return nil, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, state)
	}
	t, ok := b.topics[topic]
	if !ok {
		b.mu.RUnlock()
		return nil, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	p, ok := t.Partition(partition)
	b.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: partition %d", ErrInvalidPartition, partition)
	}

	stored, err := p.appendBatch(ctx, msgs)
	if err != nil {
		if errors.Is(err, storage.ErrRecordTooLarge) {
			return nil, fmt.Errorf("%w: %v", ErrMessageTooLarge, err)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %v", ErrStorageFailure, err)
	}
	b.metrics.SetStorageBytes(topic, partition, p.log.TotalSize())
	outcomes = make([]PublishOutcome, len(stored))
	for i, res := range stored {
		outcomes[i] = PublishOutcome{
			Partition: p.ID,
			Offset:    res.Offset,
			Timestamp: time.UnixMilli(res.Timestamp).UTC(),
		}
	}
	return outcomes, nil
}
