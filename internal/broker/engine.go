package broker

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

// consumerKey identifies an in-memory S2 consumer cursor.
type consumerKey struct {
	group     string
	topic     string
	partition int32
}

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

// PublishMessage appends a message to an explicit partition in memory (S2).
func (b *Broker) PublishMessage(ctx context.Context, topic string, partition int32, msg *model.Message) (PublishOutcome, error) {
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

	stored := p.append(msg)
	return PublishOutcome{Partition: stored.Partition, Offset: stored.Offset, Timestamp: stored.Timestamp}, nil
}

// Fetch pulls up to maxCount messages from the in-memory consumer cursor.
//
// S2 semantics (temporary until S5): each (group, topic, partition) has an
// in-memory cursor that advances when messages are returned (auto-commit).
// Long polling waits until data arrives, wait elapses, or ctx is canceled.
func (b *Broker) Fetch(ctx context.Context, group, topic string, partition int32, maxCount int, maxBytes int64, wait time.Duration) (FetchOutcome, error) {
	if err := model.ValidateGroupName(group); err != nil {
		return FetchOutcome{}, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return FetchOutcome{}, err
	}
	b.mu.RLock()
	if b.state != StateRunning {
		b.mu.RUnlock()
		return FetchOutcome{}, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	t, ok := b.topics[topic]
	if !ok {
		b.mu.RUnlock()
		return FetchOutcome{}, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	p, ok := t.Partition(partition)
	if !ok {
		b.mu.RUnlock()
		return FetchOutcome{}, fmt.Errorf("%w: partition %d", ErrInvalidPartition, partition)
	}
	b.mu.RUnlock()

	if maxCount <= 0 {
		maxCount = b.cfg.Consumer.MaxPollRecords
	}
	key := consumerKey{group: group, topic: topic, partition: partition}
	deadline := time.Now().Add(wait)

	for {
		if err := ctx.Err(); err != nil {
			return FetchOutcome{}, err
		}
		outcome, ready, ch := b.tryFetch(key, p, maxCount, maxBytes)
		if ready {
			return outcome, nil
		}
		if wait <= 0 {
			return outcome, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return outcome, nil
		}
		if err := waitForChange(ctx, ch, remaining); err != nil {
			return FetchOutcome{}, err
		}
	}
}

// tryFetch attempts to take a batch from the cursor. When not ready it returns
// the partition's current notification channel captured under the lock so the
// caller cannot miss a concurrent append.
func (b *Broker) tryFetch(key consumerKey, p *Partition, maxCount int, maxBytes int64) (FetchOutcome, bool, <-chan struct{}) {
	b.consumerMu.Lock()
	defer b.consumerMu.Unlock()

	cursor := b.cursors[key]

	p.mu.Lock()
	defer p.mu.Unlock()

	hw := uint64(len(p.messages))
	outcome := FetchOutcome{CommittedOffset: cursor, HighWatermark: hw}
	if cursor >= hw {
		return outcome, false, p.notifyCh
	}

	limit := hw - cursor
	if uint64(maxCount) < limit {
		limit = uint64(maxCount)
	}

	selected := make([]model.Message, 0, limit)
	var totalBytes int64
	for i := uint64(0); i < limit; i++ {
		m := p.messages[cursor+i]
		if maxBytes > 0 && len(selected) > 0 && totalBytes+messageFootprint(m) > maxBytes {
			break
		}
		selected = append(selected, *m)
		totalBytes += messageFootprint(m)
	}

	newCursor := cursor + uint64(len(selected))
	b.cursors[key] = newCursor
	outcome.CommittedOffset = newCursor
	outcome.Messages = selected
	return outcome, true, nil
}

// messageFootprint is a conservative upper-bound estimate of a message's
// contribution to a FETCH response: it covers message bytes, header encoding
// overhead and per-record fixed fields, with slack for frame/envelope fields.
func messageFootprint(m *model.Message) int64 {
	n := int64(64 + len(m.ID) + len(m.Key) + len(m.Value))
	for k, v := range m.Headers {
		n += int64(6 + len(k) + len(v))
	}
	return n
}

func waitForChange(ctx context.Context, ch <-chan struct{}, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Ack validates and acknowledges offsets against the S2 in-memory cursor.
// Because S2 auto-advances the cursor on FETCH, offsets below the current
// committed cursor are already acknowledged; offsets at or beyond it are invalid.
func (b *Broker) Ack(ctx context.Context, group, topic string, partition int32, offsets []uint64) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := model.ValidateGroupName(group); err != nil {
		return 0, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return 0, err
	}
	b.mu.RLock()
	if b.state != StateRunning {
		b.mu.RUnlock()
		return 0, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	t, ok := b.topics[topic]
	if !ok {
		b.mu.RUnlock()
		return 0, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	if _, ok := t.Partition(partition); !ok {
		b.mu.RUnlock()
		return 0, fmt.Errorf("%w: partition %d", ErrInvalidPartition, partition)
	}
	b.mu.RUnlock()

	b.consumerMu.Lock()
	defer b.consumerMu.Unlock()
	committed := b.cursors[consumerKey{group: group, topic: topic, partition: partition}]
	for _, off := range offsets {
		if off >= committed {
			return 0, fmt.Errorf("%w: offset %d (committed=%d)", ErrInvalidAckOffset, off, committed)
		}
	}
	return committed, nil
}
