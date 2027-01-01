package broker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

// NackOutcome reports the result of a consumer failure report (S6).
type NackOutcome struct {
	Attempt         uint16
	MaxRetries      uint16
	RetryAfterMs    uint32
	WillRetry       bool
	DeadLettered    bool
	CommittedOffset uint64
}

const (
	dlqHeaderOriginalTopic     = "gomq-dlq-original-topic"
	dlqHeaderOriginalPartition = "gomq-dlq-original-partition"
	dlqHeaderOriginalOffset    = "gomq-dlq-original-offset"
	dlqHeaderOriginalTimestamp = "gomq-dlq-original-timestamp"
	dlqHeaderOriginalMessageID = "gomq-dlq-original-message-id"
	dlqHeaderGroup             = "gomq-dlq-group"
	dlqHeaderError             = "gomq-dlq-error"
	dlqHeaderAttempts          = "gomq-dlq-attempts"
	dlqHeaderFailedAt          = "gomq-dlq-failed-at"
)

// retryBackoff returns min(initial_backoff * 2^(attempt-1), max_backoff).
// attempt is the cumulative NACK count (>= 1).
func (b *Broker) retryBackoff(attempt uint16) time.Duration {
	initial := b.cfg.Retry.InitialBackoff.Std()
	maxBackoff := b.cfg.Retry.MaxBackoff.Std()
	if initial > maxBackoff {
		return maxBackoff
	}
	d := initial
	for i := uint16(1); i < attempt; i++ {
		if d >= maxBackoff || d > maxBackoff/2 {
			return maxBackoff
		}
		d *= 2
	}
	if d > maxBackoff {
		return maxBackoff
	}
	return d
}

func retryAfterMs(d time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	ms := int64((d + time.Millisecond - 1) / time.Millisecond)
	if ms > int64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(ms)
}

// ensureDLQTopic returns the DLQ topic name for source, creating the internal
// topic on first use with the same partition count as the source topic.
func (b *Broker) ensureDLQTopic(source string) (*Topic, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != StateRunning {
		return nil, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	src, ok := b.topics[source]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTopicNotFound, source)
	}
	name, err := model.DLQTopicName(source)
	if err != nil {
		return nil, fmt.Errorf("build dlq topic name: %w", err)
	}
	if existing, ok := b.topics[name]; ok {
		if existing.NumPartitions() != src.NumPartitions() {
			return nil, fmt.Errorf("dlq topic %q has %d partitions, source %q has %d",
				name, existing.NumPartitions(), source, src.NumPartitions())
		}
		return existing, nil
	}
	if err := b.createTopicLocked(name, src.NumPartitions()); err != nil {
		return nil, fmt.Errorf("create dlq topic %q: %w", name, err)
	}
	return b.topics[name], nil
}

func buildDLQMessage(original model.Message, group, topic string, partition int32, offset uint64, attempts uint16, errorMessage string, failedAt time.Time, maxPayload int64) *model.Message {
	headers := make(map[string][]byte, model.MaxHeaders)
	for k, v := range original.Headers {
		if strings.HasPrefix(k, model.ReservedHeaderPrefix) {
			continue
		}
		if len(headers) >= model.MaxHeaders {
			break
		}
		headers[k] = cloneBytes(v)
	}

	used := int64(len(original.ID) + len(original.Key) + len(original.Value))
	for k, v := range headers {
		used += int64(6 + len(k) + len(v))
	}
	addHeader := func(key string, value []byte) bool {
		if len(headers) >= model.MaxHeaders {
			return false
		}
		cost := int64(6 + len(key) + len(value))
		if used+cost > maxPayload {
			return false
		}
		headers[key] = value
		used += cost
		return true
	}

	// Add metadata in priority order. Original ID/Key/Value and stored user
	// headers are preserved first; when the original message leaves little or no
	// byte/header budget, optional DLQ metadata is omitted rather than failing
	// the dead-letter append. The error text is truncated to the remaining
	// budget when only part of it fits.
	metadata := []struct {
		key   string
		value []byte
	}{
		{dlqHeaderOriginalTopic, []byte(topic)},
		{dlqHeaderOriginalPartition, []byte(strconv.FormatInt(int64(partition), 10))},
		{dlqHeaderOriginalOffset, []byte(strconv.FormatUint(offset, 10))},
		{dlqHeaderGroup, []byte(group)},
		{dlqHeaderAttempts, []byte(strconv.FormatUint(uint64(attempts), 10))},
		{dlqHeaderFailedAt, []byte(strconv.FormatInt(failedAt.UnixMilli(), 10))},
		{dlqHeaderOriginalTimestamp, []byte(strconv.FormatInt(original.Timestamp.UnixMilli(), 10))},
	}
	for _, m := range metadata {
		addHeader(m.key, m.value)
	}
	if len(headers) < model.MaxHeaders {
		remaining := maxPayload - used - int64(6+len(dlqHeaderError))
		if remaining >= 0 {
			val := []byte(errorMessage)
			if int64(len(val)) > remaining {
				val = val[:remaining]
			}
			addHeader(dlqHeaderError, val)
		}
	}
	addHeader(dlqHeaderOriginalMessageID, []byte(original.ID))

	return &model.Message{
		ID:        original.ID,
		Key:       cloneBytes(original.Key),
		Value:     cloneBytes(original.Value),
		Headers:   headers,
		Timestamp: failedAt,
	}
}

// Nack reports a consumer processing failure for one in-flight offset.
//
// Semantics (S6):
//   - Only the partition owner may NACK; the offset must be in flight.
//   - Attempt counts cumulative failures (1-based). For attempt <= max_retries
//     the offset enters RetryPending with exponential backoff and new FETCHes
//     on the partition are paused until it is resolved.
//   - Once attempt > max_retries the original message is written to
//     __dlq.<topic> (same partition ID, DLQ metadata headers) and only after
//     that write succeeds is the original offset treated as acknowledged and
//     the contiguous committed watermark persisted via offsets.log.
//   - Any DLQ write or offsets.log failure leaves in-memory state unchanged, so
//     the original message can be redelivered and may produce a duplicate DLQ
//     entry (at-least-once; never lost).
func (b *Broker) Nack(ctx context.Context, group, topic string, partition int32, offset uint64, errorMessage string) (out NackOutcome, err error) {
	metricGroup := b.metricGroupLabel(group)
	metricTopic := b.metricTopicLabel(topic)
	defer func() {
		if err != nil {
			b.metrics.RecordNack(metricGroup, metricTopic, partition, false, false, err)
			return
		}
		b.metrics.RecordNack(metricGroup, metricTopic, partition, out.WillRetry, out.DeadLettered, nil)
	}()

	if err := ctx.Err(); err != nil {
		return NackOutcome{}, err
	}
	if err := model.ValidateGroupName(group); err != nil {
		return NackOutcome{}, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return NackOutcome{}, err
	}
	if len(errorMessage) > model.MaxNackErrorLen {
		return NackOutcome{}, fmt.Errorf("%w: %d bytes exceeds %d", ErrInvalidNackMessage, len(errorMessage), model.MaxNackErrorLen)
	}
	p, err := b.lookupConsumerPartition(topic, partition)
	if err != nil {
		return NackOutcome{}, err
	}
	session := sessionFromContext(ctx)
	key := consumerKey{group: group, topic: topic, partition: partition}

	st, offsetsLog := b.getConsumerStateAndOffsets(key)
	defer b.releaseConsumerState(st)
	st.mu.Lock()
	now := time.Now()
	if b.purgeStateLocked(st, now) {
		b.broadcastConsumer()
	}
	if !st.hasOwner || st.ownerSessionID != session.id {
		st.mu.Unlock()
		return NackOutcome{}, fmt.Errorf("%w: group %q topic %q partition %d", ErrNotPartitionOwner, group, topic, partition)
	}
	st.ownerLastActive = now
	if _, inFlight := st.inflight[offset]; !inFlight {
		st.mu.Unlock()
		return NackOutcome{}, fmt.Errorf("%w: offset %d is not in flight", ErrInvalidAckOffset, offset)
	}
	maxRetries := b.cfg.Retry.MaxRetries
	attempts := uint16(0)
	if entry, ok := st.retries[offset]; ok {
		attempts = entry.attempts
	}
	newAttempts := attempts + 1
	if int(newAttempts) <= maxRetries {
		backoff := b.retryBackoff(newAttempts)
		delete(st.inflight, offset)
		st.retries[offset] = retryEntry{attempts: newAttempts, nextAt: now.Add(backoff)}
		b.broadcastConsumer()
		b.metrics.SetConsumerLag(metricGroup, metricTopic, partition, consumerLag(p.log.HighWatermark(), st.committed))
		committed := st.committed
		st.mu.Unlock()
		return NackOutcome{
			Attempt:         newAttempts,
			MaxRetries:      uint16(maxRetries),
			RetryAfterMs:    retryAfterMs(backoff),
			WillRetry:       true,
			DeadLettered:    false,
			CommittedOffset: committed,
		}, nil
	}
	// DLQ path: release the per-key state lock before creating/looking up the
	// DLQ topic so the global lock order Broker -> Group is respected. State is
	// revalidated after reacquiring st.mu.
	st.mu.Unlock()

	dlqTopic, err := b.ensureDLQTopic(topic)
	if err != nil {
		if errors.Is(err, ErrBrokerNotRunning) || errors.Is(err, ErrTopicNotFound) {
			return NackOutcome{}, err
		}
		return NackOutcome{}, fmt.Errorf("%w: prepare dlq topic: %v", ErrStorageFailure, err)
	}
	dlqPartition, ok := dlqTopic.Partition(partition)
	if !ok {
		return NackOutcome{}, fmt.Errorf("%w: dlq topic %q missing partition %d", ErrStorageFailure, dlqTopic.Name, partition)
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	now = time.Now()
	if b.purgeStateLocked(st, now) {
		b.broadcastConsumer()
	}
	if !st.hasOwner || st.ownerSessionID != session.id {
		return NackOutcome{}, fmt.Errorf("%w: group %q topic %q partition %d", ErrNotPartitionOwner, group, topic, partition)
	}
	st.ownerLastActive = now
	if _, inFlight := st.inflight[offset]; !inFlight {
		return NackOutcome{}, fmt.Errorf("%w: offset %d is not in flight", ErrInvalidAckOffset, offset)
	}
	attempts = 0
	if entry, ok := st.retries[offset]; ok {
		attempts = entry.attempts
	}
	newAttempts = attempts + 1
	if int(newAttempts) <= maxRetries {
		// Defensive: state changed while unlocked into a retryable attempt.
		backoff := b.retryBackoff(newAttempts)
		delete(st.inflight, offset)
		st.retries[offset] = retryEntry{attempts: newAttempts, nextAt: now.Add(backoff)}
		b.broadcastConsumer()
		b.metrics.SetConsumerLag(metricGroup, metricTopic, partition, consumerLag(p.log.HighWatermark(), st.committed))
		return NackOutcome{
			Attempt:         newAttempts,
			MaxRetries:      uint16(maxRetries),
			RetryAfterMs:    retryAfterMs(backoff),
			WillRetry:       true,
			DeadLettered:    false,
			CommittedOffset: st.committed,
		}, nil
	}

	// Build the next acknowledged set and committed watermark first so missing
	// offsetsLog can be detected before writing a DLQ duplicate.
	newAcked := make(map[uint64]struct{}, len(st.acked)+1)
	for off := range st.acked {
		newAcked[off] = struct{}{}
	}
	newAcked[offset] = struct{}{}
	newCommitted := st.committed
	for {
		if _, ok := newAcked[newCommitted]; !ok {
			break
		}
		delete(newAcked, newCommitted)
		newCommitted++
	}
	if newCommitted > st.committed && offsetsLog == nil {
		return NackOutcome{}, fmt.Errorf("%w: consumer offsets log is not open", ErrStorageFailure)
	}

	batch, err := p.read(offset, 1, 0)
	if err != nil {
		return NackOutcome{}, fmt.Errorf("%w: read offset %d for dlq: %v", ErrStorageFailure, offset, err)
	}
	if len(batch) != 1 || batch[0].Offset != offset {
		return NackOutcome{}, fmt.Errorf("%w: offset %d not readable for dlq", ErrStorageFailure, offset)
	}
	original := batch[0]

	failedAt := time.Now().UTC()
	dlqMessage := buildDLQMessage(original, group, topic, partition, offset, newAttempts, errorMessage, failedAt, b.cfg.Broker.MaxMessageSize)
	if _, err := dlqPartition.append(ctx, dlqMessage); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return NackOutcome{}, err
		}
		b.log.Error("dlq append failed", "group", group, "topic", topic, "partition", partition, "offset", offset, "error", err)
		return NackOutcome{}, fmt.Errorf("%w: append dlq message: %v", ErrStorageFailure, err)
	}

	if newCommitted > st.committed {
		entry := storage.OffsetEntry{
			Group:     group,
			Topic:     topic,
			Partition: partition,
			Offset:    newCommitted,
			Timestamp: time.Now().UnixMilli(),
		}
		if err := offsetsLog.Append(ctx, entry); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return NackOutcome{}, err
			}
			return NackOutcome{}, fmt.Errorf("%w: %v", ErrStorageFailure, err)
		}
	}

	delete(st.inflight, offset)
	delete(st.retries, offset)
	st.acked = newAcked
	st.committed = newCommitted
	b.metrics.SetConsumerLag(metricGroup, metricTopic, partition, consumerLag(p.log.HighWatermark(), newCommitted))
	b.broadcastConsumer()
	return NackOutcome{
		Attempt:         newAttempts,
		MaxRetries:      uint16(maxRetries),
		RetryAfterMs:    0,
		WillRetry:       false,
		DeadLettered:    true,
		CommittedOffset: newCommitted,
	}, nil
}
