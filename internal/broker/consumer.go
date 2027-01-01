package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

// consumerKey identifies one Consumer Group's state on a single partition.
type consumerKey struct {
	group     string
	topic     string
	partition int32
}

type retryEntry struct {
	attempts uint16
	nextAt   time.Time
}

// consumerState is the in-memory per-(Group,Topic,Partition) consumer state.
// Only committed is durable (offsets.log); ownership, in-flight, retry state
// and out-of-order ACK tracking are rebuilt after restart/disconnect.
// st.mu serializes operations for this key; consumerMu only guards registry
// lookups, refs, and the offsetsLog pointer.
type consumerState struct {
	mu sync.Mutex

	committed uint64
	acked     map[uint64]struct{}
	inflight  map[uint64]time.Time
	retries   map[uint64]retryEntry

	hasOwner        bool
	ownerSessionID  uint64
	ownerClientID   string
	ownerLastActive time.Time

	// refs is guarded by Broker.consumerMu and counts active Fetch/Ack/Nack
	// operations pinning this state. lastUsed is Unix nanoseconds of the last
	// acquire/release and is read by the idle-state janitor.
	refs     int
	lastUsed atomic.Int64
}

type consumerStateRef struct {
	key consumerKey
	st  *consumerState
}

// sessionIdentity carries the connection-level Consumer identity through
// Broker API calls. Direct Broker callers that do not attach a session use a
// stable local fallback session.
type sessionIdentity struct {
	id       uint64
	clientID string
}

type sessionContextKey struct{}

const localSessionID uint64 = ^uint64(0)

// WithClientSession attaches a network connection session identity to ctx.
// FETCH claims partition ownership for the session, ACK requires ownership,
// and same-ClientID reconnect fencing transfers ownership to the new session.
func WithClientSession(ctx context.Context, sessionID uint64, clientID string) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, sessionIdentity{id: sessionID, clientID: clientID})
}

func sessionFromContext(ctx context.Context) sessionIdentity {
	if v, ok := ctx.Value(sessionContextKey{}).(sessionIdentity); ok {
		return v
	}
	return sessionIdentity{id: localSessionID, clientID: "local"}
}

func (b *Broker) lookupConsumerPartition(topic string, partition int32) (*Partition, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.state != StateRunning {
		return nil, fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	t, ok := b.topics[topic]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTopicNotFound, topic)
	}
	p, ok := t.Partition(partition)
	if !ok {
		return nil, fmt.Errorf("%w: partition %d", ErrInvalidPartition, partition)
	}
	return p, nil
}

func (b *Broker) consumerChangeChan() <-chan struct{} {
	b.consumerNotifyMu.Lock()
	defer b.consumerNotifyMu.Unlock()
	return b.consumerNotify
}

func (b *Broker) broadcastConsumer() {
	b.consumerNotifyMu.Lock()
	close(b.consumerNotify)
	b.consumerNotify = make(chan struct{})
	b.consumerNotifyMu.Unlock()
}

// getConsumerStateAndOffsets atomically snapshots the state and offsetsLog
// pointer under the registry lock, then releases the registry lock before the
// caller locks st.mu. It increments the state's refs so the idle janitor cannot
// evict it while the caller uses it; the caller must call releaseConsumerState
// when finished.
func (b *Broker) getConsumerStateAndOffsets(key consumerKey) (*consumerState, *storage.OffsetsLog) {
	b.consumerMu.Lock()
	defer b.consumerMu.Unlock()
	st, ok := b.consumers[key]
	if !ok {
		var committed uint64
		if b.offsetsLog != nil {
			committed = b.offsetsLog.Lookup(key.group, key.topic, key.partition)
		}
		st = &consumerState{
			committed: committed,
			acked:     make(map[uint64]struct{}),
			inflight:  make(map[uint64]time.Time),
			retries:   make(map[uint64]retryEntry),
		}
		b.consumers[key] = st
	}
	st.refs++
	st.lastUsed.Store(time.Now().UnixNano())
	return st, b.offsetsLog
}

func (b *Broker) releaseConsumerState(st *consumerState) {
	if st == nil {
		return
	}
	b.consumerMu.Lock()
	if st.refs > 0 {
		st.refs--
	}
	st.lastUsed.Store(time.Now().UnixNano())
	b.consumerMu.Unlock()
}

// getConsumerState returns the per-key state with one acquired reference,
// loading the persisted committed offset when created. The returned state still
// needs st.mu for field access, and the caller must releaseConsumerState.
func (b *Broker) getConsumerState(key consumerKey) *consumerState {
	st, _ := b.getConsumerStateAndOffsets(key)
	return st
}

func (b *Broker) offsetsLogSnapshot() *storage.OffsetsLog {
	b.consumerMu.Lock()
	defer b.consumerMu.Unlock()
	return b.offsetsLog
}

// snapshotConsumerStates returns a point-in-time list of state pointers. The
// registry lock is released before callers lock individual states.
func (b *Broker) snapshotConsumerStates() []consumerStateRef {
	b.consumerMu.Lock()
	out := make([]consumerStateRef, 0, len(b.consumers))
	for key, st := range b.consumers {
		out = append(out, consumerStateRef{key: key, st: st})
	}
	b.consumerMu.Unlock()
	return out
}

func clearConsumerLeaseLocked(st *consumerState) {
	st.hasOwner = false
	st.ownerSessionID = 0
	st.ownerClientID = ""
	st.ownerLastActive = time.Time{}
	st.acked = make(map[uint64]struct{})
	st.inflight = make(map[uint64]time.Time)
	st.retries = make(map[uint64]retryEntry)
}

// purgeStateLocked releases an idle ownership lease after session_timeout and
// removes in-flight entries whose visibility timeout has elapsed. It reports
// whether any state changed so callers can wake long-poll waiters.
func (b *Broker) purgeStateLocked(st *consumerState, now time.Time) bool {
	changed := false
	if st.hasOwner && now.Sub(st.ownerLastActive) > b.cfg.Consumer.SessionTimeout.Std() {
		clearConsumerLeaseLocked(st)
		return true
	}
	for off, expiresAt := range st.inflight {
		if !expiresAt.After(now) {
			delete(st.inflight, off)
			changed = true
		}
	}
	return changed
}

// AttachClientSession transfers all partition ownership held by clientID to a
// newly connected session (same-ClientID fencing). Old in-flight state and
// uncommitted out-of-order ACKs are discarded; committed offsets are kept.
func (b *Broker) AttachClientSession(clientID string, sessionID uint64) {
	if clientID == "" {
		return
	}
	now := time.Now()
	changed := false
	for _, ref := range b.snapshotConsumerStates() {
		st := ref.st
		st.mu.Lock()
		if !st.hasOwner || st.ownerClientID != clientID {
			st.mu.Unlock()
			continue
		}
		if st.ownerSessionID == sessionID {
			st.ownerLastActive = now
			st.mu.Unlock()
			continue
		}
		st.ownerSessionID = sessionID
		st.ownerLastActive = now
		st.acked = make(map[uint64]struct{})
		st.inflight = make(map[uint64]time.Time)
		st.retries = make(map[uint64]retryEntry)
		st.mu.Unlock()
		changed = true
	}
	if changed {
		b.broadcastConsumer()
	}
}

// ReleaseSession releases all partition ownership held by sessionID when its
// connection closes or is fenced. In-flight and uncommitted ACK state for
// those partitions is discarded (messages become redeliverable) while the
// persisted committed offsets are retained.
func (b *Broker) ReleaseSession(sessionID uint64) {
	changed := false
	for _, ref := range b.snapshotConsumerStates() {
		st := ref.st
		st.mu.Lock()
		if st.hasOwner && st.ownerSessionID == sessionID {
			clearConsumerLeaseLocked(st)
			changed = true
		}
		st.mu.Unlock()
	}
	if changed {
		b.broadcastConsumer()
	}
}

// Heartbeat keeps the calling session's partition ownership leases alive.
// Visibility deadlines remain fixed from delivery time; if a lease has
// already expired it is released instead of being revived.
func (b *Broker) Heartbeat(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.RLock()
	state := b.state
	b.mu.RUnlock()
	if state != StateRunning {
		return fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, state)
	}
	session := sessionFromContext(ctx)
	now := time.Now()
	changed := false
	for _, ref := range b.snapshotConsumerStates() {
		st := ref.st
		st.mu.Lock()
		if !st.hasOwner || st.ownerSessionID != session.id {
			st.mu.Unlock()
			continue
		}
		if b.purgeStateLocked(st, now) {
			changed = true
		}
		if st.hasOwner && st.ownerSessionID == session.id {
			st.ownerLastActive = now
		}
		st.mu.Unlock()
	}
	if changed {
		b.broadcastConsumer()
	}
	return nil
}

// Fetch pulls up to maxCount deliverable messages for a Consumer Group.
//
// S5 semantics:
//   - The first FETCH from a session claims partition ownership; another
//     active session receives ErrPartitionOwnedByOther.
//   - FETCH does not advance CommittedOffset. Returned messages enter the
//     in-flight window with a visibility deadline now+visibility_timeout.
//   - Selection starts at CommittedOffset, skips Acked offsets and active
//     in-flight offsets, respects max_inflight, max_poll_records and the
//     maxBytes soft budget.
//   - When the in-flight window is full, FETCH returns immediately with OK and
//     zero messages. Otherwise long polling waits for appends, ACK/release
//     wakeups, retry backoff deadlines, or the next visibility expiry until
//     wait elapses or ctx ends.
//   - While a retry is pending for the partition, only the lowest pending retry
//     offset is eligible after its backoff; new messages are paused (S6).
func (b *Broker) Fetch(ctx context.Context, group, topic string, partition int32, maxCount int, maxBytes int64, wait time.Duration) (out FetchOutcome, err error) {
	start := time.Now()
	metricGroup := b.metricGroupLabel(group)
	metricTopic := b.metricTopicLabel(topic)
	defer func() {
		b.metrics.RecordFetch(metricGroup, metricTopic, partition, len(out.Messages), time.Since(start), err)
		if b.metrics != nil && err == nil {
			b.metrics.SetConsumerLag(metricGroup, metricTopic, partition, consumerLag(out.HighWatermark, out.CommittedOffset))
		}
	}()

	if err := ctx.Err(); err != nil {
		return FetchOutcome{}, err
	}
	if err := model.ValidateGroupName(group); err != nil {
		return FetchOutcome{}, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return FetchOutcome{}, err
	}
	p, err := b.lookupConsumerPartition(topic, partition)
	if err != nil {
		return FetchOutcome{}, err
	}
	maxPoll := b.cfg.Consumer.MaxPollRecords
	if maxCount <= 0 || maxCount > maxPoll {
		maxCount = maxPoll
	}

	session := sessionFromContext(ctx)
	key := consumerKey{group: group, topic: topic, partition: partition}
	deadline := time.Now().Add(wait)
	leaseRefresh := b.cfg.Consumer.SessionTimeout.Std() / 2
	if leaseRefresh <= 0 {
		leaseRefresh = time.Millisecond
	}

	for {
		if err := ctx.Err(); err != nil {
			return FetchOutcome{}, err
		}
		outcome, ready, publishCh, consumerCh, nextExpiry, err := b.tryFetch(session, key, p, maxCount, maxBytes)
		if err != nil {
			return FetchOutcome{}, err
		}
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
		sleep := remaining
		// Refresh the ownership lease while a long-poll request is pending
		// so an actively waiting FETCH cannot lose ownership/in-flight state.
		if leaseRefresh < sleep {
			sleep = leaseRefresh
		}
		if !nextExpiry.IsZero() {
			if until := time.Until(nextExpiry); until <= 0 {
				continue
			} else if until < sleep {
				sleep = until
			}
		}
		if err := waitForConsumerChange(ctx, publishCh, consumerCh, sleep); err != nil {
			return FetchOutcome{}, err
		}
	}
}

func waitForConsumerChange(ctx context.Context, publishCh, consumerCh <-chan struct{}, timeout time.Duration) error {
	if timeout <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-publishCh:
		return nil
	case <-consumerCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (b *Broker) tryFetch(session sessionIdentity, key consumerKey, p *Partition, maxCount int, maxBytes int64) (FetchOutcome, bool, <-chan struct{}, <-chan struct{}, time.Time, error) {
	st := b.getConsumerState(key)
	defer b.releaseConsumerState(st)
	st.mu.Lock()
	defer st.mu.Unlock()

	now := time.Now()
	publishCh := p.waitChan()
	consumerCh := b.consumerChangeChan()
	changed := b.purgeStateLocked(st, now)
	if st.hasOwner {
		if st.ownerSessionID != session.id {
			if changed {
				b.broadcastConsumer()
			}
			return FetchOutcome{}, false, nil, nil, time.Time{}, fmt.Errorf("%w: group %q topic %q partition %d owned by client %q",
				ErrPartitionOwnedByOther, key.group, key.topic, key.partition, st.ownerClientID)
		}
		st.ownerLastActive = now
		if st.ownerClientID == "" {
			st.ownerClientID = session.clientID
		}
	} else {
		st.hasOwner = true
		st.ownerSessionID = session.id
		st.ownerClientID = session.clientID
		st.ownerLastActive = now
		changed = true
	}
	if changed {
		b.broadcastConsumer()
	}

	hw := p.log.HighWatermark()
	base := FetchOutcome{CommittedOffset: st.committed, HighWatermark: hw}
	maxInflight := b.cfg.Consumer.MaxInflight
	if len(st.inflight) >= maxInflight {
		// Window full: return immediately without blocking.
		return base, true, nil, nil, time.Time{}, nil
	}
	capacity := maxInflight - len(st.inflight)
	if capacity > maxCount {
		capacity = maxCount
	}
	if capacity <= 0 {
		return base, true, nil, nil, time.Time{}, nil
	}

	messages, retryNext, err := b.selectFetchMessagesLocked(st, p, hw, capacity, maxBytes, now)
	if err != nil {
		return FetchOutcome{}, false, nil, nil, time.Time{}, err
	}
	if len(messages) > 0 {
		expiresAt := now.Add(b.cfg.Consumer.VisibilityTimeout.Std())
		for _, m := range messages {
			st.inflight[m.Offset] = expiresAt
		}
		out := FetchOutcome{
			CommittedOffset: st.committed,
			HighWatermark:   p.log.HighWatermark(),
			Messages:        messages,
		}
		b.broadcastConsumer()
		return out, true, nil, nil, time.Time{}, nil
	}

	var nextExpiry time.Time
	for _, expiresAt := range st.inflight {
		if nextExpiry.IsZero() || expiresAt.Before(nextExpiry) {
			nextExpiry = expiresAt
		}
	}
	if !retryNext.IsZero() && (nextExpiry.IsZero() || retryNext.Before(nextExpiry)) {
		nextExpiry = retryNext
	}
	return base, false, publishCh, consumerCh, nextExpiry, nil
}

// selectFetchMessagesLocked chooses messages for one FETCH.
//
// S6 ordering rule: while any retry entry exists for the group/partition, new
// messages are paused. The lowest-offset pending retry is the only candidate:
// before its backoff deadline the partition returns nothing (long-poll wakes at
// the deadline); once due and not currently in flight it is redelivered alone
// with its Attempt count. Normal sequential selection resumes after every
// retry entry is resolved by ACK or DLQ.
func (b *Broker) selectFetchMessagesLocked(st *consumerState, p *Partition, hw uint64, capacity int, maxBytes int64, now time.Time) ([]model.Message, time.Time, error) {
	if len(st.retries) > 0 {
		var retryOffset uint64
		var retry retryEntry
		first := true
		for off, entry := range st.retries {
			if first || off < retryOffset {
				retryOffset = off
				retry = entry
				first = false
			}
		}
		if now.Before(retry.nextAt) {
			return nil, retry.nextAt, nil
		}
		if _, inFlight := st.inflight[retryOffset]; inFlight {
			// The retried delivery is waiting for ACK/NACK/visibility expiry;
			// do not deliver later messages while retry is unresolved.
			return nil, time.Time{}, nil
		}
		if _, acked := st.acked[retryOffset]; acked || retryOffset < st.committed || retryOffset >= hw {
			// Defensive: resolved retry entries are removed on ACK/DLQ; if an
			// inconsistent entry is observed, do not deliver it again.
			delete(st.retries, retryOffset)
			return nil, time.Time{}, nil
		}
		batch, err := p.read(retryOffset, 1, 0)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("%w: read retry offset %d: %v", ErrStorageFailure, retryOffset, err)
		}
		if len(batch) != 1 || batch[0].Offset != retryOffset {
			return nil, time.Time{}, fmt.Errorf("%w: retry offset %d not readable below high watermark %d", ErrStorageFailure, retryOffset, hw)
		}
		msg := batch[0]
		msg.Attempt = retry.attempts
		return []model.Message{msg}, time.Time{}, nil
	}

	var out []model.Message
	var totalBytes int64
	cursor := st.committed
	for cursor < hw && len(out) < capacity {
		chunk := capacity - len(out)
		if chunk > 256 {
			chunk = 256
		}
		batch, err := p.read(cursor, chunk, 0)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("%w: read offset %d: %v", ErrStorageFailure, cursor, err)
		}
		if len(batch) == 0 {
			return nil, time.Time{}, fmt.Errorf("%w: no records read at offset %d below high watermark %d", ErrStorageFailure, cursor, hw)
		}
		for i, m := range batch {
			want := cursor + uint64(i)
			if m.Offset != want {
				return nil, time.Time{}, fmt.Errorf("%w: non-contiguous record offset %d at cursor %d", ErrStorageFailure, m.Offset, cursor)
			}
			if _, ok := st.inflight[m.Offset]; ok {
				continue
			}
			if _, ok := st.acked[m.Offset]; ok {
				continue
			}
			size := messageFootprint(m)
			if len(out) > 0 && maxBytes > 0 && totalBytes+size > maxBytes {
				return out, time.Time{}, nil
			}
			out = append(out, m)
			totalBytes += size
			if len(out) >= capacity {
				return out, time.Time{}, nil
			}
		}
		cursor += uint64(len(batch))
	}
	return out, time.Time{}, nil
}

func messageFootprint(m model.Message) int64 {
	size := int64(storage.RecordOverhead + len(m.ID) + len(m.Key) + len(m.Value))
	for k, v := range m.Headers {
		size += int64(6 + len(k) + len(v))
	}
	return size
}

// Ack acknowledges in-flight offsets for the owning session. Acked offsets are
// tracked out of order in memory; CommittedOffset advances only across a
// contiguous prefix and is persisted (append+fsync to offsets.log) before the
// new value is returned. Offsets below committed and repeated ACKs are
// idempotent; unknown offsets return ErrInvalidAckOffset; non-owners return
// ErrNotPartitionOwner.
func (b *Broker) Ack(ctx context.Context, group, topic string, partition int32, offsets []uint64) (committed uint64, err error) {
	start := time.Now()
	metricGroup := b.metricGroupLabel(group)
	metricTopic := b.metricTopicLabel(topic)
	defer func() {
		b.metrics.RecordAck(metricGroup, metricTopic, partition, time.Since(start), err)
	}()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := model.ValidateGroupName(group); err != nil {
		return 0, err
	}
	if err := model.ValidateTopicName(topic); err != nil {
		return 0, err
	}
	if len(offsets) == 0 {
		return 0, fmt.Errorf("%w: empty ACK offset list", ErrInvalidAckOffset)
	}
	p, err := b.lookupConsumerPartition(topic, partition)
	if err != nil {
		return 0, err
	}
	session := sessionFromContext(ctx)
	key := consumerKey{group: group, topic: topic, partition: partition}

	st, offsetsLog := b.getConsumerStateAndOffsets(key)
	defer b.releaseConsumerState(st)
	st.mu.Lock()
	defer st.mu.Unlock()
	now := time.Now()
	if b.purgeStateLocked(st, now) {
		b.broadcastConsumer()
	}
	if !st.hasOwner || st.ownerSessionID != session.id {
		return 0, fmt.Errorf("%w: group %q topic %q partition %d", ErrNotPartitionOwner, group, topic, partition)
	}
	st.ownerLastActive = now
	hw := p.log.HighWatermark()

	// Validate the entire batch before mutating anything.
	for _, off := range offsets {
		if off < st.committed {
			continue
		}
		if _, done := st.acked[off]; done {
			continue
		}
		if _, inFlight := st.inflight[off]; inFlight {
			continue
		}
		if off >= hw {
			return 0, fmt.Errorf("%w: offset %d >= high watermark %d", ErrInvalidAckOffset, off, hw)
		}
		return 0, fmt.Errorf("%w: offset %d is not in flight", ErrInvalidAckOffset, off)
	}

	newAcked := make(map[uint64]struct{}, len(st.acked)+len(offsets))
	for off := range st.acked {
		newAcked[off] = struct{}{}
	}
	removeInflight := make([]uint64, 0, len(offsets))
	for _, off := range offsets {
		if off < st.committed {
			continue
		}
		if _, done := newAcked[off]; done {
			continue
		}
		newAcked[off] = struct{}{}
		removeInflight = append(removeInflight, off)
	}
	newCommitted := st.committed
	for {
		if _, ok := newAcked[newCommitted]; !ok {
			break
		}
		delete(newAcked, newCommitted)
		newCommitted++
	}

	if newCommitted > st.committed {
		if offsetsLog == nil {
			return 0, fmt.Errorf("%w: consumer offsets log is not open", ErrStorageFailure)
		}
		entry := storage.OffsetEntry{
			Group:     group,
			Topic:     topic,
			Partition: partition,
			Offset:    newCommitted,
			Timestamp: now.UnixMilli(),
		}
		if err := offsetsLog.Append(ctx, entry); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return 0, err
			}
			return 0, fmt.Errorf("%w: %v", ErrStorageFailure, err)
		}
	}

	mutated := len(removeInflight) > 0 || newCommitted != st.committed
	st.acked = newAcked
	for _, off := range removeInflight {
		delete(st.inflight, off)
		delete(st.retries, off)
	}
	st.committed = newCommitted
	b.metrics.SetConsumerLag(metricGroup, metricTopic, partition, consumerLag(hw, newCommitted))
	if mutated {
		b.broadcastConsumer()
	}
	return newCommitted, nil
}
