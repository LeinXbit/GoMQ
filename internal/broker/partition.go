package broker

import (
	"sync"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

// Partition is the runtime representation of one partition.
//
// In S2 its log is in-memory only; S3 replaces the storage behind the same
// broker-level API with WAL segments and S4 adds recovery.
type Partition struct {
	Topic string
	ID    int32

	mu       sync.Mutex
	messages []*model.Message // offsets are contiguous starting at 0 in memory
	notifyCh chan struct{}    // closed and replaced on every append (broadcast)
}

func newPartition(topic string, id int32) *Partition {
	return &Partition{
		Topic:    topic,
		ID:       id,
		notifyCh: make(chan struct{}),
	}
}

// append stores a cloned message and assigns the next offset and timestamp.
func (p *Partition) append(msg *model.Message) model.Message {
	p.mu.Lock()
	defer p.mu.Unlock()

	offset := uint64(len(p.messages))
	ts := msg.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	stored := &model.Message{
		ID:        msg.ID,
		Topic:     p.Topic,
		Partition: p.ID,
		Offset:    offset,
		Key:       cloneBytes(msg.Key),
		Value:     cloneBytes(msg.Value),
		Headers:   cloneHeaders(msg.Headers),
		Timestamp: ts.UTC(),
	}
	p.messages = append(p.messages, stored)

	// Broadcast to waiters: close the current channel and install a fresh one.
	close(p.notifyCh)
	p.notifyCh = make(chan struct{})
	return *stored
}

// snapshotRangeLocked copies message pointers in [start, end). Caller holds p.mu.
func (p *Partition) snapshotRangeLocked(start, end uint64) []model.Message {
	if start >= end {
		return nil
	}
	out := make([]model.Message, 0, end-start)
	for _, m := range p.messages[start:end] {
		out = append(out, *m)
	}
	return out
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func cloneHeaders(h map[string][]byte) map[string][]byte {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string][]byte, len(h))
	for k, v := range h {
		out[k] = cloneBytes(v)
	}
	return out
}
