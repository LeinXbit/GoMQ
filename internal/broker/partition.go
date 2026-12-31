package broker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

// Partition is the runtime representation of one partition backed by a
// per-partition WAL writer goroutine (S3). ACK state, consumer groups and
// persisted offsets are added in S5.
type Partition struct {
	Topic string
	ID    int32

	log *storage.PartitionLog

	mu       sync.Mutex
	notifyCh chan struct{} // closed and replaced on every successful append
}

func newPartition(topic string, id int32, cfg config.Config, logger *slog.Logger) (*Partition, error) {
	dir := storage.PartitionDir(cfg.Broker.DataDir, topic, id)
	log, err := storage.OpenPartitionLog(storage.LogOptions{
		Dir:            dir,
		MaxMessageSize: cfg.Broker.MaxMessageSize,
		SegmentSize:    cfg.Storage.SegmentSize,
		IndexInterval:  cfg.Storage.IndexInterval,
		SyncPolicy:     cfg.Storage.SyncPolicy,
		FlushInterval:  cfg.Storage.FlushInterval.Std(),
		BatchSize:      cfg.Producer.BatchSize,
		Logger:         logger,
		Topic:          topic,
		Partition:      id,
	})
	if err != nil {
		return nil, err
	}
	return &Partition{
		Topic:    topic,
		ID:       id,
		log:      log,
		notifyCh: make(chan struct{}),
	}, nil
}

// append persists a message through the partition WAL writer and assigns the
// next offset and storage timestamp. It broadcasts to long-poll waiters only
// after the append is durable.
func (p *Partition) append(ctx context.Context, msg *model.Message) (model.Message, error) {
	ts := msg.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	rec := storage.Record{
		Timestamp: ts.UnixMilli(),
		MessageID: []byte(msg.ID),
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   msg.Headers,
	}
	result, err := p.log.Append(ctx, rec)
	if err != nil {
		return model.Message{}, err
	}
	p.mu.Lock()
	close(p.notifyCh)
	p.notifyCh = make(chan struct{})
	p.mu.Unlock()

	return model.Message{
		ID:        msg.ID,
		Topic:     p.Topic,
		Partition: p.ID,
		Offset:    result.Offset,
		Key:       cloneBytes(msg.Key),
		Value:     cloneBytes(msg.Value),
		Headers:   cloneHeaders(msg.Headers),
		Timestamp: time.UnixMilli(result.Timestamp).UTC(),
	}, nil
}

// appendBatch persists msgs in one storage writer request and broadcasts to
// long-poll waiters once after the whole batch is durable.
func (p *Partition) appendBatch(ctx context.Context, msgs []*model.Message) ([]storage.AppendResult, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	now := time.Now()
	recs := make([]storage.Record, len(msgs))
	for i, msg := range msgs {
		ts := msg.Timestamp
		if ts.IsZero() {
			ts = now
		}
		recs[i] = storage.Record{
			Timestamp: ts.UnixMilli(),
			MessageID: []byte(msg.ID),
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   msg.Headers,
		}
	}
	results, err := p.log.AppendBatch(ctx, recs)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	close(p.notifyCh)
	p.notifyCh = make(chan struct{})
	p.mu.Unlock()
	return results, nil
}

func (p *Partition) waitChan() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.notifyCh
}

func (p *Partition) read(offset uint64, maxCount int, maxBytes int64) ([]model.Message, error) {
	records, err := p.log.Read(offset, maxCount, maxBytes)
	if err != nil {
		return nil, err
	}
	out := make([]model.Message, len(records))
	for i, rec := range records {
		out[i] = model.Message{
			ID:        string(rec.MessageID),
			Topic:     p.Topic,
			Partition: p.ID,
			Offset:    rec.Offset,
			Key:       rec.Key,
			Value:     rec.Value,
			Headers:   rec.Headers,
			Timestamp: time.UnixMilli(rec.Timestamp).UTC(),
		}
	}
	return out, nil
}

func (p *Partition) close(ctx context.Context) error {
	return p.log.Close(ctx)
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
