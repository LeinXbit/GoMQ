package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
)

// State is the broker lifecycle state.
type State int32

const (
	StateNew State = iota
	StateStarting
	StateRunning
	StateStopping
	StateStopped
)

// String implements fmt.Stringer.
func (s State) String() string {
	switch s {
	case StateNew:
		return "new"
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	case StateStopped:
		return "stopped"
	default:
		return fmt.Sprintf("unknown(%d)", int32(s))
	}
}

// Topic is the runtime representation of a topic and its partitions.
// Partition layout is immutable after creation.
type Topic struct {
	model.Topic
	partitions []*Partition
	byID       map[int32]*Partition
	rr         atomic.Uint32
}

func newTopic(meta model.Topic, cfg config.Config, logger *slog.Logger) (*Topic, error) {
	count := int(meta.PartitionCount)
	parts := make([]*Partition, 0, count)
	byID := make(map[int32]*Partition, count)
	for id := 0; id < count; id++ {
		p, err := newPartition(meta.Name, int32(id), cfg, logger)
		if err != nil {
			for _, opened := range parts {
				_ = opened.close(context.Background())
			}
			return nil, fmt.Errorf("open partition %d: %w", id, err)
		}
		parts = append(parts, p)
		byID[p.ID] = p
	}
	return &Topic{Topic: meta, partitions: parts, byID: byID}, nil
}

// close flushes and closes all partition WAL writers in this topic.
func (t *Topic) close(ctx context.Context) error {
	var errs []error
	for _, p := range t.partitions {
		if err := p.close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("partition %d: %w", p.ID, err))
		}
	}
	return errors.Join(errs...)
}

// Partition returns the partition with the given ID.
func (t *Topic) Partition(id int32) (*Partition, bool) {
	p, ok := t.byID[id]
	return p, ok
}

// Partitions returns a copy of the partition slice.
func (t *Topic) Partitions() []*Partition {
	out := make([]*Partition, len(t.partitions))
	copy(out, t.partitions)
	return out
}

// NumPartitions returns the number of partitions in this topic.
func (t *Topic) NumPartitions() int { return len(t.partitions) }
