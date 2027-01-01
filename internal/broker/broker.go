// Package broker implements the GoMQ broker lifecycle and topic registry.
package broker

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/observability"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

// Broker is the core GoMQ broker runtime.
type Broker struct {
	cfg config.Config
	log *slog.Logger

	mu     sync.RWMutex
	state  State
	topics map[string]*Topic

	// consumerMu guards the consumer-state registry (consumers map, offsetsLog
	// pointer). Per-(Group,Topic,Partition) state is protected by that state's
	// own mu so FETCH/ACK/NACK for different keys do not serialize behind one
	// global lock or disk I/O.
	consumerMu       sync.Mutex
	consumers        map[consumerKey]*consumerState
	consumerNotifyMu sync.Mutex
	consumerNotify   chan struct{}
	offsetsLog       *storage.OffsetsLog

	// consumerJanitorStop/Done are guarded by b.mu during Start/Shutdown.
	consumerJanitorStop chan struct{}
	consumerJanitorDone chan struct{}
	consumerIdleTTL     time.Duration
	consumerSweepEvery  time.Duration

	// metricGroupMu guards metricGroups, the bounded set of group label values
	// allowed to appear as distinct Prometheus labels.
	metricGroupMu sync.Mutex
	metricGroups  map[string]struct{}

	metrics *observability.Metrics
}

// New creates a broker in StateNew. It validates cfg but does not touch disk.
func New(cfg config.Config, logger *slog.Logger) (*Broker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Broker{
		cfg:            cfg,
		log:            logger.With("component", "broker", "broker_id", cfg.Broker.ID),
		state:          StateNew,
		topics:         make(map[string]*Topic),
		consumers:      make(map[consumerKey]*consumerState),
		consumerNotify: make(chan struct{}),
		metricGroups:   make(map[string]struct{}),
	}, nil
}

// State returns the current lifecycle state.
func (b *Broker) State() State {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.state
}

// Config returns a copy of the broker configuration.
func (b *Broker) Config() config.Config {
	return b.cfg
}

// SetMetrics attaches an optional Prometheus metrics collector. It should be
// called before Start; passing nil disables instrumentation.
func (b *Broker) SetMetrics(m *observability.Metrics) {
	b.mu.Lock()
	b.metrics = m
	b.mu.Unlock()
}

// Topic returns the runtime topic with the given name.
func (b *Broker) Topic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	return t, ok
}

// Topics returns topic metadata sorted by name.
func (b *Broker) Topics() []model.Topic {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.snapshotTopicsLocked()
}

func (b *Broker) snapshotTopicsLocked() []model.Topic {
	out := make([]model.Topic, 0, len(b.topics))
	for _, t := range b.topics {
		out = append(out, t.Topic)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// CreateTopic creates a topic, persists its metadata first, then creates
// partition directories. On directory failure the metadata is rolled back.
func (b *Broker) CreateTopic(ctx context.Context, name string, partitions int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := model.ValidateUserTopicName(name); err != nil {
		return err
	}
	if err := model.ValidatePartitionCount(partitions); err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state != StateRunning {
		return fmt.Errorf("%w (state=%s)", ErrBrokerNotRunning, b.state)
	}
	if _, exists := b.topics[name]; exists {
		return fmt.Errorf("%w: %q", ErrTopicExists, name)
	}
	return b.createTopicLocked(name, partitions)
}

// createTopicLocked persists topic metadata and opens a new topic. The caller
// must hold b.mu for writing and have verified the broker is running and the
// topic does not already exist.
func (b *Broker) createTopicLocked(name string, partitions int) error {
	previous := b.snapshotTopicsLocked()
	meta := model.Topic{
		Name:           name,
		PartitionCount: int32(partitions),
		CreatedAt:      time.Now().UTC(),
	}
	next := append(previous, meta)
	if err := storage.SaveTopics(b.cfg.Broker.DataDir, next); err != nil {
		return fmt.Errorf("persist topic metadata: %w", err)
	}
	if err := storage.EnsureTopicDirs(b.cfg.Broker.DataDir, name, partitions); err != nil {
		if rbErr := storage.SaveTopics(b.cfg.Broker.DataDir, previous); rbErr != nil {
			b.log.Error("failed to roll back topic metadata", "topic", name, "error", rbErr)
		}
		return fmt.Errorf("create topic directories: %w", err)
	}

	t, err := newTopic(meta, b.cfg, b.log)
	if err != nil {
		if rbErr := storage.SaveTopics(b.cfg.Broker.DataDir, previous); rbErr != nil {
			b.log.Error("failed to roll back topic metadata", "topic", name, "error", rbErr)
		}
		return fmt.Errorf("open topic partitions: %w", err)
	}
	b.topics[name] = t
	for _, p := range t.Partitions() {
		b.metrics.SetStorageBytes(name, p.ID, p.log.TotalSize())
	}
	b.log.Info("topic created", "topic", name, "partitions", partitions)
	return nil
}
