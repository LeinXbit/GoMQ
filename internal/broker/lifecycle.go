package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/LeinXbit/GoMQ/internal/storage"
)

// Start loads persisted metadata, recovers state and moves the broker to Running.
// On failure the broker transitions to Stopped and must be recreated to retry.
func (b *Broker) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	recoveryStart := time.Now()

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state != StateNew {
		return fmt.Errorf("%w: cannot start from state %s", ErrInvalidState, b.state)
	}
	b.state = StateStarting

	dataDir := b.cfg.Broker.DataDir
	b.log.Info("broker starting",
		"host", b.cfg.Broker.Host,
		"port", b.cfg.Broker.Port,
		"http_port", b.cfg.Broker.HTTPPort,
		"data_dir", dataDir,
		"sync_policy", b.cfg.Storage.SyncPolicy,
	)

	fail := func(err error) error {
		b.state = StateStopped
		b.log.Error("broker start failed", "error", err)
		return err
	}

	if err := storage.EnsureBaseDirs(dataDir); err != nil {
		return fail(fmt.Errorf("prepare data directory: %w", err))
	}

	metas, err := storage.LoadTopics(dataDir)
	if err != nil {
		return fail(fmt.Errorf("load topic metadata: %w", err))
	}

	topics := make(map[string]*Topic, len(metas))
	closeOpened := func() {
		for name, t := range topics {
			if err := t.close(context.Background()); err != nil {
				b.log.Error("failed to close topic during start failure", "topic", name, "error", err)
			}
		}
	}
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			closeOpened()
			return fail(err)
		}
		if err := storage.EnsureTopicDirs(dataDir, meta.Name, int(meta.PartitionCount)); err != nil {
			closeOpened()
			return fail(fmt.Errorf("prepare topic %q: %w", meta.Name, err))
		}
		t, err := newTopic(meta, b.cfg, b.log)
		if err != nil {
			closeOpened()
			return fail(fmt.Errorf("open topic %q: %w", meta.Name, err))
		}
		topics[meta.Name] = t
	}

	offsetsLog, err := storage.OpenOffsetsLog(dataDir)
	if err != nil {
		closeOpened()
		return fail(fmt.Errorf("open consumer offsets: %w", err))
	}
	if err := validateRecoveredOffsets(offsetsLog.Entries(), topics); err != nil {
		_ = offsetsLog.Close()
		closeOpened()
		return fail(fmt.Errorf("validate consumer offsets: %w", err))
	}

	b.topics = topics
	b.consumerMu.Lock()
	b.offsetsLog = offsetsLog
	b.consumerMu.Unlock()
	b.state = StateRunning
	for name, t := range topics {
		for _, p := range t.Partitions() {
			b.metrics.SetStorageBytes(name, p.ID, p.log.TotalSize())
		}
	}
	if offsetsLog != nil {
		for key, committed := range offsetsLog.Entries() {
			t, ok := topics[key.Topic]
			if !ok {
				continue
			}
			p, ok := t.Partition(key.Partition)
			if !ok {
				continue
			}
			hw := p.log.HighWatermark()
			var lag uint64
			if hw > committed {
				lag = hw - committed
			}
			b.metrics.SetConsumerLag(b.metricGroupLabel(key.Group), key.Topic, key.Partition, lag)
		}
	}
	b.log.Info("broker started", "topics", len(topics), "recovery_duration", time.Since(recoveryStart))
	if b.consumerIdleTTL <= 0 {
		b.consumerIdleTTL = defaultConsumerIdleTTL
	}
	if b.consumerSweepEvery <= 0 {
		b.consumerSweepEvery = defaultConsumerSweepEvery
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	b.consumerJanitorStop = stop
	b.consumerJanitorDone = done
	go b.runConsumerJanitor(stop, done, b.consumerSweepEvery, b.consumerIdleTTL)
	return nil
}

func validateRecoveredOffsets(entries map[storage.OffsetKey]uint64, topics map[string]*Topic) error {
	for key, committed := range entries {
		t, ok := topics[key.Topic]
		if !ok {
			return fmt.Errorf("%w: consumer offset for group %q references unknown topic %q", storage.ErrCorruptStorage, key.Group, key.Topic)
		}
		partition, ok := t.Partition(key.Partition)
		if !ok {
			return fmt.Errorf("%w: consumer offset for group %q topic %q references unknown partition %d", storage.ErrCorruptStorage, key.Group, key.Topic, key.Partition)
		}
		hw := partition.log.HighWatermark()
		if committed > hw {
			return fmt.Errorf("%w: committed offset %d for group %q topic %q partition %d exceeds high watermark %d",
				storage.ErrCorruptStorage, committed, key.Group, key.Topic, key.Partition, hw)
		}
	}
	return nil
}

// Shutdown gracefully stops the broker. It flushes and closes every partition
// WAL writer, and is idempotent once stopped.
func (b *Broker) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateStopped:
		return nil
	case StateNew:
		b.state = StateStopped
		return nil
	case StateRunning:
	case StateStarting, StateStopping:
		return fmt.Errorf("%w: cannot shutdown from state %s", ErrInvalidState, b.state)
	default:
		return fmt.Errorf("%w: unknown state %d", ErrInvalidState, b.state)
	}

	b.state = StateStopping
	b.log.Info("broker stopping", "topics", len(b.topics))
	if b.consumerJanitorStop != nil {
		close(b.consumerJanitorStop)
		if b.consumerJanitorDone != nil {
			<-b.consumerJanitorDone
		}
		b.consumerJanitorStop = nil
		b.consumerJanitorDone = nil
	}

	var errs []error
	for name, t := range b.topics {
		if err := t.close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("topic %q: %w", name, err))
		}
	}
	b.consumerMu.Lock()
	offsetsLog := b.offsetsLog
	b.consumerMu.Unlock()
	if offsetsLog != nil {
		if err := offsetsLog.Close(); err != nil {
			errs = append(errs, fmt.Errorf("consumer offsets: %w", err))
		}
	}

	b.state = StateStopped
	b.log.Info("broker stopped")
	if len(errs) > 0 {
		err := errors.Join(errs...)
		b.log.Error("broker shutdown completed with errors", "error", err)
		return err
	}
	return nil
}
