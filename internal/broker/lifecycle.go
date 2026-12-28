package broker

import (
	"context"
	"fmt"

	"github.com/LeinXbit/GoMQ/internal/storage"
)

// Start loads persisted metadata, recovers state and moves the broker to Running.
// On failure the broker transitions to Stopped and must be recreated to retry.
func (b *Broker) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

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
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if err := storage.EnsureTopicDirs(dataDir, meta.Name, int(meta.PartitionCount)); err != nil {
			return fail(fmt.Errorf("prepare topic %q: %w", meta.Name, err))
		}
		topics[meta.Name] = newTopic(meta)
	}

	b.topics = topics
	b.state = StateRunning
	b.log.Info("broker started", "topics", len(topics))
	return nil
}

// Shutdown gracefully stops the broker. It is idempotent once stopped.
//
// S1 has no network listeners or write buffers; later stages extend the
// stopping phase to drain requests, flush partition writers and offsets.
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

	// Topic metadata is atomically persisted on every change, so there are no
	// dirty buffers in S1. Later stages flush partition writers and offsets here.
	_ = ctx

	b.state = StateStopped
	b.log.Info("broker stopped")
	return nil
}
