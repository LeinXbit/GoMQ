package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func testConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.Broker.DataDir = t.TempDir()
	// Keep batch-mode tests fast; dedicated storage tests cover flush_interval behavior.
	cfg.Storage.FlushInterval = config.Duration(2 * time.Millisecond)
	return cfg
}

func newTestBroker(t *testing.T, cfg config.Config) *Broker {
	t.Helper()
	b, err := New(cfg, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return b
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	cfg := testConfig(t)
	cfg.Broker.Port = 0
	if _, err := New(cfg, testLogger()); err == nil {
		t.Fatal("expected invalid config error")
	}
}

func TestLifecycleTransitions(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)

	if got := b.State(); got != StateNew {
		t.Fatalf("initial state = %s, want new", got)
	}

	// Operations before Start are rejected.
	if err := b.CreateTopic(ctx, "orders", 1); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("CreateTopic before Start error = %v, want ErrBrokerNotRunning", err)
	}

	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := b.State(); got != StateRunning {
		t.Fatalf("state after Start = %s, want running", got)
	}
	if err := b.Start(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("second Start error = %v, want ErrInvalidState", err)
	}

	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := b.State(); got != StateStopped {
		t.Fatalf("state after Shutdown = %s, want stopped", got)
	}
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown should be idempotent, got: %v", err)
	}
	if err := b.Start(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Start after Shutdown error = %v, want ErrInvalidState", err)
	}
	if err := b.CreateTopic(ctx, "orders", 1); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("CreateTopic after Shutdown error = %v, want ErrBrokerNotRunning", err)
	}
}

func TestShutdownBeforeStart(t *testing.T) {
	ctx := context.Background()
	b := newTestBroker(t, testConfig(t))
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown on new broker: %v", err)
	}
	if got := b.State(); got != StateStopped {
		t.Fatalf("state = %s, want stopped", got)
	}
	if err := b.Start(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Start after Shutdown error = %v, want ErrInvalidState", err)
	}
}

func TestStartCreatesBaseDirs(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	dataDir := filepath.Join(cfg.Broker.DataDir, "nested")
	cfg.Broker.DataDir = dataDir

	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()

	for _, sub := range []string{"meta", "consumer_offsets"} {
		info, err := os.Stat(filepath.Join(dataDir, sub))
		if err != nil || !info.IsDir() {
			t.Errorf("expected directory %q, err=%v", sub, err)
		}
	}
}

func TestCreateTopicAndRestartRestores(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if err := b.CreateTopic(ctx, "order.created", 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	topic, ok := b.Topic("order.created")
	if !ok {
		t.Fatal("topic not found after CreateTopic")
	}
	if topic.Name != "order.created" || topic.PartitionCount != 3 {
		t.Fatalf("unexpected topic metadata: %+v", topic.Topic)
	}
	for id := int32(0); id < 3; id++ {
		p, ok := topic.Partition(id)
		if !ok || p.ID != id || p.Topic != "order.created" {
			t.Errorf("partition %d not available: %+v, ok=%v", id, p, ok)
		}
		info, err := os.Stat(storage.PartitionDir(cfg.Broker.DataDir, "order.created", id))
		if err != nil || !info.IsDir() {
			t.Errorf("partition dir %d missing: %v", id, err)
		}
	}
	if _, ok := topic.Partition(3); ok {
		t.Error("partition 3 should not exist")
	}
	if got := len(topic.Partitions()); got != 3 {
		t.Errorf("Partitions() len = %d, want 3", got)
	}

	createdAt := topic.CreatedAt
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Restart with a fresh broker over the same data directory.
	b2 := newTestBroker(t, cfg)
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("restart Start: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()

	restored, ok := b2.Topic("order.created")
	if !ok {
		t.Fatal("topic not restored after restart")
	}
	if restored.PartitionCount != 3 {
		t.Errorf("restored partitions = %d, want 3", restored.PartitionCount)
	}
	if !restored.CreatedAt.Equal(createdAt) {
		t.Errorf("created_at not preserved: got %s want %s", restored.CreatedAt, createdAt)
	}
	if len(b2.Topics()) != 1 {
		t.Errorf("Topics() len = %d, want 1", len(b2.Topics()))
	}
}

func TestCreateTopicValidation(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()

	invalidNames := []string{"", ".", "..", "bad name", "a/b", `a\b`, "-lead", "__dlq.orders", "__internal"}
	for _, name := range invalidNames {
		err := b.CreateTopic(ctx, name, 1)
		if !errors.Is(err, model.ErrInvalidTopicName) {
			t.Errorf("CreateTopic(%q) error = %v, want ErrInvalidTopicName", name, err)
		}
	}
	for _, partitions := range []int{0, -1, model.MaxPartitionsPerTopic + 1} {
		err := b.CreateTopic(ctx, "orders", partitions)
		if !errors.Is(err, model.ErrInvalidPartitionCount) {
			t.Errorf("CreateTopic partitions=%d error = %v, want ErrInvalidPartitionCount", partitions, err)
		}
	}
	if len(b.Topics()) != 0 {
		t.Fatalf("failed creates must not register topics: %v", b.Topics())
	}

	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if err := b.CreateTopic(ctx, "orders", 2); !errors.Is(err, ErrTopicExists) {
		t.Fatalf("duplicate CreateTopic error = %v, want ErrTopicExists", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := b.CreateTopic(canceled, "canceled.topic", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error = %v, want context.Canceled", err)
	}
	if _, ok := b.Topic("canceled.topic"); ok {
		t.Error("canceled CreateTopic must not create topic")
	}
}

func TestCreateTopicRollsBackMetadataOnDirFailure(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()

	// A regular file where the topic directory must be created forces EnsureTopicDirs to fail.
	blockedPath := filepath.Join(cfg.Broker.DataDir, "blocked")
	if err := os.WriteFile(blockedPath, []byte("not a directory"), 0o644); err != nil {
		t.Fatalf("prepare blocked file: %v", err)
	}

	err := b.CreateTopic(ctx, "blocked", 1)
	if err == nil {
		t.Fatal("expected directory creation error")
	}
	if !errors.Is(err, model.ErrInvalidTopicName) && !contains(err.Error(), "create topic directories") {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := b.Topic("blocked"); ok {
		t.Error("topic must not be registered after directory failure")
	}
	topics, loadErr := storage.LoadTopics(cfg.Broker.DataDir)
	if loadErr != nil {
		t.Fatalf("load metadata after rollback: %v", loadErr)
	}
	if len(topics) != 0 {
		t.Fatalf("metadata should be rolled back to empty, got %+v", topics)
	}
}

func TestCreateTopicConcurrent(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	const n = 20
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := b.CreateTopic(ctx, fmt.Sprintf("topic-%02d", i), 2); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent CreateTopic: %v", err)
	}
	if got := len(b.Topics()); got != n {
		t.Fatalf("topics = %d, want %d", got, n)
	}
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	b2 := newTestBroker(t, cfg)
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()
	if got := len(b2.Topics()); got != n {
		t.Fatalf("restored topics = %d, want %d", got, n)
	}
}

func TestStartFailsOnCorruptMetadata(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	if err := os.MkdirAll(filepath.Join(cfg.Broker.DataDir, "meta"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storage.TopicsPath(cfg.Broker.DataDir), []byte("{broken"), 0o644); err != nil {
		t.Fatal(err)
	}
	b := newTestBroker(t, cfg)
	err := b.Start(ctx)
	if err == nil {
		t.Fatal("expected Start to fail on corrupt metadata")
	}
	if got := b.State(); got != StateStopped {
		t.Fatalf("state after failed Start = %s, want stopped", got)
	}
}

func TestStartFailsWhenDataDirIsFile(t *testing.T) {
	ctx := context.Background()
	cfg := config.Defaults()
	file := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.Broker.DataDir = file

	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err == nil {
		t.Fatal("expected Start to fail when data_dir is a file")
	}
	if got := b.State(); got != StateStopped {
		t.Fatalf("state after failed Start = %s, want stopped", got)
	}
}

func TestTopicsSortedByName(t *testing.T) {
	ctx := context.Background()
	b := newTestBroker(t, testConfig(t))
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = b.Shutdown(ctx) }()

	for _, name := range []string{"z.topic", "a.topic", "m.topic"} {
		if err := b.CreateTopic(ctx, name, 1); err != nil {
			t.Fatalf("CreateTopic(%q): %v", name, err)
		}
	}
	topics := b.Topics()
	if len(topics) != 3 || topics[0].Name != "a.topic" || topics[1].Name != "m.topic" || topics[2].Name != "z.topic" {
		t.Fatalf("topics not sorted by name: %+v", topics)
	}
}

func TestStateString(t *testing.T) {
	cases := map[State]string{
		StateNew:      "new",
		StateStarting: "starting",
		StateRunning:  "running",
		StateStopping: "stopping",
		StateStopped:  "stopped",
	}
	for s, want := range cases {
		if got := s.String(); got != want {
			t.Errorf("State(%d).String() = %q, want %q", s, got, want)
		}
	}
	if got := State(99).String(); got != "unknown(99)" {
		t.Errorf("unknown state string = %q", got)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
