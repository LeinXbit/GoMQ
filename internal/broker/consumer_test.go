package broker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/storage"
)

func brokerForConsumerTest(t *testing.T, mutate func(*config.Config)) *Broker {
	t.Helper()
	cfg := testConfig(t)
	if mutate != nil {
		mutate(&cfg)
	}
	b := newTestBroker(t, cfg)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(context.Background()) })
	if err := b.CreateTopic(context.Background(), "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	return b
}

func publishConsumerMessages(t *testing.T, b *Broker, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := b.PublishMessage(context.Background(), "orders", 0, &model.Message{
			Value: []byte(fmt.Sprintf("v%d", i)),
		}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
}

func messageOffsets(ms []model.Message) []uint64 {
	out := make([]uint64, len(ms))
	for i, m := range ms {
		out[i] = m.Offset
	}
	return out
}

func TestConsumerOutOfOrderAckAndContiguousCommittedWatermark(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, nil)
	publishConsumerMessages(t, b, 5)

	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 5 || got[0] != 0 || got[4] != 4 {
		t.Fatalf("first fetch offsets = %v, want 0..4", got)
	}
	if res.CommittedOffset != 0 || res.HighWatermark != 5 {
		t.Fatalf("fetch outcome committed=%d hw=%d, want 0/5", res.CommittedOffset, res.HighWatermark)
	}

	// Fetch never auto-commits.
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 0 || res.CommittedOffset != 0 {
		t.Fatalf("second fetch before ack = %+v err=%v, want empty committed 0", res, err)
	}

	// 0✓ 1✓ 2✗ 3✓ 4✓ -> contiguous committed stops at offset 2.
	committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{0, 1, 3, 4})
	if err != nil {
		t.Fatalf("out-of-order Ack: %v", err)
	}
	if committed != 2 {
		t.Fatalf("committed after out-of-order ack = %d, want 2", committed)
	}
	if got := b.offsetsLog.Lookup("g", "orders", 0); got != 2 {
		t.Fatalf("persisted offset = %d, want 2", got)
	}
	// Re-ACK an already acked but not yet committed offset is idempotent.
	if committed, err = b.Ack(ctx, "g", "orders", 0, []uint64{3, 4}); err != nil || committed != 2 {
		t.Fatalf("idempotent out-of-order ack = %d, %v; want 2", committed, err)
	}
	// Acked offsets ahead of the gap are not redelivered, nor is in-flight 2.
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 0 || res.CommittedOffset != 2 {
		t.Fatalf("fetch while gap is in flight = %+v err=%v", res, err)
	}
	// Filling the gap advances all the way across previously acked offsets.
	committed, err = b.Ack(ctx, "g", "orders", 0, []uint64{2})
	if err != nil || committed != 5 {
		t.Fatalf("gap Ack committed=%d err=%v, want 5", committed, err)
	}
	if got := b.offsetsLog.Lookup("g", "orders", 0); got != 5 {
		t.Fatalf("persisted offset after gap = %d, want 5", got)
	}
	// Offsets below committed are idempotent.
	if committed, err = b.Ack(ctx, "g", "orders", 0, []uint64{0, 2}); err != nil || committed != 5 {
		t.Fatalf("ack below committed = %d, %v; want 5", committed, err)
	}
	// Unknown/unfetched offsets are invalid.
	if _, err := b.Ack(ctx, "g", "orders", 0, []uint64{5}); !errors.Is(err, ErrInvalidAckOffset) {
		t.Fatalf("ack at high watermark err = %v, want ErrInvalidAckOffset", err)
	}
}

func TestConsumerInFlightWindowFullReturnsImmediately(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Consumer.MaxInflight = 2
		cfg.Consumer.MaxPollRecords = 5
	})
	publishConsumerMessages(t, b, 5)

	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("first fetch offsets = %v, want [0 1]", got)
	}

	start := time.Now()
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 2*time.Second)
	if err != nil {
		t.Fatalf("Fetch with full window: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("full-window Fetch blocked for %v, want immediate", elapsed)
	}
	if len(res.Messages) != 0 || res.CommittedOffset != 0 || res.HighWatermark != 5 {
		t.Fatalf("full-window outcome = %+v, want empty committed 0 hw 5", res)
	}

	// Acking out of order frees one in-flight slot; selection skips in-flight
	// offset 1 and returns offset 2.
	if committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("ack 0: committed=%d err=%v", committed, err)
	}
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch after freeing slot: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 1 || got[0] != 2 {
		t.Fatalf("fetch after slot freed offsets = %v, want [2]", got)
	}
	// Window is full again (in-flight 1 and 2).
	if res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 0 {
		t.Fatalf("second full-window fetch = %+v err=%v", res, err)
	}
	if committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{1, 2}); err != nil || committed != 3 {
		t.Fatalf("ack 1,2: committed=%d err=%v, want 3", committed, err)
	}
	// Remaining offsets 3 and 4 are delivered next.
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch remaining: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("remaining offsets = %v, want [3 4]", got)
	}
}

func TestConsumerVisibilityTimeoutRedelivery(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(2 * time.Second)
		cfg.Consumer.VisibilityTimeout = config.Duration(80 * time.Millisecond)
	})
	publishConsumerMessages(t, b, 1)

	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 0 {
		t.Fatalf("initial fetch = %+v err=%v", res, err)
	}
	// While visibility lease is active, the offset is skipped.
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 0 {
		t.Fatalf("fetch within visibility timeout = %+v err=%v", res, err)
	}
	time.Sleep(130 * time.Millisecond)
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 0 {
		t.Fatalf("fetch after visibility expiry = %+v err=%v, want redelivery of 0", res, err)
	}
	if committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("ack after redelivery: committed=%d err=%v", committed, err)
	}
}

func TestConsumerLongPollWakesOnVisibilityExpiry(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(2 * time.Second)
		cfg.Consumer.VisibilityTimeout = config.Duration(80 * time.Millisecond)
		cfg.Consumer.MaxInflight = 2
	})
	publishConsumerMessages(t, b, 1)

	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 1 {
		t.Fatalf("initial fetch = %+v err=%v", res, err)
	}
	start := time.Now()
	res, err = b.Fetch(ctx, "g", "orders", 0, 10, 0, time.Second)
	if err != nil {
		t.Fatalf("waiting fetch: %v", err)
	}
	elapsed := time.Since(start)
	if len(res.Messages) != 1 || res.Messages[0].Offset != 0 {
		t.Fatalf("long poll after expiry = %+v, want redelivered offset 0", res)
	}
	if elapsed < 40*time.Millisecond || elapsed > 800*time.Millisecond {
		t.Fatalf("long poll woke after %v, want visibility expiry (~80ms)", elapsed)
	}
}

func TestConsumerOwnershipHeartbeatAndSessionRelease(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(200 * time.Millisecond)
		cfg.Consumer.VisibilityTimeout = config.Duration(300 * time.Millisecond)
	})
	publishConsumerMessages(t, b, 4)

	ctxA := WithClientSession(ctx, 101, "client-a")
	ctxB := WithClientSession(ctx, 102, "client-b")

	res, err := b.Fetch(ctxA, "g", "orders", 0, 2, 0, 0)
	if err != nil || len(res.Messages) != 2 {
		t.Fatalf("A fetch = %+v err=%v", res, err)
	}
	if _, err := b.Fetch(ctxB, "g", "orders", 0, 2, 0, 0); !errors.Is(err, ErrPartitionOwnedByOther) {
		t.Fatalf("B fetch same group err = %v, want ErrPartitionOwnedByOther", err)
	}
	if _, err := b.Ack(ctxB, "g", "orders", 0, []uint64{0}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("B ack same group err = %v, want ErrNotPartitionOwner", err)
	}
	// Different groups have independent ownership.
	if resB, err := b.Fetch(ctxB, "g2", "orders", 0, 1, 0, 0); err != nil || len(resB.Messages) != 1 {
		t.Fatalf("B fetch other group = %+v err=%v", resB, err)
	}
	// Heartbeats keep A's ownership alive beyond session_timeout.
	stopHeartbeat := make(chan struct{})
	heartbeatErr := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopHeartbeat:
				heartbeatErr <- nil
				return
			case <-ticker.C:
				if err := b.Heartbeat(ctxA); err != nil {
					heartbeatErr <- err
					return
				}
			}
		}
	}()
	time.Sleep(260 * time.Millisecond) // > session_timeout, < visibility_timeout
	if _, err := b.Fetch(ctxB, "g", "orders", 0, 1, 0, 0); !errors.Is(err, ErrPartitionOwnedByOther) {
		t.Fatalf("after heartbeat B fetch err = %v, want ErrPartitionOwnedByOther", err)
	}
	time.Sleep(120 * time.Millisecond) // total > visibility_timeout
	res, err = b.Fetch(ctxA, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("A fetch after visibility expiry: %v", err)
	}
	if len(res.Messages) != 4 || res.Messages[0].Offset != 0 {
		t.Fatalf("A redelivery after visibility expiry = %v, want offsets 0..3", messageOffsets(res.Messages))
	}
	close(stopHeartbeat)
	if err := <-heartbeatErr; err != nil {
		t.Fatalf("heartbeat goroutine: %v", err)
	}

	// Ack one offset, then disconnect: committed survives, ownership and the
	// remaining in-flight offsets are cleared for another session to claim.
	if committed, err := b.Ack(ctxA, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("A ack 0 committed=%d err=%v", committed, err)
	}
	b.ReleaseSession(101)
	if _, err := b.Ack(ctxA, "g", "orders", 0, []uint64{1}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("A ack after release err = %v, want ErrNotPartitionOwner", err)
	}
	res, err = b.Fetch(ctxB, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("B fetch after release: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Fatalf("B redelivery after release = %v, want [1 2 3]", got)
	}
	if res.CommittedOffset != 1 {
		t.Fatalf("B committed = %d, want 1", res.CommittedOffset)
	}
	if committed, err := b.Ack(ctxB, "g", "orders", 0, []uint64{1, 2, 3}); err != nil || committed != 4 {
		t.Fatalf("B ack remaining committed=%d err=%v, want 4", committed, err)
	}
}

func TestConsumerIdleOwnershipExpires(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(80 * time.Millisecond)
		cfg.Consumer.VisibilityTimeout = config.Duration(2 * time.Second)
	})
	publishConsumerMessages(t, b, 1)
	ctxC := WithClientSession(ctx, 201, "client-c")
	ctxD := WithClientSession(ctx, 202, "client-d")

	if res, err := b.Fetch(ctxC, "g3", "orders", 0, 1, 0, 0); err != nil || len(res.Messages) != 1 {
		t.Fatalf("C fetch = %+v err=%v", res, err)
	}
	time.Sleep(130 * time.Millisecond)
	res, err := b.Fetch(ctxD, "g3", "orders", 0, 1, 0, 0)
	if err != nil {
		t.Fatalf("D fetch after idle expiry: %v", err)
	}
	if len(res.Messages) != 1 || res.Messages[0].Offset != 0 {
		t.Fatalf("D fetch = %+v, want redelivered offset 0", res)
	}
	if _, err := b.Ack(ctxC, "g3", "orders", 0, []uint64{0}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("expired owner C ack err = %v, want ErrNotPartitionOwner", err)
	}
}

func TestConsumerSameClientIDAttachTransfersOwnership(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, nil)
	publishConsumerMessages(t, b, 3)
	ctxOld := WithClientSession(ctx, 301, "client-c1")
	ctxNew := WithClientSession(ctx, 302, "client-c1")

	res, err := b.Fetch(ctxOld, "g", "orders", 0, 2, 0, 0)
	if err != nil || len(res.Messages) != 2 {
		t.Fatalf("old session fetch = %+v err=%v", res, err)
	}
	// Out-of-order ACK is only in memory and must be discarded on takeover.
	if committed, err := b.Ack(ctxOld, "g", "orders", 0, []uint64{1}); err != nil || committed != 0 {
		t.Fatalf("old out-of-order ack committed=%d err=%v", committed, err)
	}
	b.AttachClientSession("client-c1", 302)
	if _, err := b.Fetch(ctxOld, "g", "orders", 0, 2, 0, 0); !errors.Is(err, ErrPartitionOwnedByOther) {
		t.Fatalf("old session fetch after takeover err = %v, want ErrPartitionOwnedByOther", err)
	}
	if _, err := b.Ack(ctxOld, "g", "orders", 0, []uint64{0}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("old session ack after takeover err = %v, want ErrNotPartitionOwner", err)
	}
	res, err = b.Fetch(ctxNew, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("new session fetch: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 3 || got[0] != 0 || got[2] != 2 {
		t.Fatalf("new session fetch offsets = %v, want [0 1 2] (inflight/acked discarded)", got)
	}
	if res.CommittedOffset != 0 {
		t.Fatalf("new session committed = %d, want 0", res.CommittedOffset)
	}
	if committed, err := b.Ack(ctxNew, "g", "orders", 0, []uint64{0, 1, 2}); err != nil || committed != 3 {
		t.Fatalf("new session ack committed=%d err=%v, want 3", committed, err)
	}
}

func TestConsumerOffsetsPersistAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := testConfig(t)
	cfg.Broker.DataDir = dataDir

	b1 := newTestBroker(t, cfg)
	if err := b1.Start(ctx); err != nil {
		t.Fatalf("b1 Start: %v", err)
	}
	if err := b1.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	publishConsumerMessages(t, b1, 3)
	res, err := b1.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 3 {
		t.Fatalf("b1 fetch = %+v err=%v", res, err)
	}
	if committed, err := b1.Ack(ctx, "g", "orders", 0, []uint64{0, 1}); err != nil || committed != 2 {
		t.Fatalf("b1 ack committed=%d err=%v, want 2", committed, err)
	}
	if err := b1.Shutdown(ctx); err != nil {
		t.Fatalf("b1 Shutdown: %v", err)
	}

	b2 := newTestBroker(t, cfg)
	if err := b2.Start(ctx); err != nil {
		t.Fatalf("b2 Start: %v", err)
	}
	defer func() { _ = b2.Shutdown(ctx) }()
	res, err = b2.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("b2 Fetch: %v", err)
	}
	if got := messageOffsets(res.Messages); len(got) != 1 || got[0] != 2 {
		t.Fatalf("b2 fetch offsets = %v, want [2] (committed 2 restored)", got)
	}
	if res.CommittedOffset != 2 || res.HighWatermark != 3 {
		t.Fatalf("b2 outcome committed=%d hw=%d, want 2/3", res.CommittedOffset, res.HighWatermark)
	}
	// Ownership was cleared by restart; a new session can ACK and advance.
	ctx2 := WithClientSession(ctx, 402, "client-restart")
	// Re-fetch under ctx2 to claim ownership after b2's local fallback held it.
	// Release b2's local fallback owner first via session timeout or explicit detach:
	b2.ReleaseSession(localSessionID)
	res, err = b2.Fetch(ctx2, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Offset != 2 {
		t.Fatalf("b2 session fetch = %+v err=%v", res, err)
	}
	if committed, err := b2.Ack(ctx2, "g", "orders", 0, []uint64{2}); err != nil || committed != 3 {
		t.Fatalf("b2 ack committed=%d err=%v, want 3", committed, err)
	}
}

func setupCommittedOffsetsBroker(t *testing.T, dataDir string) config.Config {
	t.Helper()
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Broker.DataDir = dataDir
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("setup Start: %v", err)
	}
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("setup CreateTopic: %v", err)
	}
	publishConsumerMessages(t, b, 1)
	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 1 {
		t.Fatalf("setup fetch = %+v err=%v", res, err)
	}
	if committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{0}); err != nil || committed != 1 {
		t.Fatalf("setup ack committed=%d err=%v", committed, err)
	}
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("setup Shutdown: %v", err)
	}
	return cfg
}

func TestConsumerOffsetsStartupValidationAndTailRepair(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects committed offset above high watermark", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := setupCommittedOffsetsBroker(t, dataDir)
		log, err := storage.OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(ctx, storage.OffsetEntry{Group: "g", Topic: "orders", Partition: 0, Offset: 5}); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		b := newTestBroker(t, cfg)
		err = b.Start(ctx)
		if err == nil || !errors.Is(err, storage.ErrCorruptStorage) {
			t.Fatalf("Start error = %v, want wrapped ErrCorruptStorage", err)
		}
		if b.State() != StateStopped {
			t.Fatalf("state after failed Start = %s, want stopped", b.State())
		}
	})

	t.Run("rejects unknown topic", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := setupCommittedOffsetsBroker(t, dataDir)
		log, err := storage.OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(ctx, storage.OffsetEntry{Group: "g", Topic: "ghost", Partition: 0, Offset: 0}); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		b := newTestBroker(t, cfg)
		err = b.Start(ctx)
		if err == nil || !errors.Is(err, storage.ErrCorruptStorage) {
			t.Fatalf("Start error = %v, want wrapped ErrCorruptStorage", err)
		}
	})

	t.Run("rejects unknown partition", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := setupCommittedOffsetsBroker(t, dataDir)
		log, err := storage.OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(ctx, storage.OffsetEntry{Group: "g", Topic: "orders", Partition: 5, Offset: 0}); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		b := newTestBroker(t, cfg)
		err = b.Start(ctx)
		if err == nil || !errors.Is(err, storage.ErrCorruptStorage) {
			t.Fatalf("Start error = %v, want wrapped ErrCorruptStorage", err)
		}
	})

	t.Run("rejects corrupt offsets log record", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := setupCommittedOffsetsBroker(t, dataDir)
		path := storage.OffsetsLogPath(dataDir)
		raw, err := storage.EncodeOffsetRecord(storage.OffsetEntry{Group: "g2", Topic: "orders", Partition: 0, Offset: 1})
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		b := newTestBroker(t, cfg)
		err = b.Start(ctx)
		if err == nil || !errors.Is(err, storage.ErrCorruptStorage) || !errors.Is(err, storage.ErrCRCMismatch) {
			t.Fatalf("Start error = %v, want wrapped corrupt CRC", err)
		}
	})

	t.Run("repairs legal incomplete tail on startup", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := setupCommittedOffsetsBroker(t, dataDir)
		path := storage.OffsetsLogPath(dataDir)
		statBefore, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := storage.EncodeOffsetRecord(storage.OffsetEntry{Group: "g2", Topic: "orders", Partition: 0, Offset: 0})
		if err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(raw[:len(raw)-4]); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		b := newTestBroker(t, cfg)
		if err := b.Start(ctx); err != nil {
			t.Fatalf("Start with legal incomplete tail: %v", err)
		}
		defer func() { _ = b.Shutdown(ctx) }()
		statAfter, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if statAfter.Size() != statBefore.Size() {
			t.Fatalf("offsets log size after repair = %d, want %d", statAfter.Size(), statBefore.Size())
		}
		if got := b.offsetsLog.Lookup("g", "orders", 0); got != 1 {
			t.Fatalf("committed after tail repair = %d, want 1", got)
		}
		if got := b.offsetsLog.Lookup("g2", "orders", 0); got != 0 {
			t.Fatalf("torn g2 offset = %d, want 0", got)
		}
	})
}

func TestConsumerAckStorageFailureKeepsState(t *testing.T) {
	ctx := context.Background()
	b := brokerForConsumerTest(t, nil)
	publishConsumerMessages(t, b, 2)

	if res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0); err != nil || len(res.Messages) != 2 {
		t.Fatalf("fetch = %+v err=%v", res, err)
	}
	if err := b.offsetsLog.Close(); err != nil {
		t.Fatalf("close offsets log: %v", err)
	}
	if _, err := b.Ack(ctx, "g", "orders", 0, []uint64{0}); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("Ack with closed offsets log err = %v, want ErrStorageFailure", err)
	}
	st := lockConsumerStateForTest(t, b, consumerKey{group: "g", topic: "orders", partition: 0})
	committed := st.committed
	_, inFlight0 := st.inflight[0]
	_, inFlight1 := st.inflight[1]
	ackedLen := len(st.acked)
	st.mu.Unlock()
	if committed != 0 || !inFlight0 || !inFlight1 || ackedLen != 0 {
		t.Fatalf("state mutated after storage failure: committed=%d inflight0=%v inflight1=%v acked=%d",
			committed, inFlight0, inFlight1, ackedLen)
	}
}

// lockConsumerStateForTest returns the consumer state with st.mu held; the
// caller must unlock it.
func lockConsumerStateForTest(t *testing.T, b *Broker, key consumerKey) *consumerState {
	t.Helper()
	b.consumerMu.Lock()
	st := b.consumers[key]
	b.consumerMu.Unlock()
	if st == nil {
		t.Fatalf("consumer state %+v not found", key)
	}
	st.mu.Lock()
	return st
}
