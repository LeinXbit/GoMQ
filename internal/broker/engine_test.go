package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

func startTestBroker(t *testing.T, partitions int) *Broker {
	t.Helper()
	cfg := testConfig(t)
	b := newTestBroker(t, cfg)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(context.Background()) })
	if err := b.CreateTopic(context.Background(), "orders", partitions); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	return b
}

func TestResolvePartition(t *testing.T) {
	b := startTestBroker(t, 4)

	if got, err := b.ResolvePartition("orders", 2, nil); err != nil || got != 2 {
		t.Fatalf("explicit partition = %d, err = %v", got, err)
	}
	for _, p := range []int32{-2, 4, 100} {
		if _, err := b.ResolvePartition("orders", p, nil); !errors.Is(err, ErrInvalidPartition) {
			t.Fatalf("partition %d err = %v, want ErrInvalidPartition", p, err)
		}
	}
	if _, err := b.ResolvePartition("missing", -1, nil); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("unknown topic err = %v, want ErrTopicNotFound", err)
	}

	// Key routing is deterministic FNV-1a 32-bit modulo partition count.
	key := []byte("customer-42")
	h := fnv.New32a()
	_, _ = h.Write(key)
	want := int32(h.Sum32() % 4)
	for i := 0; i < 5; i++ {
		got, err := b.ResolvePartition("orders", -1, key)
		if err != nil || got != want {
			t.Fatalf("key route = %d (want %d), err = %v", got, want, err)
		}
	}

	// Empty key routes round-robin across all partitions.
	seen := make(map[int32]int)
	for i := 0; i < 12; i++ {
		got, err := b.ResolvePartition("orders", -1, nil)
		if err != nil {
			t.Fatalf("round-robin route: %v", err)
		}
		if got < 0 || got >= 4 {
			t.Fatalf("round-robin partition out of range: %d", got)
		}
		seen[got]++
	}
	for p := int32(0); p < 4; p++ {
		if seen[p] != 3 {
			t.Fatalf("round-robin distribution = %v, want 3 per partition", seen)
		}
	}
}

func TestResolvePartitionRequiresRunningBroker(t *testing.T) {
	b := newTestBroker(t, testConfig(t))
	if _, err := b.ResolvePartition("orders", -1, nil); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("err = %v, want ErrBrokerNotRunning", err)
	}
}

func TestPublishAndFetch(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)

	ts := time.UnixMilli(1700000000123).UTC()
	key := []byte("k0")
	value := []byte("v0")
	headers := map[string][]byte{"trace": []byte("t0")}
	msg := &model.Message{ID: "m0", Key: key, Value: value, Headers: headers, Timestamp: ts}
	out, err := b.PublishMessage(ctx, "orders", 0, msg)
	if err != nil {
		t.Fatalf("PublishMessage: %v", err)
	}
	if out.Partition != 0 || out.Offset != 0 || !out.Timestamp.Equal(ts) {
		t.Fatalf("outcome = %+v", out)
	}
	// Mutating the caller's buffers after publish must not affect stored data.
	key[0] = 'X'
	value[0] = 'X'
	headers["trace"][0] = 'X'
	headers["extra"] = []byte("1")

	for i := 1; i < 3; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte(fmt.Sprintf("v%d", i))}); err != nil {
			t.Fatalf("PublishMessage %d: %v", i, err)
		}
	}

	res, err := b.Fetch(ctx, "g1", "orders", 0, 2, 0, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if res.CommittedOffset != 0 || res.HighWatermark != 3 || len(res.Messages) != 2 {
		t.Fatalf("fetch1 = committed %d hw %d len %d", res.CommittedOffset, res.HighWatermark, len(res.Messages))
	}
	m0 := res.Messages[0]
	if m0.Offset != 0 || m0.Topic != "orders" || m0.Partition != 0 || m0.ID != "m0" {
		t.Fatalf("m0 metadata = %+v", m0)
	}
	if string(m0.Key) != "k0" || string(m0.Value) != "v0" || string(m0.Headers["trace"]) != "t0" {
		t.Fatalf("m0 data = key %q value %q headers %v", m0.Key, m0.Value, m0.Headers)
	}
	if _, unexpected := m0.Headers["extra"]; unexpected {
		t.Fatalf("m0 headers mutated after publish: %v", m0.Headers)
	}
	if !m0.Timestamp.Equal(ts) {
		t.Fatalf("m0 timestamp = %v, want %v", m0.Timestamp, ts)
	}
	if res.Messages[1].Offset != 1 || string(res.Messages[1].Value) != "v1" || res.Messages[1].Timestamp.IsZero() {
		t.Fatalf("m1 = %+v", res.Messages[1])
	}

	// S5: FETCH no longer auto-commits. Offsets 0 and 1 are in flight, so a
	// second fetch skips them and delivers offset 2; committed stays at 0.
	res, err = b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch2: %v", err)
	}
	if res.CommittedOffset != 0 || res.HighWatermark != 3 || len(res.Messages) != 1 || res.Messages[0].Offset != 2 {
		t.Fatalf("fetch2 = committed %d hw %d len %d", res.CommittedOffset, res.HighWatermark, len(res.Messages))
	}

	res, err = b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0)
	if err != nil {
		t.Fatalf("Fetch3: %v", err)
	}
	if res.CommittedOffset != 0 || res.HighWatermark != 3 || len(res.Messages) != 0 {
		t.Fatalf("fetch3 = committed %d hw %d len %d", res.CommittedOffset, res.HighWatermark, len(res.Messages))
	}

	committed, err := b.Ack(ctx, "g1", "orders", 0, []uint64{0, 1, 2})
	if err != nil || committed != 3 {
		t.Fatalf("Ack committed=%d err=%v, want 3", committed, err)
	}
}

func TestFetchGroupsAreIsolated(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)
	for i := 0; i < 3; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte{byte(i)}}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	resG1, err := b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0)
	if err != nil || len(resG1.Messages) != 3 {
		t.Fatalf("g1 fetch len=%d err=%v", len(resG1.Messages), err)
	}
	// g2 still sees the whole stream from offset 0 with its own committed offset.
	resG2, err := b.Fetch(ctx, "g2", "orders", 0, 10, 0, 0)
	if err != nil || len(resG2.Messages) != 3 || resG2.Messages[0].Offset != 0 {
		t.Fatalf("g2 fetch = %+v err=%v", resG2, err)
	}
	if resG2.CommittedOffset != 0 {
		t.Fatalf("g2 committed before ACK = %d, want 0", resG2.CommittedOffset)
	}
	committed, err := b.Ack(ctx, "g2", "orders", 0, []uint64{0, 1, 2})
	if err != nil || committed != 3 {
		t.Fatalf("g2 ack committed=%d err=%v, want 3", committed, err)
	}
	if g1, err := b.Fetch(ctx, "g1", "orders", 0, 10, 0, 0); err != nil || g1.CommittedOffset != 0 {
		t.Fatalf("g1 committed after g2 ack = %d err=%v, want 0", g1.CommittedOffset, err)
	}
}

func TestFetchZeroMaxCountUsesConfigDefault(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Consumer.MaxPollRecords = 2
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	res, err := b.Fetch(ctx, "g", "orders", 0, 0, 0, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(res.Messages) != 2 {
		t.Fatalf("len = %d, want 2 (consumer.max_poll_records)", len(res.Messages))
	}
}

func TestFetchMaxBytesSoftLimit(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)
	payload := make([]byte, 100)
	for i := 0; i < 3; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: payload}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	// Footprint is 64 + 100 = 164 bytes per message: 2 messages (328) fit in
	// 400, the third would exceed it.
	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 400, 0)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(res.Messages) != 2 {
		t.Fatalf("len = %d, want 2", len(res.Messages))
	}
	// The first message is always returned even if it alone exceeds maxBytes.
	b2 := startTestBroker(t, 1)
	if _, err := b2.PublishMessage(ctx, "orders", 0, &model.Message{Value: payload}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	res, err = b2.Fetch(ctx, "g", "orders", 0, 10, 10, 0)
	if err != nil {
		t.Fatalf("Fetch small maxBytes: %v", err)
	}
	if len(res.Messages) != 1 {
		t.Fatalf("len = %d, want 1 (soft limit)", len(res.Messages))
	}
}

func TestFetchLongPollWakesOnPublish(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)

	type result struct {
		out FetchOutcome
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 2*time.Second)
		done <- result{out, err}
	}()

	select {
	case r := <-done:
		t.Fatalf("Fetch returned before publish: %+v err=%v", r.out, r.err)
	case <-time.After(50 * time.Millisecond):
	}

	if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("late")}); err != nil {
		t.Fatalf("PublishMessage: %v", err)
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Fetch err = %v", r.err)
		}
		if len(r.out.Messages) != 1 || string(r.out.Messages[0].Value) != "late" {
			t.Fatalf("outcome = %+v", r.out)
		}
	case <-time.After(time.Second):
		t.Fatal("long-poll Fetch did not wake up after publish")
	}
}

func TestFetchLongPollMultipleWaitersWoken(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)

	errc := make(chan error, 2)
	for _, group := range []string{"g1", "g2"} {
		group := group
		go func() {
			out, err := b.Fetch(ctx, group, "orders", 0, 10, 0, 2*time.Second)
			if err != nil {
				errc <- err
				return
			}
			if len(out.Messages) != 1 || string(out.Messages[0].Value) != "wake" {
				errc <- fmt.Errorf("%s got %d messages", group, len(out.Messages))
				return
			}
			errc <- nil
		}()
	}
	time.Sleep(60 * time.Millisecond)
	if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("wake")}); err != nil {
		t.Fatalf("PublishMessage: %v", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if err != nil {
				t.Fatalf("waiting fetch: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("waiting fetch did not wake")
		}
	}
}

func TestFetchLongPollTimeout(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)
	start := time.Now()
	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 80*time.Millisecond)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(res.Messages) != 0 || res.HighWatermark != 0 {
		t.Fatalf("outcome = %+v", res)
	}
	if elapsed := time.Since(start); elapsed < 60*time.Millisecond {
		t.Fatalf("long poll returned too early: %v", elapsed)
	}
}

func TestFetchLongPollContextCanceled(t *testing.T) {
	b := startTestBroker(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 2*time.Second)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancel took too long: %v", elapsed)
	}
}

func TestPublishFetchAckValidation(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 2)

	if _, err := b.PublishMessage(ctx, "missing", 0, &model.Message{}); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("publish missing topic err = %v", err)
	}
	if _, err := b.PublishMessage(ctx, "orders", 9, &model.Message{}); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("publish invalid partition err = %v", err)
	}
	if _, err := b.PublishMessage(ctx, "bad name!", 0, &model.Message{}); !errors.Is(err, model.ErrInvalidTopicName) {
		t.Fatalf("publish bad topic err = %v", err)
	}
	if _, err := b.Fetch(ctx, "bad group!", "orders", 0, 1, 0, 0); !errors.Is(err, model.ErrInvalidGroupName) {
		t.Fatalf("fetch bad group err = %v", err)
	}
	if _, err := b.Fetch(ctx, "g", "missing", 0, 1, 0, 0); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("fetch missing topic err = %v", err)
	}
	if _, err := b.Fetch(ctx, "g", "orders", 5, 1, 0, 0); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("fetch invalid partition err = %v", err)
	}
	if _, err := b.Ack(ctx, "g", "orders", 5, []uint64{0}); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("ack invalid partition err = %v", err)
	}

	// Broker not running.
	b2 := newTestBroker(t, testConfig(t))
	if _, err := b2.PublishMessage(ctx, "orders", 0, &model.Message{}); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("publish not running err = %v", err)
	}
	if _, err := b2.Fetch(ctx, "g", "orders", 0, 1, 0, 0); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("fetch not running err = %v", err)
	}
	if _, err := b2.Ack(ctx, "g", "orders", 0, []uint64{0}); !errors.Is(err, ErrBrokerNotRunning) {
		t.Fatalf("ack not running err = %v", err)
	}

	// Canceled contexts.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := b.PublishMessage(cctx, "orders", 0, &model.Message{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("publish canceled err = %v", err)
	}
	if _, err := b.Fetch(cctx, "g", "orders", 0, 1, 0, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("fetch canceled err = %v", err)
	}
	if _, err := b.Ack(cctx, "g", "orders", 0, []uint64{0}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ack canceled err = %v", err)
	}
}

func TestAck(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)
	for i := 0; i < 2; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	// ACK before any FETCH/ownership is rejected as not the partition owner.
	if _, err := b.Ack(ctx, "g", "orders", 0, []uint64{0}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("ack before fetch err = %v, want ErrNotPartitionOwner", err)
	}

	res, err := b.Fetch(ctx, "g", "orders", 0, 10, 0, 0)
	if err != nil || len(res.Messages) != 2 {
		t.Fatalf("fetch len=%d err=%v", len(res.Messages), err)
	}
	committed, err := b.Ack(ctx, "g", "orders", 0, []uint64{0})
	if err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if committed != 1 {
		t.Fatalf("committed = %d, want 1", committed)
	}
	// Re-acknowledging an already committed offset is idempotent.
	committed, err = b.Ack(ctx, "g", "orders", 0, []uint64{0})
	if err != nil || committed != 1 {
		t.Fatalf("idempotent ack committed=%d err=%v", committed, err)
	}
	// Offset at the current committed cursor is not in flight anymore only if
	// it was never fetched; offset 2 is beyond the high watermark.
	if _, err := b.Ack(ctx, "g", "orders", 0, []uint64{2}); !errors.Is(err, ErrInvalidAckOffset) {
		t.Fatalf("ack beyond high watermark err = %v, want ErrInvalidAckOffset", err)
	}
	// Offset 1 is still in flight; acking it advances the committed watermark.
	committed, err = b.Ack(ctx, "g", "orders", 0, []uint64{1})
	if err != nil || committed != 2 {
		t.Fatalf("ack second committed=%d err=%v, want 2", committed, err)
	}
	// A different group has no owner and cannot ACK.
	if _, err := b.Ack(ctx, "other", "orders", 0, []uint64{0}); !errors.Is(err, ErrNotPartitionOwner) {
		t.Fatalf("ack foreign group err = %v, want ErrNotPartitionOwner", err)
	}
	if _, err := b.Ack(ctx, "g", "orders", 0, nil); !errors.Is(err, ErrInvalidAckOffset) {
		t.Fatalf("ack empty batch err = %v, want ErrInvalidAckOffset", err)
	}
}

func TestConcurrentPublishSinglePartition(t *testing.T) {
	ctx := context.Background()
	b := startTestBroker(t, 1)
	const goroutines = 20
	const perGoroutine = 25

	var wg sync.WaitGroup
	offsets := make(chan uint64, goroutines*perGoroutine)
	errs := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				out, err := b.PublishMessage(ctx, "orders", 0, &model.Message{
					Value: []byte(fmt.Sprintf("%d-%d", id, i)),
				})
				if err != nil {
					errs <- err
					return
				}
				offsets <- out.Offset
			}
		}(g)
	}
	wg.Wait()
	close(offsets)
	close(errs)
	for err := range errs {
		t.Fatalf("publish error: %v", err)
	}

	seen := make(map[uint64]bool, goroutines*perGoroutine)
	for off := range offsets {
		if seen[off] {
			t.Fatalf("duplicate offset %d", off)
		}
		seen[off] = true
	}
	want := uint64(goroutines * perGoroutine)
	if uint64(len(seen)) != want {
		t.Fatalf("got %d offsets, want %d", len(seen), want)
	}
	for off := uint64(0); off < want; off++ {
		if !seen[off] {
			t.Fatalf("missing offset %d", off)
		}
	}
}

func TestConcurrentFetchSameGroupNoDuplicates(t *testing.T) {
	ctx := context.Background()
	const total = 200
	cfg := testConfig(t)
	cfg.Consumer.MaxInflight = total
	b := newTestBroker(t, cfg)
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = b.Shutdown(ctx) })
	if err := b.CreateTopic(ctx, "orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	for i := 0; i < total; i++ {
		if _, err := b.PublishMessage(ctx, "orders", 0, &model.Message{Value: []byte("x")}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	const workers = 8
	results := make(chan uint64, total)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				out, err := b.Fetch(ctx, "g", "orders", 0, 5, 0, 0)
				if err != nil {
					errs <- err
					return
				}
				if len(out.Messages) == 0 {
					if out.CommittedOffset >= total {
						return
					}
					time.Sleep(100 * time.Microsecond)
					continue
				}
				batch := make([]uint64, 0, len(out.Messages))
				for _, m := range out.Messages {
					results <- m.Offset
					batch = append(batch, m.Offset)
				}
				committed, err := b.Ack(ctx, "g", "orders", 0, batch)
				if err != nil {
					errs <- err
					return
				}
				if committed >= total {
					// Drain any remaining empty checks once the group is complete.
					return
				}
			}
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("fetch error: %v", err)
	}
	seen := make(map[uint64]bool, total)
	for off := range results {
		if seen[off] {
			t.Fatalf("duplicate delivery of offset %d", off)
		}
		seen[off] = true
	}
	if len(seen) != total {
		t.Fatalf("delivered %d unique offsets, want %d", len(seen), total)
	}
}
