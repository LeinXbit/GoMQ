package network

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/pkg/client"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

// TestConcurrent100ProducersAndGoroutineLeak exercises 100 concurrent TCP
// producers writing to one partition, verifies unique contiguous offsets, then
// checks that closing clients and shutting down the server/broker returns all
// goroutines to the pre-test baseline.
func TestConcurrent100ProducersAndGoroutineLeak(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	srv, b, addr := newTestServer(t, 1, nil)
	const (
		producers   = 100
		perProducer = 5
		total       = producers * perProducer
	)
	type producerResult struct {
		id      int
		offsets []uint64
		err     error
	}

	results := make(chan producerResult, producers)
	clients := make([]*client.Client, producers)
	var wg sync.WaitGroup
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			c, err := client.Dial(ctx, addr, client.Options{
				ClientID: fmt.Sprintf("load-producer-%03d", id),
				Role:     client.RoleProducer,
			})
			if err != nil {
				results <- producerResult{id: id, err: err}
				return
			}
			clients[id] = c
			res := producerResult{id: id, offsets: make([]uint64, 0, perProducer)}
			for j := 0; j < perProducer; j++ {
				out, err := c.Publish(ctx, "orders", 0, client.Message{
					Value: []byte(fmt.Sprintf("producer-%03d-message-%d", id, j)),
				})
				if err != nil {
					res.err = err
					break
				}
				res.offsets = append(res.offsets, out.Offset)
			}
			results <- res
		}(i)
	}
	wg.Wait()
	close(results)
	for i, c := range clients {
		if c != nil {
			_ = c.Close()
			clients[i] = nil
		}
	}

	seen := make(map[uint64]bool, total)
	for res := range results {
		if res.err != nil {
			t.Fatalf("producer %d: %v", res.id, res.err)
		}
		if len(res.offsets) != perProducer {
			t.Fatalf("producer %d published %d messages, want %d", res.id, len(res.offsets), perProducer)
		}
		for _, off := range res.offsets {
			if seen[off] {
				t.Fatalf("duplicate offset %d assigned to producer %d", off, res.id)
			}
			seen[off] = true
		}
	}
	if len(seen) != total {
		t.Fatalf("distinct offsets = %d, want %d", len(seen), total)
	}
	for off := uint64(0); off < total; off++ {
		if !seen[off] {
			t.Fatalf("missing offset %d", off)
		}
	}
	waitFor(t, 3*time.Second, "producer connections closed", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})

	verifyCtx, cancelVerify := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelVerify()
	verifier, err := client.Dial(verifyCtx, addr, client.Options{
		ClientID: "load-verifier",
		Role:     client.RoleConsumer,
	})
	if err != nil {
		t.Fatalf("verifier Dial: %v", err)
	}
	expected := uint64(0)
	for expected < total {
		fres, err := verifier.Fetch(verifyCtx, "verify-group", "orders", 0, 100, 0)
		if err != nil {
			_ = verifier.Close()
			t.Fatalf("verifier Fetch at offset %d: %v", expected, err)
		}
		if len(fres.Messages) == 0 {
			_ = verifier.Close()
			t.Fatalf("verifier Fetch returned no messages at offset %d (hw=%d)", expected, fres.HighWatermark)
		}
		batch := make([]uint64, 0, len(fres.Messages))
		for _, m := range fres.Messages {
			if m.Offset != expected {
				_ = verifier.Close()
				t.Fatalf("verifier offset = %d, want %d", m.Offset, expected)
			}
			batch = append(batch, m.Offset)
			expected++
		}
		committed, err := verifier.Ack(verifyCtx, "verify-group", "orders", 0, batch)
		if err != nil {
			_ = verifier.Close()
			t.Fatalf("verifier Ack: %v", err)
		}
		if committed != expected {
			_ = verifier.Close()
			t.Fatalf("verifier committed = %d, want %d", committed, expected)
		}
	}
	if err := verifier.Close(); err != nil {
		t.Fatalf("verifier Close: %v", err)
	}
	waitFor(t, 3*time.Second, "all connections closed", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	if err := srv.Shutdown(stopCtx); err != nil {
		t.Fatalf("Server.Shutdown: %v", err)
	}
	if err := b.Shutdown(stopCtx); err != nil {
		t.Fatalf("Broker.Shutdown: %v", err)
	}
	if srv.ActiveConnections() != 0 || srv.ActiveSessions() != 0 {
		t.Fatalf("after shutdown: connections=%d sessions=%d", srv.ActiveConnections(), srv.ActiveSessions())
	}
	var final int
	waitFor(t, 3*time.Second, "goroutines to return to baseline", func() bool {
		final = runtime.NumGoroutine()
		return final <= baseline+2
	})
	t.Logf("100-producer goroutines baseline=%d final=%d", baseline, final)
}

// TestConcurrentMultipleConsumerPartitions has four consumers in the same group
// concurrently own, fetch and ACK four different partitions of one topic.
func TestConcurrentMultipleConsumerPartitions(t *testing.T) {
	const (
		partitions   = 4
		perPartition = 30
	)
	srv, b, addr := newTestServer(t, partitions, nil)
	ctx := sdkContext(t, 20*time.Second)
	producer := dialSDK(t, addr, "partition-producer", client.RoleProducer)
	for p := int32(0); p < partitions; p++ {
		for i := 0; i < perPartition; i++ {
			if _, err := producer.Publish(ctx, "orders", p, client.Message{
				Value: []byte(fmt.Sprintf("p%d-m%d", p, i)),
			}); err != nil {
				t.Fatalf("Publish partition %d message %d: %v", p, i, err)
			}
		}
	}
	_ = producer.Close()

	results := make([]uint64, partitions)
	errs := make([]error, partitions)
	var wg sync.WaitGroup
	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(part int) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			c, err := client.Dial(cctx, addr, client.Options{
				ClientID: fmt.Sprintf("partition-consumer-%d", part),
				Role:     client.RoleConsumer,
			})
			if err != nil {
				errs[part] = fmt.Errorf("Dial: %w", err)
				return
			}
			defer func() { _ = c.Close() }()

			expected := uint64(0)
			for expected < perPartition {
				fres, err := c.Fetch(cctx, "workers", "orders", int32(part), 10, 0)
				if err != nil {
					errs[part] = fmt.Errorf("Fetch at %d: %w", expected, err)
					return
				}
				if len(fres.Messages) == 0 {
					errs[part] = fmt.Errorf("empty Fetch at offset %d (hw=%d)", expected, fres.HighWatermark)
					return
				}
				batch := make([]uint64, 0, len(fres.Messages))
				for _, m := range fres.Messages {
					if m.Offset != expected {
						errs[part] = fmt.Errorf("offset = %d, want %d", m.Offset, expected)
						return
					}
					batch = append(batch, m.Offset)
					expected++
				}
				committed, err := c.Ack(cctx, "workers", "orders", int32(part), batch)
				if err != nil {
					errs[part] = fmt.Errorf("Ack: %w", err)
					return
				}
				if committed != expected {
					errs[part] = fmt.Errorf("committed = %d, want %d", committed, expected)
					return
				}
			}
			results[part] = expected
		}(p)
	}
	wg.Wait()
	for p := 0; p < partitions; p++ {
		if errs[p] != nil {
			t.Fatalf("partition %d consumer: %v", p, errs[p])
		}
		if results[p] != perPartition {
			t.Fatalf("partition %d consumed %d, want %d", p, results[p], perPartition)
		}
	}

	waitFor(t, 3*time.Second, "consumer connections closed", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})
	for p := 0; p < partitions; p++ {
		outcome, err := b.Fetch(ctx, "workers", "orders", int32(p), 10, 0, 0)
		if err != nil {
			t.Fatalf("Fetch committed state partition %d: %v", p, err)
		}
		if outcome.CommittedOffset != perPartition || outcome.HighWatermark != perPartition {
			t.Fatalf("partition %d committed=%d hw=%d, want %d", p, outcome.CommittedOffset, outcome.HighWatermark, perPartition)
		}
		if len(outcome.Messages) != 0 {
			t.Fatalf("partition %d returned %d already-committed messages", p, len(outcome.Messages))
		}
	}
}

// TestConcurrentPublishAndConsumeSameTopic runs a producer and a consumer over
// separate connections concurrently on one partition, validating ordered
// delivery and ACK progress while writes and offset commits interleave.
func TestConcurrentPublishAndConsumeSameTopic(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)
	const total = 200
	producer := dialSDK(t, addr, "live-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "live-consumer", client.RoleConsumer)

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		pctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for i := 0; i < total; i++ {
			if _, err := producer.Publish(pctx, "orders", 0, client.Message{
				Value: []byte(fmt.Sprintf("live-%d", i)),
			}); err != nil {
				errCh <- fmt.Errorf("Publish %d: %w", i, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		expected := uint64(0)
		for expected < total {
			fres, err := consumer.Fetch(cctx, "live-group", "orders", 0, 10, 50*time.Millisecond)
			if err != nil {
				errCh <- fmt.Errorf("Fetch at %d: %w", expected, err)
				return
			}
			if len(fres.Messages) == 0 {
				continue
			}
			batch := make([]uint64, 0, len(fres.Messages))
			for _, m := range fres.Messages {
				if m.Offset != expected {
					errCh <- fmt.Errorf("offset = %d, want %d", m.Offset, expected)
					return
				}
				batch = append(batch, m.Offset)
				expected++
			}
			committed, err := consumer.Ack(cctx, "live-group", "orders", 0, batch)
			if err != nil {
				errCh <- fmt.Errorf("Ack at %d: %w", expected, err)
				return
			}
			if committed != expected {
				errCh <- fmt.Errorf("committed = %d, want %d", committed, expected)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent publish/consume: %v", err)
	}
	_ = consumer.Close()
	_ = producer.Close()
}

// TestShutdownDrainsInFlightPublish starts a large batch PUBLISH, waits until
// the server has accepted it, then calls Shutdown. The in-flight handler must
// finish, persist all records and deliver the response before the connection is
// closed; the broker remains usable for verification afterwards.
func TestShutdownDrainsInFlightPublish(t *testing.T) {
	srv, b, addr := newTestServer(t, 1, nil)
	raw := dialRaw(t, addr)
	connectRaw(t, raw, "drain-producer")

	const count = 100
	records := make([]protocol.PublishRecord, count)
	for i := range records {
		records[i] = protocol.PublishRecord{
			Topic:     "orders",
			Partition: 0,
			Value:     []byte(fmt.Sprintf("drain-record-%03d", i)),
		}
	}
	body, err := protocol.EncodePublishRequest(protocol.PublishRequest{Records: records})
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	wire, err := protocol.Encode(reqFrame(protocol.CmdPublish, 99, body))
	if err != nil {
		t.Fatalf("protocol.Encode: %v", err)
	}
	if err := raw.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	for len(wire) > 0 {
		n, err := raw.Write(wire)
		if err != nil {
			t.Fatalf("write publish frame: %v", err)
		}
		if n == 0 {
			t.Fatal("write publish frame returned 0 bytes")
		}
		wire = wire[n:]
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		srv.mu.Lock()
		inflight := 0
		for cn := range srv.conns {
			inflight += cn.inflight
		}
		srv.mu.Unlock()
		if inflight > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("server did not accept in-flight PUBLISH before timeout")
		}
		time.Sleep(100 * time.Microsecond)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(stopCtx); err != nil {
		t.Fatalf("Server.Shutdown: %v", err)
	}

	resp := readFrame(t, raw)
	if resp.Type != protocol.FrameTypeResponse || resp.Command != protocol.CmdPublish || resp.RequestID != 99 {
		t.Fatalf("PUBLISH response header = %+v", resp)
	}
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusOK {
		t.Fatalf("PUBLISH response status = %s: %s", env.Status, env.Message)
	}
	pubResp, err := protocol.DecodePublishResponse(env.Payload)
	if err != nil {
		t.Fatalf("DecodePublishResponse: %v", err)
	}
	if len(pubResp.Results) != count {
		t.Fatalf("publish results = %d, want %d", len(pubResp.Results), count)
	}
	for i, res := range pubResp.Results {
		if res.Status != protocol.StatusOK || res.Offset != uint64(i) {
			t.Fatalf("publish result[%d] = %+v, want OK offset %d", i, res, i)
		}
	}
	outcome, err := b.Fetch(context.Background(), "drain-verify", "orders", 0, 100, 0, 0)
	if err != nil {
		t.Fatalf("broker Fetch after drain: %v", err)
	}
	if outcome.HighWatermark != count || len(outcome.Messages) != count {
		t.Fatalf("after drained shutdown: hw=%d messages=%d, want %d", outcome.HighWatermark, len(outcome.Messages), count)
	}
	if srv.ActiveConnections() != 0 || srv.ActiveSessions() != 0 {
		t.Fatalf("after shutdown: connections=%d sessions=%d", srv.ActiveConnections(), srv.ActiveSessions())
	}
}
