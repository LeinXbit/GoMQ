package recovery_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/network"
	"github.com/LeinXbit/GoMQ/pkg/client"
)

func TestMain(m *testing.M) {
	if os.Getenv("GOMQ_CRASH_HELPER") == "1" {
		os.Exit(runCrashHelper())
	}
	os.Exit(m.Run())
}

// runCrashHelper runs a real broker + TCP server inside a child test process.
// The parent terminates this process abruptly to simulate kill -9.
func runCrashHelper() int {
	dataDir := os.Getenv("GOMQ_HELPER_DATA_DIR")
	portStr := os.Getenv("GOMQ_HELPER_PORT")
	port, err := strconv.Atoi(portStr)
	if err != nil || dataDir == "" {
		fmt.Fprintln(os.Stderr, "helper: missing GOMQ_HELPER_DATA_DIR/GOMQ_HELPER_PORT")
		return 2
	}
	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Broker.Port = port
	cfg.Broker.HTTPPort = distinctPort(port, 1)
	cfg.Broker.DataDir = dataDir
	cfg.Broker.MaxMessageSize = 1024
	cfg.Storage.SegmentSize = 6144
	cfg.Storage.IndexInterval = 128
	cfg.Storage.SyncPolicy = "sync"
	cfg.Metrics.Enabled = false

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	b, err := broker.New(cfg, logger)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper: broker.New:", err)
		return 1
	}
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "helper: broker.Start:", err)
		return 1
	}
	if _, ok := b.Topic("orders"); !ok {
		if err := b.CreateTopic(ctx, "orders", 1); err != nil {
			fmt.Fprintln(os.Stderr, "helper: CreateTopic:", err)
			return 1
		}
	}
	srv, err := network.NewServer(b, logger)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper: network.NewServer:", err)
		return 1
	}
	if err := srv.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "helper: server.Start:", err)
		return 1
	}
	fmt.Fprintf(os.Stdout, "READY %s\n", srv.Addr().String())
	select {} // stay alive until the parent kills this process
}

func distinctPort(port, delta int) int {
	for _, candidate := range []int{port + delta, port - delta, 18080 + delta, 19090 + delta} {
		if candidate >= 1 && candidate <= 65535 && candidate != port {
			return candidate
		}
	}
	return 1
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type helperProc struct {
	cmd     *exec.Cmd
	addr    string
	stdout  io.ReadCloser
	stderr  *lockedBuffer
	mu      sync.Mutex
	reaped  bool
	waitErr error
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("close reserved listener: %v", err)
	}
	return port
}

func startHelper(t *testing.T, dataDir string) *helperProc {
	t.Helper()
	port := freePort(t)
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		"GOMQ_CRASH_HELPER=1",
		"GOMQ_HELPER_DATA_DIR="+dataDir,
		"GOMQ_HELPER_PORT="+strconv.Itoa(port),
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("helper stdout pipe: %v", err)
	}
	stderr := &lockedBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start broker helper: %v", err)
	}
	h := &helperProc{cmd: cmd, stdout: stdout, stderr: stderr}

	type readResult struct {
		line string
		err  error
	}
	readyCh := make(chan readResult, 1)
	go func() {
		line, err := bufio.NewReader(stdout).ReadString('\n')
		readyCh <- readResult{line: line, err: err}
	}()

	select {
	case res := <-readyCh:
		if res.err != nil {
			h.kill()
			t.Fatalf("broker helper exited before READY: %v\nstderr:\n%s", res.err, stderr.String())
		}
		line := strings.TrimSpace(res.line)
		if !strings.HasPrefix(line, "READY ") {
			h.kill()
			t.Fatalf("unexpected helper readiness line %q\nstderr:\n%s", line, stderr.String())
		}
		h.addr = strings.TrimSpace(strings.TrimPrefix(line, "READY "))
		return h
	case <-time.After(15 * time.Second):
		h.kill()
		t.Fatalf("timed out waiting for broker helper READY\nstderr:\n%s", stderr.String())
		return nil
	}
}

// kill abruptly terminates the broker process. On Unix, os.Process.Kill sends
// SIGKILL; on Windows it calls TerminateProcess. Both are uncatchable forced
// terminations equivalent to kill -9 for recovery testing.
func (h *helperProc) kill() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.reaped {
		return h.waitErr
	}
	h.reaped = true
	killErr := h.cmd.Process.Kill()
	waitErr := h.cmd.Wait()
	if killErr != nil {
		h.waitErr = killErr
		return killErr
	}
	h.waitErr = waitErr
	return waitErr
}

func (h *helperProc) alive() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.reaped
}

func publishUntilKilled(
	ctx context.Context,
	addr string,
	round int,
	onAck func(id string),
) (firstAck <-chan struct{}, dialErr <-chan error, done <-chan struct{}) {
	first := make(chan struct{})
	errCh := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		cl, err := client.Dial(ctx, addr, client.Options{
			ClientID:    fmt.Sprintf("crash-producer-%02d", round),
			Role:        client.RoleProducer,
			DialTimeout: 5 * time.Second,
		})
		if err != nil {
			errCh <- err
			return
		}
		defer cl.Close()
		signaled := false
		for seq := 0; ; seq++ {
			id := fmt.Sprintf("r%02d-%06d", round, seq)
			_, err := cl.Publish(ctx, "orders", 0, client.Message{
				MessageID: []byte(id),
				Value:     []byte(id),
			})
			if err != nil {
				return
			}
			onAck(id)
			if !signaled {
				signaled = true
				close(first)
			}
		}
	}()
	return first, errCh, finished
}

func verifyAllMessages(t *testing.T, h *helperProc, round int, acked map[string]struct{}) {
	t.Helper()
	addr := h.addr
	defer func() {
		if t.Failed() {
			t.Logf("helper stderr:\n%s", h.stderr.String())
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := client.Dial(ctx, addr, client.Options{
		ClientID:    fmt.Sprintf("crash-verifier-%02d", round),
		Role:        client.RoleConsumer,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("round %d: dial verifier: %v", round, err)
	}
	defer cl.Close()

	group := fmt.Sprintf("verify-r%02d", round)
	seen := make(map[string]uint64, len(acked))
	var (
		nextOffset uint64
		lastHW     uint64
	)
	for {
		res, err := cl.Fetch(ctx, group, "orders", 0, 1000, 0)
		if err != nil {
			t.Fatalf("round %d: Fetch: %v", round, err)
		}
		lastHW = res.HighWatermark
		if len(res.Messages) == 0 {
			break
		}
		offsetsToAck := make([]uint64, 0, len(res.Messages))
		for _, m := range res.Messages {
			if m.Offset != nextOffset {
				t.Fatalf("round %d: recovered offset %d, want contiguous %d", round, m.Offset, nextOffset)
			}
			nextOffset++
			offsetsToAck = append(offsetsToAck, m.Offset)
			id := string(m.MessageID)
			if string(m.Value) != id {
				t.Fatalf("round %d: offset %d value %q does not match message ID %q", round, m.Offset, m.Value, id)
			}
			if _, dup := seen[id]; dup {
				t.Fatalf("round %d: duplicate recovered message ID %q", round, id)
			}
			seen[id] = m.Offset
		}
		committed, err := cl.Ack(ctx, group, "orders", 0, offsetsToAck)
		if err != nil {
			t.Fatalf("round %d: Ack: %v", round, err)
		}
		if committed != nextOffset {
			t.Fatalf("round %d: committed offset %d after acking %d messages, want %d", round, committed, len(offsetsToAck), nextOffset)
		}
	}
	if nextOffset != lastHW {
		t.Fatalf("round %d: recovered %d messages, high watermark is %d", round, nextOffset, lastHW)
	}
	for id := range acked {
		if _, ok := seen[id]; !ok {
			t.Fatalf("round %d: confirmed message %q missing after forced kill and restart", round, id)
		}
	}
}

func TestKill9RecoveryTwentyRounds(t *testing.T) {
	if testing.Short() {
		t.Skip("crash recovery integration test skipped in -short mode")
	}
	const rounds = 20
	dataDir := t.TempDir()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	h := startHelper(t, dataDir)
	current := h
	t.Cleanup(func() {
		if current != nil && current.alive() {
			_ = current.kill()
		}
	})

	acked := make(map[string]struct{})
	var ackedMu sync.Mutex
	roundAckCounts := make([]int, 0, rounds)
	totalConfirmed := 0

	for round := 1; round <= rounds; round++ {
		before := len(acked)

		pubCtx, pubCancel := context.WithCancel(context.Background())
		firstAck, dialErr, pubDone := publishUntilKilled(pubCtx, current.addr, round, func(id string) {
			ackedMu.Lock()
			acked[id] = struct{}{}
			ackedMu.Unlock()
		})

		select {
		case <-firstAck:
		case err := <-dialErr:
			pubCancel()
			<-pubDone
			t.Fatalf("round %d: producer dial failed: %v", round, err)
		case <-time.After(10 * time.Second):
			pubCancel()
			<-pubDone
			t.Fatalf("round %d: timed out waiting for first acknowledged publish", round)
		}

		// Force-terminate the broker at a random moment while the producer is
		// still writing and waiting for acknowledgements.
		delay := time.Duration(8+rng.Intn(30)) * time.Millisecond
		time.Sleep(delay)
		if err := current.kill(); err == nil {
			t.Fatalf("round %d: expected forced kill to report non-zero exit status", round)
		}
		pubCancel()
		select {
		case <-pubDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: producer did not exit after broker kill", round)
		}

		ackedMu.Lock()
		roundAdded := len(acked) - before
		ackedMu.Unlock()
		if roundAdded == 0 {
			t.Fatalf("round %d: no confirmed messages before kill", round)
		}
		roundAckCounts = append(roundAckCounts, roundAdded)
		totalConfirmed += roundAdded

		// Restart a real broker over the same data directory and verify every
		// confirmed message (including messages confirmed in earlier rounds).
		current = startHelper(t, dataDir)
		ackedMu.Lock()
		snapshot := make(map[string]struct{}, len(acked))
		for id := range acked {
			snapshot[id] = struct{}{}
		}
		ackedMu.Unlock()
		verifyAllMessages(t, current, round, snapshot)
	}

	if totalConfirmed == 0 {
		t.Fatal("no messages were confirmed across crash rounds")
	}
	t.Logf("kill -9 recovery passed: rounds=%d confirmed_messages=%d per_round_acks=%v", rounds, totalConfirmed, roundAckCounts)
}
