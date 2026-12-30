// Command benchmark runs the standardized GoMQ v1.0 benchmark matrix (D15).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/internal/network"
	"github.com/LeinXbit/GoMQ/pkg/client"
)

const (
	benchTopic              = "benchmark"
	benchGroup              = "benchmark-group"
	benchmarkFlushInterval  = 2 * time.Millisecond
	benchmarkMaxMessageSize = 4 << 20
)

type combo struct {
	MessageSize int
	Concurrency int
	Policy      string
	BatchSize   int
}

type environmentInfo struct {
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	GoVersion string `json:"go_version"`
	NumCPU    int    `json:"num_cpu"`
}

type parameterInfo struct {
	DurationSeconds        float64  `json:"duration_seconds"`
	WarmupSeconds          float64  `json:"warmup_seconds"`
	Rounds                 int      `json:"rounds"`
	MessageSizes           []int    `json:"message_sizes"`
	Concurrency            []int    `json:"concurrency"`
	Policies               []string `json:"policies"`
	BatchSizes             []int    `json:"batch_sizes"`
	StorageFlushIntervalMs float64  `json:"storage_flush_interval_ms"`
	MaxMessageSizeBytes    int64    `json:"max_message_size_bytes"`
}

type roundResult struct {
	ElapsedSeconds    float64 `json:"elapsed_seconds"`
	MessagesProduced  int64   `json:"messages_produced"`
	ProducedMsgPerSec float64 `json:"produced_msg_per_sec"`
	ProducedMBPerSec  float64 `json:"produced_mb_per_sec"`
	PublishP50Ms      float64 `json:"publish_p50_ms"`
	PublishP95Ms      float64 `json:"publish_p95_ms"`
	PublishP99Ms      float64 `json:"publish_p99_ms"`
	ConsumedMessages  int64   `json:"consumed_messages"`
	E2EP50Ms          float64 `json:"e2e_p50_ms"`
	E2EP95Ms          float64 `json:"e2e_p95_ms"`
	E2EP99Ms          float64 `json:"e2e_p99_ms"`
	CPUSeconds        float64 `json:"cpu_seconds"`
	HeapAllocBytes    uint64  `json:"heap_alloc_bytes"`
	RSSBytes          uint64  `json:"rss_bytes"`
	DiskWriteMBPerSec float64 `json:"disk_write_mb_per_sec"`
	DiskWriteIOPS     float64 `json:"disk_write_iops"`
	Goroutines        int     `json:"goroutines"`
}

type comboResult struct {
	MessageSizeBytes    int           `json:"message_size_bytes"`
	ProducerConcurrency int           `json:"producer_concurrency"`
	Policy              string        `json:"policy"`
	BatchSize           int           `json:"batch_size"`
	Rounds              []roundResult `json:"rounds"`
	Median              roundResult   `json:"median"`
}

type benchmarkReport struct {
	GeneratedAt string          `json:"generated_at"`
	Environment environmentInfo `json:"environment"`
	Parameters  parameterInfo   `json:"parameters"`
	Results     []comboResult   `json:"results"`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gomq-benchmark", flag.ContinueOnError)
	fs.SetOutput(stderr)
	duration := fs.Duration("duration", 500*time.Millisecond, "measurement duration per round")
	warmup := fs.Duration("warmup", 100*time.Millisecond, "warmup duration per round (0 disables)")
	rounds := fs.Int("rounds", 3, "rounds per matrix cell")
	sizesFlag := fs.String("sizes", "100,1024,10240", "comma-separated message sizes in bytes")
	concurrencyFlag := fs.String("concurrency", "1,10,50,100", "comma-separated producer concurrency levels")
	policiesFlag := fs.String("policies", "memory,sync,batch", "comma-separated policies: memory,sync,batch")
	batchesFlag := fs.String("batches", "10,50,100", "comma-separated publish batch sizes")
	outPath := fs.String("out", "", "optional JSON output path")
	markdownPath := fs.String("markdown", "", "optional Markdown report output path")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *duration <= 0 || *warmup < 0 || *rounds < 1 {
		fmt.Fprintln(stderr, "gomq-benchmark: duration must be > 0, warmup >= 0, rounds >= 1")
		return 2
	}
	sizes, err := parseIntList(*sizesFlag)
	if err != nil || len(sizes) == 0 {
		fmt.Fprintf(stderr, "gomq-benchmark: invalid -sizes: %v\n", err)
		return 2
	}
	concurrencies, err := parseIntList(*concurrencyFlag)
	if err != nil || len(concurrencies) == 0 {
		fmt.Fprintf(stderr, "gomq-benchmark: invalid -concurrency: %v\n", err)
		return 2
	}
	batches, err := parseIntList(*batchesFlag)
	if err != nil || len(batches) == 0 {
		fmt.Fprintf(stderr, "gomq-benchmark: invalid -batches: %v\n", err)
		return 2
	}
	for _, b := range batches {
		if b > 1000 {
			fmt.Fprintf(stderr, "gomq-benchmark: batch size %d exceeds protocol max 1000\n", b)
			return 2
		}
	}
	policies, err := parseStringList(*policiesFlag)
	if err != nil || len(policies) == 0 {
		fmt.Fprintf(stderr, "gomq-benchmark: invalid -policies: %v\n", err)
		return 2
	}
	for _, p := range policies {
		if p != "memory" && p != "sync" && p != "batch" {
			fmt.Fprintf(stderr, "gomq-benchmark: unsupported policy %q (want memory, sync, or batch)\n", p)
			return 2
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	combos := make([]combo, 0, len(sizes)*len(concurrencies)*len(policies)*len(batches))
	for _, policy := range policies {
		for _, size := range sizes {
			for _, concurrency := range concurrencies {
				for _, batch := range batches {
					combos = append(combos, combo{MessageSize: size, Concurrency: concurrency, Policy: policy, BatchSize: batch})
				}
			}
		}
	}

	report := benchmarkReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Environment: environmentInfo{
			OS:        runtime.GOOS,
			Arch:      runtime.GOARCH,
			GoVersion: runtime.Version(),
			NumCPU:    runtime.NumCPU(),
		},
		Parameters: parameterInfo{
			DurationSeconds:        duration.Seconds(),
			WarmupSeconds:          warmup.Seconds(),
			Rounds:                 *rounds,
			MessageSizes:           sizes,
			Concurrency:            concurrencies,
			Policies:               policies,
			BatchSizes:             batches,
			StorageFlushIntervalMs: benchmarkFlushInterval.Seconds() * 1000,
			MaxMessageSizeBytes:    benchmarkMaxMessageSize,
		},
	}

	for i, c := range combos {
		if err := ctx.Err(); err != nil {
			fmt.Fprintln(stderr, "gomq-benchmark: interrupted")
			return 1
		}
		fmt.Fprintf(stderr, "[%d/%d] policy=%s size=%dB concurrency=%d batch=%d\n",
			i+1, len(combos), c.Policy, c.MessageSize, c.Concurrency, c.BatchSize)
		row, err := runCombo(ctx, c, *duration, *warmup, *rounds)
		if err != nil {
			fmt.Fprintf(stderr, "gomq-benchmark: %s size=%d concurrency=%d batch=%d: %v\n",
				c.Policy, c.MessageSize, c.Concurrency, c.BatchSize, err)
			return 1
		}
		report.Results = append(report.Results, row)
	}

	if *outPath != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "gomq-benchmark: marshal JSON: %v\n", err)
			return 1
		}
		if err := writeFile(*outPath, append(data, '\n')); err != nil {
			fmt.Fprintf(stderr, "gomq-benchmark: write JSON: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "wrote JSON report: %s\n", *outPath)
	}
	if *markdownPath != "" {
		if err := writeFile(*markdownPath, []byte(renderMarkdown(report))); err != nil {
			fmt.Fprintf(stderr, "gomq-benchmark: write Markdown: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "wrote Markdown report: %s\n", *markdownPath)
	}

	// Emit a compact summary to stdout.
	fmt.Fprintf(stdout, "GoMQ benchmark completed: %d matrix cells, %d rounds/cell, duration=%s warmup=%s\n",
		len(report.Results), *rounds, *duration, *warmup)
	for _, r := range report.Results {
		fmt.Fprintf(stdout, "%s size=%d conc=%d batch=%d: %.0f msg/s, publish p95=%.2fms, e2e p95=%.2fms\n",
			r.Policy, r.MessageSizeBytes, r.ProducerConcurrency, r.BatchSize,
			r.Median.ProducedMsgPerSec, r.Median.PublishP95Ms, r.Median.E2EP95Ms)
	}
	return 0
}

func parseIntList(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid positive integer %q", p)
		}
		out = append(out, v)
	}
	return out, nil
}

func parseStringList(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.ToLower(strings.TrimSpace(p))
		if p != "" {
			out = append(out, p)
		}
	}
	return out, nil
}

func writeFile(path string, data []byte) error {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}

func runCombo(ctx context.Context, c combo, duration, warmup time.Duration, rounds int) (comboResult, error) {
	row := comboResult{
		MessageSizeBytes:    c.MessageSize,
		ProducerConcurrency: c.Concurrency,
		Policy:              c.Policy,
		BatchSize:           c.BatchSize,
	}
	for i := 0; i < rounds; i++ {
		var (
			res roundResult
			err error
		)
		if c.Policy == "memory" {
			res, err = runMemoryRound(ctx, c, duration, warmup)
		} else {
			res, err = runTCPRound(ctx, c, duration, warmup)
		}
		if err != nil {
			return row, fmt.Errorf("round %d: %w", i+1, err)
		}
		row.Rounds = append(row.Rounds, res)
	}
	row.Median = medianRound(row.Rounds)
	return row, nil
}

func medianRound(rounds []roundResult) roundResult {
	var out roundResult
	if len(rounds) == 0 {
		return out
	}
	vals := make([]float64, 0, len(rounds))
	collect := func(get func(roundResult) float64) float64 {
		vals = vals[:0]
		for _, r := range rounds {
			vals = append(vals, get(r))
		}
		return medianFloat(vals)
	}
	out.ElapsedSeconds = collect(func(r roundResult) float64 { return r.ElapsedSeconds })
	out.MessagesProduced = int64(math.Round(collect(func(r roundResult) float64 { return float64(r.MessagesProduced) })))
	out.ProducedMsgPerSec = collect(func(r roundResult) float64 { return r.ProducedMsgPerSec })
	out.ProducedMBPerSec = collect(func(r roundResult) float64 { return r.ProducedMBPerSec })
	out.PublishP50Ms = collect(func(r roundResult) float64 { return r.PublishP50Ms })
	out.PublishP95Ms = collect(func(r roundResult) float64 { return r.PublishP95Ms })
	out.PublishP99Ms = collect(func(r roundResult) float64 { return r.PublishP99Ms })
	out.ConsumedMessages = int64(math.Round(collect(func(r roundResult) float64 { return float64(r.ConsumedMessages) })))
	out.E2EP50Ms = collect(func(r roundResult) float64 { return r.E2EP50Ms })
	out.E2EP95Ms = collect(func(r roundResult) float64 { return r.E2EP95Ms })
	out.E2EP99Ms = collect(func(r roundResult) float64 { return r.E2EP99Ms })
	out.CPUSeconds = collect(func(r roundResult) float64 { return r.CPUSeconds })
	out.HeapAllocBytes = uint64(math.Round(collect(func(r roundResult) float64 { return float64(r.HeapAllocBytes) })))
	out.RSSBytes = uint64(math.Round(collect(func(r roundResult) float64 { return float64(r.RSSBytes) })))
	out.DiskWriteMBPerSec = collect(func(r roundResult) float64 { return r.DiskWriteMBPerSec })
	out.DiskWriteIOPS = collect(func(r roundResult) float64 { return r.DiskWriteIOPS })
	out.Goroutines = int(math.Round(collect(func(r roundResult) float64 { return float64(r.Goroutines) })))
	return out
}

func runProducerPhase(
	ctx context.Context,
	totalProduced *atomic.Int64,
	c combo,
	duration time.Duration,
	recording bool,
	publish func(worker int, ctx context.Context, msgs []client.Message) error,
) (time.Duration, *latencyHist, error) {
	start := time.Now()
	deadline := start.Add(duration)
	hists := make([]*latencyHist, c.Concurrency)
	errCh := make(chan error, c.Concurrency)
	var wg sync.WaitGroup
	for i := 0; i < c.Concurrency; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			value := bytes.Repeat([]byte{'x'}, c.MessageSize)
			msgs := make([]client.Message, c.BatchSize)
			for j := range msgs {
				msgs[j] = client.Message{Value: value}
			}
			hist := newLatencyHist()
			for {
				now := time.Now()
				if !now.Before(deadline) || ctx.Err() != nil {
					break
				}
				for j := range msgs {
					msgs[j].Timestamp = now
				}
				opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				err := publish(worker, opCtx, msgs)
				cancel()
				elapsed := time.Since(now)
				if err != nil {
					if ctx.Err() != nil {
						break
					}
					select {
					case errCh <- fmt.Errorf("producer %d: %w", worker, err):
					default:
					}
					break
				}
				totalProduced.Add(int64(c.BatchSize))
				if recording {
					hist.Observe(elapsed.Seconds())
				}
			}
			if recording {
				hists[worker] = hist
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if err := ctx.Err(); err != nil {
		return elapsed, nil, err
	}
	select {
	case err := <-errCh:
		return elapsed, nil, err
	default:
	}
	merged := newLatencyHist()
	if recording {
		for _, h := range hists {
			merged.Merge(h)
		}
	}
	return elapsed, merged, nil
}

func waitConsumed(ctx context.Context, totalProduced, totalConsumed *atomic.Int64, errCh <-chan error, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if totalConsumed.Load() >= totalProduced.Load() {
			return nil
		}
		select {
		case err := <-errCh:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("drain timeout: consumed %d of %d produced messages", totalConsumed.Load(), totalProduced.Load())
		}
	}
}

func freePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

func runTCPRound(ctx context.Context, c combo, duration, warmup time.Duration) (roundResult, error) {
	ports := make([]int, 3)
	seen := make(map[int]bool)
	for i := range ports {
		for {
			port, err := freePort()
			if err != nil {
				return roundResult{}, fmt.Errorf("allocate port: %w", err)
			}
			if !seen[port] {
				seen[port] = true
				ports[i] = port
				break
			}
		}
	}
	dataDir, err := os.MkdirTemp("", "gomq-bench-*")
	if err != nil {
		return roundResult{}, fmt.Errorf("create temp data dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dataDir) }()

	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Broker.Port = ports[0]
	cfg.Broker.HTTPPort = ports[1]
	cfg.Metrics.Enabled = false
	cfg.Metrics.Port = ports[2]
	cfg.Broker.DataDir = dataDir
	cfg.Broker.MaxMessageSize = benchmarkMaxMessageSize
	cfg.Storage.SyncPolicy = c.Policy
	cfg.Storage.FlushInterval = config.Duration(benchmarkFlushInterval)
	cfg.Producer.BatchSize = c.BatchSize
	cfg.Log.Level = "error"

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b, err := broker.New(cfg, logger)
	if err != nil {
		return roundResult{}, fmt.Errorf("broker.New: %w", err)
	}
	if err := b.Start(ctx); err != nil {
		return roundResult{}, fmt.Errorf("broker.Start: %w", err)
	}
	srv, err := network.NewServer(b, logger)
	if err != nil {
		_ = b.Shutdown(context.Background())
		return roundResult{}, fmt.Errorf("network.NewServer: %w", err)
	}
	if err := srv.Start(ctx); err != nil {
		_ = b.Shutdown(context.Background())
		return roundResult{}, fmt.Errorf("network.Start: %w", err)
	}
	if err := b.CreateTopic(ctx, benchTopic, 1); err != nil {
		_ = srv.Shutdown(context.Background())
		_ = b.Shutdown(context.Background())
		return roundResult{}, fmt.Errorf("CreateTopic: %w", err)
	}
	addr := srv.Addr().String()

	producerClients := make([]*client.Client, c.Concurrency)
	var consumer *client.Client
	cleanup := func() {
		for _, cl := range producerClients {
			if cl != nil {
				_ = cl.Close()
			}
		}
		if consumer != nil {
			_ = consumer.Close()
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(stopCtx)
		_ = b.Shutdown(stopCtx)
		_ = os.RemoveAll(dataDir)
	}
	for i := 0; i < c.Concurrency; i++ {
		cl, err := client.Dial(ctx, addr, client.Options{ClientID: fmt.Sprintf("bench-producer-%d", i), Role: client.RoleProducer})
		if err != nil {
			cleanup()
			return roundResult{}, fmt.Errorf("dial producer %d: %w", i, err)
		}
		producerClients[i] = cl
	}
	consumer, err = client.Dial(ctx, addr, client.Options{ClientID: "bench-consumer", Role: client.RoleConsumer})
	if err != nil {
		cleanup()
		return roundResult{}, fmt.Errorf("dial consumer: %w", err)
	}
	defer cleanup()

	var totalProduced, totalConsumed atomic.Int64
	var measureMode atomic.Bool
	consumerErrCh := make(chan error, 1)
	consumerStop := make(chan struct{})
	consumerDone := make(chan struct{})
	consumerHistCh := make(chan *latencyHist, 1)
	go func() {
		defer close(consumerDone)
		e2eHist := newLatencyHist()
		defer func() { consumerHistCh <- e2eHist }()
		for {
			select {
			case <-consumerStop:
				return
			default:
			}
			fetchCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			res, err := consumer.Fetch(fetchCtx, benchGroup, benchTopic, 0, 100, 20*time.Millisecond)
			cancel()
			if err != nil {
				select {
				case <-consumerStop:
					return
				default:
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					select {
					case <-consumerStop:
						return
					default:
						continue
					}
				}
				select {
				case consumerErrCh <- err:
				default:
				}
				return
			}
			if len(res.Messages) == 0 {
				continue
			}
			offsets := make([]uint64, len(res.Messages))
			for i, m := range res.Messages {
				offsets[i] = m.Offset
			}
			ackCtx, cancelAck := context.WithTimeout(context.Background(), 10*time.Second)
			_, err = consumer.Ack(ackCtx, benchGroup, benchTopic, 0, offsets)
			cancelAck()
			if err != nil {
				select {
				case <-consumerStop:
					return
				default:
				}
				select {
				case consumerErrCh <- err:
				default:
				}
				return
			}
			ackAt := time.Now()
			totalConsumed.Add(int64(len(res.Messages)))
			if measureMode.Load() {
				for _, m := range res.Messages {
					lat := ackAt.Sub(m.Timestamp).Seconds()
					if lat < 0 {
						lat = 0
					}
					e2eHist.Observe(lat)
				}
			}
		}
	}()

	publish := func(worker int, opCtx context.Context, msgs []client.Message) error {
		_, err := producerClients[worker].PublishBatch(opCtx, benchTopic, 0, msgs)
		return err
	}

	if warmup > 0 {
		if _, _, err := runProducerPhase(ctx, &totalProduced, c, warmup, false, publish); err != nil {
			close(consumerStop)
			<-consumerDone
			return roundResult{}, fmt.Errorf("warmup: %w", err)
		}
		if err := waitConsumed(ctx, &totalProduced, &totalConsumed, consumerErrCh, 60*time.Second); err != nil {
			close(consumerStop)
			<-consumerDone
			return roundResult{}, fmt.Errorf("warmup drain: %w", err)
		}
	}

	beforeProc := takeProcSnapshot()
	beforeProduced := totalProduced.Load()
	measureMode.Store(true)
	elapsed, publishHist, err := runProducerPhase(ctx, &totalProduced, c, duration, true, publish)
	if err != nil {
		measureMode.Store(false)
		close(consumerStop)
		<-consumerDone
		return roundResult{}, fmt.Errorf("measurement: %w", err)
	}
	afterProduced := totalProduced.Load()
	measuredMessages := afterProduced - beforeProduced
	if measuredMessages <= 0 {
		measureMode.Store(false)
		close(consumerStop)
		<-consumerDone
		return roundResult{}, errors.New("measurement produced zero messages")
	}
	afterProc := takeProcSnapshot()
	goroutines := runtime.NumGoroutine()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if err := waitConsumed(ctx, &totalProduced, &totalConsumed, consumerErrCh, 120*time.Second); err != nil {
		measureMode.Store(false)
		close(consumerStop)
		<-consumerDone
		return roundResult{}, fmt.Errorf("measurement drain: %w", err)
	}
	measureMode.Store(false)
	close(consumerStop)
	<-consumerDone
	e2eHist := <-consumerHistCh

	elapsedSec := elapsed.Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 1e-9
	}
	wallSec := elapsedSec
	diskDelta := float64(afterProc.DiskWriteBytes - beforeProc.DiskWriteBytes)
	opsDelta := float64(afterProc.DiskWriteOps - beforeProc.DiskWriteOps)
	cpuDelta := (afterProc.CPUUserSeconds + afterProc.CPUSystemSeconds) - (beforeProc.CPUUserSeconds + beforeProc.CPUSystemSeconds)
	if cpuDelta < 0 {
		cpuDelta = 0
	}
	res := roundResult{
		ElapsedSeconds:    elapsedSec,
		MessagesProduced:  measuredMessages,
		ProducedMsgPerSec: float64(measuredMessages) / elapsedSec,
		ProducedMBPerSec:  float64(measuredMessages) * float64(c.MessageSize) / (1024 * 1024) / elapsedSec,
		PublishP50Ms:      publishHist.Percentile(0.50) * 1000,
		PublishP95Ms:      publishHist.Percentile(0.95) * 1000,
		PublishP99Ms:      publishHist.Percentile(0.99) * 1000,
		ConsumedMessages:  measuredMessages,
		E2EP50Ms:          e2eHist.Percentile(0.50) * 1000,
		E2EP95Ms:          e2eHist.Percentile(0.95) * 1000,
		E2EP99Ms:          e2eHist.Percentile(0.99) * 1000,
		CPUSeconds:        cpuDelta,
		HeapAllocBytes:    ms.HeapAlloc,
		RSSBytes:          afterProc.RSSBytes,
		DiskWriteMBPerSec: diskDelta / (1024 * 1024) / wallSec,
		DiskWriteIOPS:     opsDelta / wallSec,
		Goroutines:        goroutines,
	}
	return res, nil
}

type memBroker struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []client.Message
	cap    int
	closed bool
}

func newMemBroker(capacity int) *memBroker {
	m := &memBroker{cap: capacity}
	m.cond = sync.NewCond(&m.mu)
	return m
}

func (m *memBroker) PublishBatch(msgs []client.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for !m.closed && len(m.queue)+len(msgs) > m.cap {
		m.cond.Wait()
	}
	if m.closed {
		return errors.New("memory broker closed")
	}
	m.queue = append(m.queue, msgs...)
	m.cond.Broadcast()
	return nil
}

func (m *memBroker) PollBatch(max int) ([]client.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for !m.closed && len(m.queue) == 0 {
		m.cond.Wait()
	}
	if len(m.queue) == 0 {
		if m.closed {
			return nil, io.EOF
		}
		return nil, nil
	}
	n := max
	if n > len(m.queue) {
		n = len(m.queue)
	}
	out := make([]client.Message, n)
	copy(out, m.queue[:n])
	m.queue = m.queue[n:]
	if len(m.queue) == 0 {
		m.queue = nil
	}
	m.cond.Broadcast()
	return out, nil
}

func (m *memBroker) Close() {
	m.mu.Lock()
	m.closed = true
	m.cond.Broadcast()
	m.mu.Unlock()
}

func runMemoryRound(ctx context.Context, c combo, duration, warmup time.Duration) (roundResult, error) {
	mb := newMemBroker(10000)
	defer mb.Close()
	var totalProduced, totalConsumed atomic.Int64
	var measureMode atomic.Bool
	consumerErrCh := make(chan error, 1)
	consumerStop := make(chan struct{})
	consumerDone := make(chan struct{})
	consumerHistCh := make(chan *latencyHist, 1)
	go func() {
		defer close(consumerDone)
		e2eHist := newLatencyHist()
		defer func() { consumerHistCh <- e2eHist }()
		for {
			select {
			case <-consumerStop:
				return
			default:
			}
			msgs, err := mb.PollBatch(100)
			if err != nil {
				if errors.Is(err, io.EOF) {
					return
				}
				select {
				case consumerErrCh <- err:
				default:
				}
				return
			}
			if len(msgs) == 0 {
				continue
			}
			ackAt := time.Now()
			totalConsumed.Add(int64(len(msgs)))
			if measureMode.Load() {
				for _, msg := range msgs {
					lat := ackAt.Sub(msg.Timestamp).Seconds()
					if lat < 0 {
						lat = 0
					}
					e2eHist.Observe(lat)
				}
			}
		}
	}()

	publish := func(_ int, _ context.Context, msgs []client.Message) error {
		return mb.PublishBatch(msgs)
	}
	if warmup > 0 {
		if _, _, err := runProducerPhase(ctx, &totalProduced, c, warmup, false, publish); err != nil {
			mb.Close()
			close(consumerStop)
			<-consumerDone
			return roundResult{}, fmt.Errorf("warmup: %w", err)
		}
		if err := waitConsumed(ctx, &totalProduced, &totalConsumed, consumerErrCh, 60*time.Second); err != nil {
			mb.Close()
			close(consumerStop)
			<-consumerDone
			return roundResult{}, fmt.Errorf("warmup drain: %w", err)
		}
	}

	beforeProc := takeProcSnapshot()
	beforeProduced := totalProduced.Load()
	measureMode.Store(true)
	elapsed, publishHist, err := runProducerPhase(ctx, &totalProduced, c, duration, true, publish)
	if err != nil {
		measureMode.Store(false)
		mb.Close()
		close(consumerStop)
		<-consumerDone
		return roundResult{}, fmt.Errorf("measurement: %w", err)
	}
	measuredMessages := totalProduced.Load() - beforeProduced
	if measuredMessages <= 0 {
		measureMode.Store(false)
		mb.Close()
		close(consumerStop)
		<-consumerDone
		return roundResult{}, errors.New("measurement produced zero messages")
	}
	afterProc := takeProcSnapshot()
	goroutines := runtime.NumGoroutine()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if err := waitConsumed(ctx, &totalProduced, &totalConsumed, consumerErrCh, 60*time.Second); err != nil {
		measureMode.Store(false)
		mb.Close()
		close(consumerStop)
		<-consumerDone
		return roundResult{}, fmt.Errorf("measurement drain: %w", err)
	}
	measureMode.Store(false)
	mb.Close()
	close(consumerStop)
	<-consumerDone
	e2eHist := <-consumerHistCh

	elapsedSec := elapsed.Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 1e-9
	}
	diskDelta := float64(afterProc.DiskWriteBytes - beforeProc.DiskWriteBytes)
	opsDelta := float64(afterProc.DiskWriteOps - beforeProc.DiskWriteOps)
	cpuDelta := (afterProc.CPUUserSeconds + afterProc.CPUSystemSeconds) - (beforeProc.CPUUserSeconds + beforeProc.CPUSystemSeconds)
	if cpuDelta < 0 {
		cpuDelta = 0
	}
	return roundResult{
		ElapsedSeconds:    elapsedSec,
		MessagesProduced:  measuredMessages,
		ProducedMsgPerSec: float64(measuredMessages) / elapsedSec,
		ProducedMBPerSec:  float64(measuredMessages) * float64(c.MessageSize) / (1024 * 1024) / elapsedSec,
		PublishP50Ms:      publishHist.Percentile(0.50) * 1000,
		PublishP95Ms:      publishHist.Percentile(0.95) * 1000,
		PublishP99Ms:      publishHist.Percentile(0.99) * 1000,
		ConsumedMessages:  measuredMessages,
		E2EP50Ms:          e2eHist.Percentile(0.50) * 1000,
		E2EP95Ms:          e2eHist.Percentile(0.95) * 1000,
		E2EP99Ms:          e2eHist.Percentile(0.99) * 1000,
		CPUSeconds:        cpuDelta,
		HeapAllocBytes:    ms.HeapAlloc,
		RSSBytes:          afterProc.RSSBytes,
		DiskWriteMBPerSec: diskDelta / (1024 * 1024) / elapsedSec,
		DiskWriteIOPS:     opsDelta / elapsedSec,
		Goroutines:        goroutines,
	}, nil
}

func renderMarkdown(report benchmarkReport) string {
	var b strings.Builder
	b.WriteString("# GoMQ v1.0 Benchmark Report\n\n")
	b.WriteString("Generated by `cmd/benchmark` using the standardized D15 matrix. ")
	b.WriteString("Each matrix cell runs a warm-up followed by a fixed-duration measurement window; ")
	b.WriteString("each round uses a fresh broker (for Sync/Batch Sync) or a fresh in-memory baseline queue. ")
	b.WriteString("Values below are the median of the recorded rounds.\n\n")

	b.WriteString("## Environment\n\n")
	fmt.Fprintf(&b, "- OS/Arch: `%s/%s`\n", report.Environment.OS, report.Environment.Arch)
	fmt.Fprintf(&b, "- Go: `%s`\n", report.Environment.GoVersion)
	fmt.Fprintf(&b, "- Logical CPUs: `%d`\n", report.Environment.NumCPU)
	fmt.Fprintf(&b, "- Generated at: `%s`\n\n", report.GeneratedAt)

	b.WriteString("## Parameters\n\n")
	fmt.Fprintf(&b, "- Measurement duration: `%.0f ms`\n", report.Parameters.DurationSeconds*1000)
	fmt.Fprintf(&b, "- Warm-up duration: `%.0f ms`\n", report.Parameters.WarmupSeconds*1000)
	fmt.Fprintf(&b, "- Rounds per cell: `%d`\n", report.Parameters.Rounds)
	fmt.Fprintf(&b, "- Message sizes (bytes): `%v`\n", report.Parameters.MessageSizes)
	fmt.Fprintf(&b, "- Producer concurrency: `%v`\n", report.Parameters.Concurrency)
	fmt.Fprintf(&b, "- Policies: `%v`\n", report.Parameters.Policies)
	fmt.Fprintf(&b, "- Batch sizes: `%v`\n", report.Parameters.BatchSizes)
	fmt.Fprintf(&b, "- Broker benchmark tuning: `storage.flush_interval=%.0f ms`, `producer.batch_size=<batch>`, `broker.max_message_size=%d bytes`\n\n",
		report.Parameters.StorageFlushIntervalMs, report.Parameters.MaxMessageSizeBytes)

	b.WriteString("Definitions:\n\n")
	b.WriteString("- **Message**: payload size in bytes; a single topic with 1 partition is used.\n")
	b.WriteString("- **Policies**: `memory` is an in-process in-memory queue baseline (no TCP, no WAL); `sync` and `batch` use the real TCP broker with `storage.sync_policy` set accordingly.\n")
	b.WriteString("- **Produced msg/s, MB/s**: messages completed by producers during the measurement window divided by producer window time (MB = 1024×1024 bytes).\n")
	b.WriteString("- **Publish latency**: latency of one batch PUBLISH RPC, measured at the producer client.\n")
	b.WriteString("- **End-to-end latency**: from the message timestamp produced by the client to consumer ACK completion (millisecond protocol timestamp granularity).\n")
	b.WriteString("- **Disk write MB/s, IOPS**: process I/O write counters (Windows `GetProcessIoCounters` / Linux `/proc/self/io`); `memory` is expected to be near zero.\n")
	b.WriteString("- **CPU**: process user+kernel CPU time consumed during the measurement window. **RSS/Heap**: process working set or Linux RSS, and Go heap allocation after the producers finish.\n\n")

	b.WriteString("## Results (median of rounds)\n\n")
	b.WriteString("| Policy | Msg B | Conc | Batch | Msg/s | MB/s | Pub P50/P95/P99 (ms) | E2E P50/P95/P99 (ms) | CPU s | Heap MB | RSS MB | Disk MB/s | IOPS | Goroutines |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range report.Results {
		m := r.Median
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %.0f | %.2f | %.2f / %.2f / %.2f | %.2f / %.2f / %.2f | %.3f | %.1f | %.1f | %.2f | %.0f | %d |\n",
			r.Policy, r.MessageSizeBytes, r.ProducerConcurrency, r.BatchSize,
			m.ProducedMsgPerSec, m.ProducedMBPerSec,
			m.PublishP50Ms, m.PublishP95Ms, m.PublishP99Ms,
			m.E2EP50Ms, m.E2EP95Ms, m.E2EP99Ms,
			m.CPUSeconds, float64(m.HeapAllocBytes)/(1024*1024), float64(m.RSSBytes)/(1024*1024),
			m.DiskWriteMBPerSec, m.DiskWriteIOPS, m.Goroutines)
	}
	b.WriteString("\n## Reproducing\n\n")
	b.WriteString("```bash\ngo run ./cmd/benchmark -duration 500ms -warmup 100ms -rounds 3 \\\n  -out docs/benchmark-results.json -markdown docs/benchmark.md\n```\n\n")
	b.WriteString("On Windows PowerShell, use `scripts/benchmark.ps1`; on Unix-like shells, use `scripts/benchmark.sh`. ")
	b.WriteString("The raw per-round values are preserved in `docs/benchmark-results.json`.\n")
	return b.String()
}
