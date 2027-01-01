// Command gomqctl is a small CLI for talking to a running GoMQ broker.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/LeinXbit/GoMQ/pkg/client"
)

const defaultAddr = "127.0.0.1:9092"

var defaultClientIDSeq atomic.Uint64

func uniqueClientID(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, os.Getpid(), defaultClientIDSeq.Add(1))
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func usage(w io.Writer) {
	fmt.Fprintf(w, `Usage:
  gomqctl ping    [-addr host:port] [-client-id id] [-timeout 5s]
  gomqctl publish -topic NAME [-partition -1] [-key K] [-value V] [-message-id ID] [-header k=v]... [-addr host:port] [-timeout 5s]
  gomqctl fetch   -topic NAME -group GROUP [-partition 0] [-max 10] [-wait 0s] [-addr host:port] [-timeout 5s]
`)
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "ping":
		return runPing(args[1:], stdout, stderr)
	case "publish":
		return runPublish(args[1:], stdout, stderr)
	case "fetch":
		return runFetch(args[1:], stdout, stderr)
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "gomqctl: unknown command %q\n", args[0])
		usage(stderr)
		return 2
	}
}

func runPing(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gomqctl ping", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", defaultAddr, "broker address host:port")
	clientID := fs.String("client-id", uniqueClientID("gomqctl-ping"), "client id")
	timeout := fs.Duration("timeout", 5*time.Second, "dial/operation timeout")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	c, err := client.Dial(ctx, *addr, client.Options{ClientID: *clientID, Role: client.RoleProducer})
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: %v\n", err)
		return 1
	}
	defer func() { _ = c.Close() }()
	rtt, err := c.Ping(ctx)
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: ping failed: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "PONG rtt=%s server_version=%s\n", rtt.Round(time.Microsecond), c.Info().ServerVersion)
	return 0
}

type headerFlags []string

func (h *headerFlags) String() string { return strings.Join(*h, ",") }

func (h *headerFlags) Set(v string) error {
	*h = append(*h, v)
	return nil
}

func runPublish(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gomqctl publish", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", defaultAddr, "broker address host:port")
	clientID := fs.String("client-id", uniqueClientID("gomqctl-publisher"), "client id")
	topic := fs.String("topic", "", "topic name (required)")
	partition := fs.Int("partition", -1, "partition id, -1 routes by key/round-robin")
	key := fs.String("key", "", "message key")
	value := fs.String("value", "", "message value")
	messageID := fs.String("message-id", "", "optional business message id")
	timeout := fs.Duration("timeout", 5*time.Second, "dial/operation timeout")
	var headers headerFlags
	fs.Var(&headers, "header", "message header in key=value form (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *topic == "" {
		fmt.Fprintln(stderr, "gomqctl publish: -topic is required")
		return 2
	}
	parsedHeaders := make([]client.Header, 0, len(headers))
	for _, raw := range headers {
		k, v, ok := strings.Cut(raw, "=")
		if !ok || k == "" {
			fmt.Fprintf(stderr, "gomqctl publish: invalid -header %q (want key=value)\n", raw)
			return 2
		}
		parsedHeaders = append(parsedHeaders, client.Header{Key: k, Value: []byte(v)})
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	c, err := client.Dial(ctx, *addr, client.Options{ClientID: *clientID, Role: client.RoleProducer})
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: %v\n", err)
		return 1
	}
	defer func() { _ = c.Close() }()

	res, err := c.Publish(ctx, *topic, int32(*partition), client.Message{
		MessageID: []byte(*messageID),
		Key:       []byte(*key),
		Value:     []byte(*value),
		Headers:   parsedHeaders,
	})
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: publish failed: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "published topic=%s partition=%d offset=%d timestamp=%d\n", *topic, res.Partition, res.Offset, res.Timestamp.UnixMilli())
	return 0
}

func runFetch(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gomqctl fetch", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", defaultAddr, "broker address host:port")
	clientID := fs.String("client-id", uniqueClientID("gomqctl-consumer"), "client id")
	group := fs.String("group", "gomqctl-group", "consumer group")
	topic := fs.String("topic", "", "topic name (required)")
	partition := fs.Int("partition", 0, "partition id")
	maxCount := fs.Int("max", 10, "max messages to fetch (0 = broker default)")
	wait := fs.Duration("wait", 0, "long-poll wait duration")
	timeout := fs.Duration("timeout", 5*time.Second, "dial/operation timeout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *topic == "" {
		fmt.Fprintln(stderr, "gomqctl fetch: -topic is required")
		return 2
	}
	if *maxCount < 0 {
		fmt.Fprintln(stderr, "gomqctl fetch: -max must be >= 0")
		return 2
	}
	effectiveTimeout := *timeout
	if need := *wait + 5*time.Second; need > effectiveTimeout {
		effectiveTimeout = need
	}
	ctx, cancel := context.WithTimeout(context.Background(), effectiveTimeout)
	defer cancel()
	c, err := client.Dial(ctx, *addr, client.Options{ClientID: *clientID, Role: client.RoleConsumer})
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: %v\n", err)
		return 1
	}
	defer func() { _ = c.Close() }()

	res, err := c.Fetch(ctx, *group, *topic, int32(*partition), *maxCount, *wait)
	if err != nil {
		fmt.Fprintf(stderr, "gomqctl: fetch failed: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "committed=%d high_watermark=%d count=%d\n", res.CommittedOffset, res.HighWatermark, len(res.Messages))
	for _, m := range res.Messages {
		fmt.Fprintf(stdout, "offset=%d timestamp=%d attempt=%d key=%q value=%q", m.Offset, m.Timestamp.UnixMilli(), m.Attempt, string(m.Key), string(m.Value))
		if len(m.Headers) > 0 {
			parts := make([]string, 0, len(m.Headers))
			for _, h := range m.Headers {
				parts = append(parts, h.Key+"="+string(h.Value))
			}
			fmt.Fprintf(stdout, " headers=%s", strings.Join(parts, ","))
		}
		fmt.Fprintln(stdout)
	}
	return 0
}
