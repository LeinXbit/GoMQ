package network

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/config"
	"github.com/LeinXbit/GoMQ/pkg/client"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func newTestServer(t *testing.T, partitions int, mutate func(*config.Config)) (*Server, *broker.Broker, string) {
	t.Helper()
	cfg := config.Defaults()
	cfg.Broker.Host = "127.0.0.1"
	cfg.Broker.Port = freePort(t)
	cfg.Broker.DataDir = t.TempDir()
	cfg.Metrics.Enabled = false
	cfg.Storage.FlushInterval = config.Duration(2 * time.Millisecond)
	if mutate != nil {
		mutate(&cfg)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	b, err := broker.New(cfg, logger)
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("broker.Start: %v", err)
	}
	if partitions > 0 {
		if err := b.CreateTopic(ctx, "orders", partitions); err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
	}
	srv, err := NewServer(b, logger)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Server.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(stopCtx)
		_ = b.Shutdown(stopCtx)
	})
	return srv, b, srv.Addr().String()
}

func dialRaw(t *testing.T, addr string) net.Conn {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	return nc
}

func writeFrame(t *testing.T, nc net.Conn, f *protocol.Frame) {
	t.Helper()
	if err := nc.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if err := protocol.WriteFrame(nc, f); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
}

func readFrame(t *testing.T, nc net.Conn) *protocol.Frame {
	t.Helper()
	if err := nc.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	f, err := protocol.ReadFrame(nc, 8<<20)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	return f
}

func reqFrame(cmd protocol.Command, requestID uint32, body []byte) *protocol.Frame {
	return &protocol.Frame{
		Version:   protocol.Version,
		Type:      protocol.FrameTypeRequest,
		Command:   cmd,
		RequestID: requestID,
		Body:      body,
	}
}

func envelopeOf(t *testing.T, f *protocol.Frame) protocol.Envelope {
	t.Helper()
	env, err := protocol.DecodeEnvelope(f.Body)
	if err != nil {
		t.Fatalf("DecodeEnvelope: %v", err)
	}
	return env
}

func connectRaw(t *testing.T, nc net.Conn, clientID string) protocol.ConnectResponse {
	t.Helper()
	body, err := protocol.EncodeConnectRequest(protocol.ConnectRequest{
		ClientID:   clientID,
		Role:       protocol.RoleBoth,
		ClientInfo: "raw-test",
	})
	if err != nil {
		t.Fatalf("EncodeConnectRequest: %v", err)
	}
	writeFrame(t, nc, reqFrame(protocol.CmdConnect, 1, body))
	resp := readFrame(t, nc)
	if resp.Type != protocol.FrameTypeResponse || resp.Command != protocol.CmdConnect || resp.RequestID != 1 {
		t.Fatalf("unexpected CONNECT response header: %+v", resp)
	}
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusOK {
		t.Fatalf("CONNECT status = %s: %s", env.Status, env.Message)
	}
	info, err := protocol.DecodeConnectResponse(env.Payload)
	if err != nil {
		t.Fatalf("DecodeConnectResponse: %v", err)
	}
	return info
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timeout after %s waiting for %s", timeout, what)
	}
}

func dialSDK(t *testing.T, addr, clientID string, role uint8) *client.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := client.Dial(ctx, addr, client.Options{ClientID: clientID, Role: role})
	if err != nil {
		t.Fatalf("client.Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func sdkContext(t *testing.T, timeout time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	return ctx
}

func statusError(t *testing.T, err error) *protocol.StatusError {
	t.Helper()
	var se *protocol.StatusError
	if !errors.As(err, &se) {
		t.Fatalf("err = %v (%T), want *protocol.StatusError", err, err)
	}
	return se
}

// TestDemo1TwoIndependentClients is the G2 Demo 1 flow: two separate clients
// publish and consume over TCP.
func TestDemo1TwoIndependentClients(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)

	t.Logf("Demo 1: broker listening on %s", addr)
	producer := dialSDK(t, addr, "demo-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "demo-consumer", client.RoleConsumer)
	t.Logf("Demo 1: producer and consumer connected (broker=%d version=%s)", producer.Info().BrokerID, producer.Info().ServerVersion)
	info := producer.Info()
	if info.BrokerID != 1 || info.ServerVersion == "" || info.MaxMessageSize != 1048576 || info.SessionTimeoutMs != 30000 {
		t.Fatalf("unexpected broker info: %+v", info)
	}
	if info.MaxFrameSize != uint32(protocol.MaxFrameSize(1048576)) {
		t.Fatalf("MaxFrameSize = %d, want %d", info.MaxFrameSize, protocol.MaxFrameSize(1048576))
	}
	if _, err := producer.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if ms, err := producer.Heartbeat(ctx); err != nil || ms <= 0 {
		t.Fatalf("Heartbeat = %d, err = %v", ms, err)
	}

	ts := time.UnixMilli(1700000000123).UTC()
	inputs := []client.Message{
		{
			MessageID: []byte("id-0"),
			Key:       []byte("k0"),
			Value:     []byte("hello-gomq"),
			Headers:   []client.Header{{Key: "trace", Value: []byte("t-1")}, {Key: "source", Value: []byte("demo")}},
			Timestamp: ts,
		},
		{Value: []byte("second")},
		{Key: []byte("k2"), Value: []byte{}},
	}
	for i, in := range inputs {
		res, err := producer.Publish(ctx, "orders", 0, in)
		if err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
		if res.Partition != 0 || res.Offset != uint64(i) {
			t.Fatalf("Publish %d result = %+v", i, res)
		}
		if res.Timestamp.IsZero() {
			t.Fatalf("Publish %d timestamp is zero", i)
		}
		if i == 0 && !res.Timestamp.Equal(ts) {
			t.Fatalf("Publish 0 timestamp = %v, want %v", res.Timestamp, ts)
		}
		t.Logf("Demo 1: published message %d -> partition=%d offset=%d", i, res.Partition, res.Offset)
	}

	first, err := consumer.Fetch(ctx, "demo-group", "orders", 0, 2, 0)
	if err != nil {
		t.Fatalf("Fetch 1: %v", err)
	}
	if first.CommittedOffset != 0 || first.HighWatermark != 3 || len(first.Messages) != 2 {
		t.Fatalf("first fetch = committed %d hw %d len %d, want 0/3/2", first.CommittedOffset, first.HighWatermark, len(first.Messages))
	}
	t.Logf("Demo 1: fetch 1 -> committed=%d high_watermark=%d messages=%d", first.CommittedOffset, first.HighWatermark, len(first.Messages))
	m0 := first.Messages[0]
	if m0.Offset != 0 || string(m0.MessageID) != "id-0" || string(m0.Key) != "k0" || string(m0.Value) != "hello-gomq" {
		t.Fatalf("m0 = %+v", m0)
	}
	if !m0.Timestamp.Equal(ts) {
		t.Fatalf("m0 timestamp = %v, want %v", m0.Timestamp, ts)
	}
	if len(m0.Headers) != 2 || m0.Headers[0].Key != "source" || string(m0.Headers[0].Value) != "demo" ||
		m0.Headers[1].Key != "trace" || string(m0.Headers[1].Value) != "t-1" {
		t.Fatalf("m0 headers = %+v", m0.Headers)
	}
	m1 := first.Messages[1]
	if m1.Offset != 1 || string(m1.Value) != "second" || m1.Attempt != 0 || m1.Timestamp.IsZero() {
		t.Fatalf("m1 = %+v", m1)
	}

	second, err := consumer.Fetch(ctx, "demo-group", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("Fetch 2: %v", err)
	}
	if second.CommittedOffset != 0 || second.HighWatermark != 3 || len(second.Messages) != 1 || second.Messages[0].Offset != 2 {
		t.Fatalf("second fetch = %+v", second)
	}
	if len(second.Messages[0].Value) != 0 {
		t.Fatalf("m2 value = %q, want empty", second.Messages[0].Value)
	}

	third, err := consumer.Fetch(ctx, "demo-group", "orders", 0, 10, 0)
	if err != nil {
		t.Fatalf("Fetch 3: %v", err)
	}
	if len(third.Messages) != 0 || third.CommittedOffset != 0 || third.HighWatermark != 3 {
		t.Fatalf("third fetch = %+v, want empty with committed 0 until ACK", third)
	}

	committed, err := consumer.Ack(ctx, "demo-group", "orders", 0, []uint64{0, 1, 2})
	if err != nil || committed != 3 {
		t.Fatalf("Ack = %d, err = %v", committed, err)
	}
	committed, err = consumer.Ack(ctx, "demo-group", "orders", 0, []uint64{0})
	if err != nil || committed != 3 {
		t.Fatalf("idempotent Ack = %d, err = %v", committed, err)
	}
	t.Logf("Demo 1: acked offsets 0..2 -> committed=%d", committed)
	se := statusError(t, func() error {
		_, err := consumer.Ack(ctx, "demo-group", "orders", 0, []uint64{3})
		return err
	}())
	if se.Status != protocol.StatusInvalidAckOffset {
		t.Fatalf("Ack status = %s, want INVALID_ACK_OFFSET", se.Status)
	}
}

func TestBatchPublishMixedResults(t *testing.T) {
	const maxMessageSize = 1024
	_, _, addr := newTestServer(t, 3, func(cfg *config.Config) {
		cfg.Broker.MaxMessageSize = maxMessageSize
	})
	ctx := sdkContext(t, 5*time.Second)
	raw := dialRaw(t, addr)
	info := connectRaw(t, raw, "batch-producer")
	if info.MaxMessageSize != maxMessageSize || info.MaxFrameSize != maxMessageSize+65536 {
		t.Fatalf("connect info = %+v", info)
	}

	headers48 := make([]protocol.Header, 48)
	for i := range headers48 {
		headers48[i] = protocol.Header{Key: fmt.Sprintf("h%d", i), Value: []byte("v")}
	}
	headers49 := make([]protocol.Header, 49)
	for i := range headers49 {
		headers49[i] = protocol.Header{Key: fmt.Sprintf("h%d", i), Value: []byte("v")}
	}
	bigValue := bytes.Repeat([]byte("a"), maxMessageSize)
	tooBigNoHeaders := bytes.Repeat([]byte("b"), maxMessageSize+1)
	tooBigWithHeader := bytes.Repeat([]byte("c"), maxMessageSize-8) // 1016 + header (6+1+4=11) > 1024
	key := []byte("abc")
	h := fnv.New32a()
	_, _ = h.Write(key)
	routedPartition := int32(h.Sum32() % 3)
	specifiedTS := int64(1700000000123)

	records := []protocol.PublishRecord{
		// 0: OK
		{Topic: "orders", Partition: 2, MessageID: []byte("m0"), Value: []byte("rec0"), Headers: []protocol.Header{{Key: "h", Value: []byte("1")}}},
		// 1: TOPIC_NOT_FOUND
		{Topic: "missing", Partition: 0, Value: []byte("rec1")},
		// 2: INVALID_PARTITION
		{Topic: "orders", Partition: 99, Value: []byte("rec2")},
		// 3: MESSAGE_TOO_LARGE
		{Topic: "orders", Partition: 0, Value: tooBigNoHeaders},
		// 4: OK, routed by key
		{Topic: "orders", Partition: -1, Key: key, Value: []byte("rec4")},
		// 5: INVALID_REQUEST (reserved header prefix)
		{Topic: "orders", Partition: 0, Value: []byte("rec5"), Headers: []protocol.Header{{Key: "gomq-x", Value: []byte("v")}}},
		// 6: INVALID_REQUEST (49 user headers)
		{Topic: "orders", Partition: 0, Value: []byte("rec6"), Headers: headers49},
		// 7: INVALID_REQUEST (message id too long)
		{Topic: "orders", Partition: 0, MessageID: bytes.Repeat([]byte("i"), 257), Value: []byte("rec7")},
		// 8: OK, broker preserves timestamp
		{Topic: "orders", Partition: 0, Value: []byte("rec8"), Timestamp: specifiedTS},
		// 9: INVALID_PARTITION
		{Topic: "orders", Partition: -2, Value: []byte("rec9")},
		// 10: OK, exact max_message_size boundary (1024)
		{Topic: "orders", Partition: 1, Value: bigValue},
		// 11: MESSAGE_TOO_LARGE (headers count toward size)
		{Topic: "orders", Partition: 0, Value: tooBigWithHeader, Headers: []protocol.Header{{Key: "h", Value: []byte("1234")}}},
		// 12: INVALID_TOPIC
		{Topic: "bad topic", Partition: 0, Value: []byte("rec12")},
		// 13: OK, 48 user headers accepted
		{Topic: "orders", Partition: 0, Value: []byte("rec13"), Headers: headers48},
	}
	req := protocol.PublishRequest{Records: records}
	body, err := protocol.EncodePublishRequest(req)
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	writeFrame(t, raw, reqFrame(protocol.CmdPublish, 7, body))
	resp := readFrame(t, raw)
	if resp.Command != protocol.CmdPublish || resp.RequestID != 7 || resp.Type != protocol.FrameTypeResponse {
		t.Fatalf("unexpected response header: %+v", resp)
	}
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusOK {
		t.Fatalf("PUBLISH envelope status = %s: %s", env.Status, env.Message)
	}
	presp, err := protocol.DecodePublishResponse(env.Payload)
	if err != nil {
		t.Fatalf("DecodePublishResponse: %v", err)
	}
	if len(presp.Results) != len(records) {
		t.Fatalf("results = %d, want %d", len(presp.Results), len(records))
	}
	wantStatuses := []protocol.Status{
		protocol.StatusOK,
		protocol.StatusTopicNotFound,
		protocol.StatusInvalidPartition,
		protocol.StatusMessageTooLarge,
		protocol.StatusOK,
		protocol.StatusInvalidRequest,
		protocol.StatusInvalidRequest,
		protocol.StatusInvalidRequest,
		protocol.StatusOK,
		protocol.StatusInvalidPartition,
		protocol.StatusOK,
		protocol.StatusMessageTooLarge,
		protocol.StatusInvalidTopic,
		protocol.StatusOK,
	}
	for i, want := range wantStatuses {
		if presp.Results[i].Status != want {
			t.Errorf("record %d status = %s, want %s", i, presp.Results[i].Status, want)
		}
	}

	// Verify successful records: offsets are contiguous per partition and
	// timestamps/partitions match expectations.
	okIndexes := []int{0, 4, 8, 10, 13}
	expectedOffsets := map[int32]uint64{}
	expectedPos := map[int]protocol.PublishResult{}
	for _, idx := range okIndexes {
		res := presp.Results[idx]
		part := records[idx].Partition
		if idx == 4 {
			part = routedPartition
		}
		wantOff := expectedOffsets[part]
		expectedOffsets[part]++
		if res.Partition != part || res.Offset != wantOff {
			t.Errorf("record %d result = partition %d offset %d, want partition %d offset %d", idx, res.Partition, res.Offset, part, wantOff)
		}
		if res.Timestamp <= 0 {
			t.Errorf("record %d timestamp = %d, want positive", idx, res.Timestamp)
		}
		if idx == 8 && res.Timestamp != specifiedTS {
			t.Errorf("record 8 timestamp = %d, want %d", res.Timestamp, specifiedTS)
		}
		expectedPos[idx] = res
	}

	// Fetch every partition and match stored messages by (partition, offset).
	consumer := dialSDK(t, addr, "verify-consumer", client.RoleConsumer)
	stored := map[string]client.FetchMessage{}
	for p := int32(0); p < 3; p++ {
		res, err := consumer.Fetch(ctx, "verify", "orders", p, 100, 0)
		if err != nil {
			t.Fatalf("Fetch partition %d: %v", p, err)
		}
		for _, m := range res.Messages {
			key := fmt.Sprintf("%d/%d", p, m.Offset)
			stored[key] = m
		}
	}
	if len(stored) != len(okIndexes) {
		t.Fatalf("stored messages = %d, want %d", len(stored), len(okIndexes))
	}
	for _, idx := range okIndexes {
		pos := expectedPos[idx]
		m, ok := stored[fmt.Sprintf("%d/%d", pos.Partition, pos.Offset)]
		if !ok {
			t.Errorf("record %d not found at partition %d offset %d", idx, pos.Partition, pos.Offset)
			continue
		}
		if !bytes.Equal(m.Value, records[idx].Value) {
			t.Errorf("record %d value mismatch: len %d vs %d", idx, len(m.Value), len(records[idx].Value))
		}
		if !bytes.Equal(m.MessageID, records[idx].MessageID) {
			t.Errorf("record %d message id mismatch", idx)
		}
		if m.Timestamp.IsZero() || m.Timestamp.UnixMilli() <= 0 {
			t.Errorf("record %d stored timestamp invalid: %v", idx, m.Timestamp)
		}
		if idx == 8 && m.Timestamp.UnixMilli() != specifiedTS {
			t.Errorf("record 8 stored timestamp = %d, want %d", m.Timestamp.UnixMilli(), specifiedTS)
		}
		wantHeaders := make(map[string][]byte, len(records[idx].Headers))
		for _, hd := range records[idx].Headers {
			wantHeaders[hd.Key] = hd.Value
		}
		gotHeaders := make(map[string][]byte, len(m.Headers))
		for _, hd := range m.Headers {
			gotHeaders[hd.Key] = hd.Value
		}
		if len(gotHeaders) != len(wantHeaders) {
			t.Errorf("record %d headers = %d, want %d", idx, len(gotHeaders), len(wantHeaders))
			continue
		}
		for k, wantVal := range wantHeaders {
			gotVal, ok := gotHeaders[k]
			if !ok || !bytes.Equal(gotVal, wantVal) {
				t.Errorf("record %d header %q = %q, want %q", idx, k, gotVal, wantVal)
				break
			}
		}
	}
}

func TestPublishDuplicateHeadersRejected(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)
	raw := dialRaw(t, addr)
	connectRaw(t, raw, "dup-headers")

	// EncodePublishRequest does not reject duplicate keys; the server decoder must.
	body, err := protocol.EncodePublishRequest(protocol.PublishRequest{Records: []protocol.PublishRecord{{
		Topic: "orders", Partition: 0, Value: []byte("x"),
		Headers: []protocol.Header{{Key: "dup", Value: []byte("1")}, {Key: "dup", Value: []byte("2")}},
	}}})
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	writeFrame(t, raw, reqFrame(protocol.CmdPublish, 2, body))
	resp := readFrame(t, raw)
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusInvalidRequest {
		t.Fatalf("duplicate header status = %s, want INVALID_REQUEST", env.Status)
	}

	// Connection stays usable after a body decode error.
	writeFrame(t, raw, reqFrame(protocol.CmdPing, 3, nil))
	pingResp := readFrame(t, raw)
	if pingResp.Command != protocol.CmdPing || envelopeOf(t, pingResp).Status != protocol.StatusOK {
		t.Fatalf("ping after error = %+v", pingResp)
	}
}

func TestHandshakeAndCommandState(t *testing.T) {
	_, _, addr := newTestServer(t, 2, nil)
	raw := dialRaw(t, addr)

	// PING is allowed before CONNECT.
	writeFrame(t, raw, reqFrame(protocol.CmdPing, 10, nil))
	resp := readFrame(t, raw)
	if resp.Type != protocol.FrameTypeResponse || resp.Command != protocol.CmdPing || resp.RequestID != 10 {
		t.Fatalf("PING before CONNECT header = %+v", resp)
	}
	if env := envelopeOf(t, resp); env.Status != protocol.StatusOK {
		t.Fatalf("PING before CONNECT status = %s", env.Status)
	}

	// Data commands require CONNECT.
	for _, tc := range []struct {
		cmd protocol.Command
		id  uint32
	}{
		{protocol.CmdPublish, 11},
		{protocol.CmdFetch, 12},
		{protocol.CmdAck, 13},
		{protocol.CmdNack, 14},
		{protocol.CmdHeartbeat, 15},
	} {
		writeFrame(t, raw, reqFrame(tc.cmd, tc.id, nil))
		r := readFrame(t, raw)
		if r.Command != tc.cmd || r.RequestID != tc.id {
			t.Fatalf("%s response header = %+v", tc.cmd, r)
		}
		if env := envelopeOf(t, r); env.Status != protocol.StatusNotConnected {
			t.Fatalf("%s before CONNECT status = %s, want NOT_CONNECTED", tc.cmd, env.Status)
		}
	}

	// Unknown command before CONNECT returns an ERROR frame.
	writeFrame(t, raw, reqFrame(protocol.Command(0x7777), 16, nil))
	r := readFrame(t, raw)
	if r.Type != protocol.FrameTypeResponse || r.Command != protocol.CmdError || r.RequestID != 16 {
		t.Fatalf("unknown command response = %+v", r)
	}
	if env := envelopeOf(t, r); env.Status != protocol.StatusUnknownCommand {
		t.Fatalf("unknown command status = %s, want UNKNOWN_COMMAND", env.Status)
	}

	// Invalid CONNECT variants do not establish a session.
	longID := strings.Repeat("a", 129)
	connectCases := []struct {
		name string
		body []byte
	}{
		{"invalid role", mustConnectBody(t, protocol.ConnectRequest{ClientID: "x", Role: 9})},
		{"empty client id", mustConnectBody(t, protocol.ConnectRequest{ClientID: "", Role: protocol.RoleBoth})},
		{"client id too long", mustConnectBody(t, protocol.ConnectRequest{ClientID: longID, Role: protocol.RoleBoth})},
		{"trailing bytes", append(mustConnectBody(t, protocol.ConnectRequest{ClientID: "x", Role: protocol.RoleBoth}), 0)},
	}
	for i, tc := range connectCases {
		id := uint32(20 + i)
		writeFrame(t, raw, reqFrame(protocol.CmdConnect, id, tc.body))
		r := readFrame(t, raw)
		if r.Command != protocol.CmdConnect || r.RequestID != id {
			t.Fatalf("%s response header = %+v", tc.name, r)
		}
		if env := envelopeOf(t, r); env.Status != protocol.StatusInvalidRequest {
			t.Fatalf("%s status = %s, want INVALID_REQUEST", tc.name, env.Status)
		}
	}

	// Valid CONNECT.
	info := connectRaw(t, raw, "state-client")
	if info.BrokerID != 1 || info.ServerVersion == "" || info.SessionTimeoutMs != 30000 ||
		info.VisibilityTimeoutMs != 30000 || info.MaxMessageSize != 1048576 || info.MaxFrameSize != 1114112 {
		t.Fatalf("CONNECT info = %+v", info)
	}

	// Second CONNECT is rejected but keeps the connection.
	writeFrame(t, raw, reqFrame(protocol.CmdConnect, 30, mustConnectBody(t, protocol.ConnectRequest{ClientID: "other", Role: protocol.RoleProducer})))
	r = readFrame(t, raw)
	if r.RequestID != 30 || r.Command != protocol.CmdConnect {
		t.Fatalf("second CONNECT response header = %+v", r)
	}
	if env := envelopeOf(t, r); env.Status != protocol.StatusAlreadyConnected {
		t.Fatalf("second CONNECT status = %s, want ALREADY_CONNECTED", env.Status)
	}

	// Malformed PUBLISH body keeps the connection alive.
	writeFrame(t, raw, reqFrame(protocol.CmdPublish, 31, []byte{0, 1, 2}))
	r = readFrame(t, raw)
	if r.Command != protocol.CmdPublish || r.RequestID != 31 {
		t.Fatalf("malformed PUBLISH response header = %+v", r)
	}
	if env := envelopeOf(t, r); env.Status != protocol.StatusInvalidRequest {
		t.Fatalf("malformed PUBLISH status = %s, want INVALID_REQUEST", env.Status)
	}

	// FETCH validation errors.
	checkFetchStatus := func(name, group, topic string, partition int32, want protocol.Status) {
		t.Helper()
		body, err := protocol.EncodeFetchRequest(protocol.FetchRequest{Group: group, Topic: topic, Partition: partition, MaxCount: 1})
		if err != nil {
			t.Fatalf("%s EncodeFetchRequest: %v", name, err)
		}
		writeFrame(t, raw, reqFrame(protocol.CmdFetch, 40, body))
		r := readFrame(t, raw)
		if env := envelopeOf(t, r); env.Status != want {
			t.Fatalf("%s status = %s, want %s (%s)", name, env.Status, want, env.Message)
		}
	}
	checkFetchStatus("invalid group", "bad group!", "orders", 0, protocol.StatusInvalidRequest)
	checkFetchStatus("invalid topic", "g", "bad topic", 0, protocol.StatusInvalidTopic)
	checkFetchStatus("missing topic", "g", "missing", 0, protocol.StatusTopicNotFound)
	checkFetchStatus("invalid partition", "g", "orders", 99, protocol.StatusInvalidPartition)

	// ACK validation: zero offsets is malformed; a session that never claimed
	// partition ownership cannot ACK.
	zeroAck := protocol.NewWriter()
	zeroAck.WriteString("g")
	zeroAck.WriteString("orders")
	zeroAck.WriteI32(0)
	zeroAck.WriteU32(0)
	writeFrame(t, raw, reqFrame(protocol.CmdAck, 41, zeroAck.Bytes()))
	r = readFrame(t, raw)
	if env := envelopeOf(t, r); env.Status != protocol.StatusInvalidRequest {
		t.Fatalf("zero-offset ACK status = %s, want INVALID_REQUEST", env.Status)
	}
	ackBody, _ := protocol.EncodeAckRequest(protocol.AckRequest{Group: "g", Topic: "orders", Partition: 0, Offsets: []uint64{0}})
	writeFrame(t, raw, reqFrame(protocol.CmdAck, 42, ackBody))
	r = readFrame(t, raw)
	if env := envelopeOf(t, r); env.Status != protocol.StatusNotPartitionOwner {
		t.Fatalf("ACK without ownership status = %s, want NOT_PARTITION_OWNER", env.Status)
	}

	// NACK requires partition ownership (S6); an error message over 512 bytes is
	// rejected before reaching the broker.
	nackBody, _ := protocol.EncodeNackRequest(protocol.NackRequest{Group: "g", Topic: "orders", Partition: 0, Offset: 0, ErrorMessage: "fail"})
	writeFrame(t, raw, reqFrame(protocol.CmdNack, 43, nackBody))
	r = readFrame(t, raw)
	if env := envelopeOf(t, r); env.Status != protocol.StatusNotPartitionOwner {
		t.Fatalf("NACK without ownership status = %s, want NOT_PARTITION_OWNER", env.Status)
	}
	longNackBody, _ := protocol.EncodeNackRequest(protocol.NackRequest{Group: "g", Topic: "orders", Partition: 0, Offset: 0, ErrorMessage: strings.Repeat("e", protocol.MaxNackErrorLen+1)})
	writeFrame(t, raw, reqFrame(protocol.CmdNack, 431, longNackBody))
	r = readFrame(t, raw)
	if env := envelopeOf(t, r); env.Status != protocol.StatusInvalidRequest {
		t.Fatalf("oversized NACK error status = %s, want INVALID_REQUEST", env.Status)
	}

	// Client-sent ERROR command is rejected with INVALID_REQUEST.
	writeFrame(t, raw, reqFrame(protocol.CmdError, 44, nil))
	r = readFrame(t, raw)
	if r.Command != protocol.CmdError || r.RequestID != 44 {
		t.Fatalf("client ERROR response header = %+v", r)
	}
	if env := envelopeOf(t, r); env.Status != protocol.StatusInvalidRequest {
		t.Fatalf("client ERROR status = %s, want INVALID_REQUEST", env.Status)
	}

	// Unknown command after CONNECT returns ERROR frame, connection stays usable.
	writeFrame(t, raw, reqFrame(protocol.Command(0x7777), 45, nil))
	r = readFrame(t, raw)
	if r.Command != protocol.CmdError || r.RequestID != 45 {
		t.Fatalf("unknown command after CONNECT = %+v", r)
	}
	if env := envelopeOf(t, r); env.Status != protocol.StatusUnknownCommand {
		t.Fatalf("unknown command status = %s", env.Status)
	}

	// HEARTBEAT works and reports a current server time.
	writeFrame(t, raw, reqFrame(protocol.CmdHeartbeat, 46, nil))
	r = readFrame(t, raw)
	if r.Command != protocol.CmdHeartbeat || r.RequestID != 46 {
		t.Fatalf("HEARTBEAT response header = %+v", r)
	}
	env := envelopeOf(t, r)
	if env.Status != protocol.StatusOK {
		t.Fatalf("HEARTBEAT status = %s", env.Status)
	}
	hb, err := protocol.DecodeHeartbeatResponse(env.Payload)
	if err != nil {
		t.Fatalf("DecodeHeartbeatResponse: %v", err)
	}
	if diff := time.Now().UnixMilli() - hb.ServerTimeMs; diff < -5000 || diff > 5000 {
		t.Fatalf("server time skewed: %d ms", diff)
	}

	// Final PING confirms the connection survived every error path.
	writeFrame(t, raw, reqFrame(protocol.CmdPing, 47, nil))
	r = readFrame(t, raw)
	if r.RequestID != 47 || envelopeOf(t, r).Status != protocol.StatusOK {
		t.Fatalf("final PING = %+v", r)
	}
}

func mustConnectBody(t *testing.T, req protocol.ConnectRequest) []byte {
	t.Helper()
	b, err := protocol.EncodeConnectRequest(req)
	if err != nil {
		t.Fatalf("EncodeConnectRequest: %v", err)
	}
	return b
}

func TestFencingSameClientID(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)

	conn1 := dialRaw(t, addr)
	connectRaw(t, conn1, "dup-client")
	waitFor(t, time.Second, "session registered", func() bool { return srv.ActiveSessions() == 1 })

	conn2 := dialRaw(t, addr)
	connectRaw(t, conn2, "dup-client")
	if got := srv.ActiveSessions(); got != 1 {
		t.Fatalf("ActiveSessions = %d, want 1", got)
	}

	// The old connection must be closed by fencing.
	_ = conn1.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := protocol.ReadFrame(conn1, 8<<20); err == nil {
		t.Fatal("old fenced connection was not closed")
	}

	// The new connection works.
	writeFrame(t, conn2, reqFrame(protocol.CmdPing, 99, nil))
	resp := readFrame(t, conn2)
	if resp.RequestID != 99 || envelopeOf(t, resp).Status != protocol.StatusOK {
		t.Fatalf("new connection PING = %+v", resp)
	}

	_ = conn2.Close()
	waitFor(t, 2*time.Second, "session and connections cleared", func() bool {
		return srv.ActiveSessions() == 0 && srv.ActiveConnections() == 0
	})
}

func rawHeader(magic string, version, frameType uint8, cmd protocol.Command, flags uint16, requestID, bodyLen uint32) []byte {
	hdr := make([]byte, protocol.HeaderSize)
	copy(hdr[0:4], magic)
	hdr[4] = version
	hdr[5] = frameType
	binary.BigEndian.PutUint16(hdr[6:8], uint16(cmd))
	binary.BigEndian.PutUint16(hdr[8:10], flags)
	binary.BigEndian.PutUint32(hdr[10:14], requestID)
	binary.BigEndian.PutUint32(hdr[14:18], bodyLen)
	return hdr
}

func readErrorAndClosed(t *testing.T, nc net.Conn, wantReqID uint32, wantStatus protocol.Status) {
	t.Helper()
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	f, err := protocol.ReadFrame(nc, 8<<20)
	if err != nil {
		t.Fatalf("reading ERROR frame: %v", err)
	}
	if f.Type != protocol.FrameTypeResponse || f.Command != protocol.CmdError {
		t.Fatalf("error frame header = %+v, want response/ERROR", f)
	}
	if f.RequestID != wantReqID {
		t.Fatalf("error frame request id = %d, want %d", f.RequestID, wantReqID)
	}
	env, err := protocol.DecodeEnvelope(f.Body)
	if err != nil {
		t.Fatalf("DecodeEnvelope(ERROR): %v", err)
	}
	if env.Status != wantStatus {
		t.Fatalf("error status = %s, want %s (%s)", env.Status, wantStatus, env.Message)
	}
	_ = nc.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := protocol.ReadFrame(nc, 8<<20); err == nil {
		t.Fatal("connection was not closed after protocol error")
	}
}

func TestMalformedFramesCloseConnectionWithoutCrashingBroker(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)

	t.Run("invalid magic", func(t *testing.T) {
		nc := dialRaw(t, addr)
		_, err := nc.Write(rawHeader("XXXX", protocol.Version, protocol.FrameTypeRequest, protocol.CmdPing, 0, 55, 0))
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 0, protocol.StatusInvalidFrame)
	})

	t.Run("unsupported version", func(t *testing.T) {
		nc := dialRaw(t, addr)
		_, err := nc.Write(rawHeader(protocol.Magic, 2, protocol.FrameTypeRequest, protocol.CmdPing, 0, 77, 0))
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 77, protocol.StatusUnsupportedVersion)
	})

	t.Run("invalid frame type", func(t *testing.T) {
		nc := dialRaw(t, addr)
		_, err := nc.Write(rawHeader(protocol.Magic, protocol.Version, 9, protocol.CmdPing, 0, 78, 0))
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 78, protocol.StatusInvalidFrame)
	})

	t.Run("crc mismatch", func(t *testing.T) {
		nc := dialRaw(t, addr)
		raw, err := protocol.Encode(reqFrame(protocol.CmdPing, 79, []byte("body")))
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		raw[len(raw)-1] ^= 0xff
		if _, err := nc.Write(raw); err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 79, protocol.StatusInvalidFrame)
	})

	t.Run("frame too large", func(t *testing.T) {
		nc := dialRaw(t, addr)
		bodyLen := uint32(2 << 20)
		if _, err := nc.Write(rawHeader(protocol.Magic, protocol.Version, protocol.FrameTypeRequest, protocol.CmdPublish, 0, 80, bodyLen)); err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 80, protocol.StatusFrameTooLarge)
	})

	t.Run("client sent response frame", func(t *testing.T) {
		nc := dialRaw(t, addr)
		f := &protocol.Frame{Version: protocol.Version, Type: protocol.FrameTypeResponse, Command: protocol.CmdPing, RequestID: 81}
		raw, err := protocol.Encode(f)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		if _, err := nc.Write(raw); err != nil {
			t.Fatalf("write: %v", err)
		}
		readErrorAndClosed(t, nc, 81, protocol.StatusInvalidFrame)
	})

	t.Run("truncated frame then close", func(t *testing.T) {
		nc, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		raw, _ := protocol.Encode(reqFrame(protocol.CmdPing, 82, nil))
		_, _ = nc.Write(raw[:7])
		_ = nc.Close()
	})

	// The broker/server still serves normal clients afterwards.
	ctx := sdkContext(t, 5*time.Second)
	c := dialSDK(t, addr, "after-malformed", client.RoleBoth)
	if _, err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after malformed frames: %v", err)
	}
	if _, err := c.Publish(ctx, "orders", 0, client.Message{Value: []byte("ok")}); err != nil {
		t.Fatalf("Publish after malformed frames: %v", err)
	}
}

func TestHalfPacketStickyFramesAndAbruptClose(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	nc := dialRaw(t, addr)

	// Split the CONNECT frame across writes: server must wait for the whole frame.
	connectBody := mustConnectBody(t, protocol.ConnectRequest{ClientID: "fragment-client", Role: protocol.RoleBoth, ClientInfo: "test"})
	raw, err := protocol.Encode(reqFrame(protocol.CmdConnect, 1, connectBody))
	if err != nil {
		t.Fatalf("Encode CONNECT: %v", err)
	}
	if _, err := nc.Write(raw[:7]); err != nil {
		t.Fatalf("write partial header: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if _, err := nc.Write(raw[7:]); err != nil {
		t.Fatalf("write rest of CONNECT: %v", err)
	}
	resp := readFrame(t, nc)
	if env := envelopeOf(t, resp); env.Status != protocol.StatusOK {
		t.Fatalf("CONNECT status = %s", env.Status)
	}

	// Split a PUBLISH frame in the middle of its body.
	pubBody, err := protocol.EncodePublishRequest(protocol.PublishRequest{Records: []protocol.PublishRecord{{
		Topic: "orders", Partition: 0, Key: []byte("split"), Value: []byte("fragmented-body"),
	}}})
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	pubRaw, _ := protocol.Encode(reqFrame(protocol.CmdPublish, 2, pubBody))
	cut := protocol.HeaderSize + 5
	if _, err := nc.Write(pubRaw[:cut]); err != nil {
		t.Fatalf("write partial publish: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if _, err := nc.Write(pubRaw[cut:]); err != nil {
		t.Fatalf("write rest of publish: %v", err)
	}
	resp = readFrame(t, nc)
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusOK {
		t.Fatalf("PUBLISH status = %s", env.Status)
	}
	presp, err := protocol.DecodePublishResponse(env.Payload)
	if err != nil || len(presp.Results) != 1 || presp.Results[0].Status != protocol.StatusOK {
		t.Fatalf("PUBLISH response = %+v, err = %v", presp, err)
	}

	// Sticky packets: several frames in one write must be processed in order.
	var sticky []byte
	ids := []uint32{100, 101, 102}
	for _, id := range ids {
		raw, err := protocol.Encode(reqFrame(protocol.CmdPing, id, nil))
		if err != nil {
			t.Fatalf("Encode PING: %v", err)
		}
		sticky = append(sticky, raw...)
	}
	// Add a HEARTBEAT frame after the PINGs in the same write.
	hbRaw, _ := protocol.Encode(reqFrame(protocol.CmdHeartbeat, 103, nil))
	sticky = append(sticky, hbRaw...)
	if _, err := nc.Write(sticky); err != nil {
		t.Fatalf("write sticky frames: %v", err)
	}
	for _, id := range ids {
		r := readFrame(t, nc)
		if r.RequestID != id || r.Command != protocol.CmdPing || envelopeOf(t, r).Status != protocol.StatusOK {
			t.Fatalf("sticky PING response = %+v, want id %d", r, id)
		}
	}
	r := readFrame(t, nc)
	if r.RequestID != 103 || r.Command != protocol.CmdHeartbeat || envelopeOf(t, r).Status != protocol.StatusOK {
		t.Fatalf("sticky HEARTBEAT response = %+v", r)
	}

	// Abrupt close in the middle of a frame must not disturb the server.
	abrupt, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial abrupt: %v", err)
	}
	_, _ = abrupt.Write(sticky[:10])
	_ = abrupt.Close()

	// Existing connection keeps working.
	writeFrame(t, nc, reqFrame(protocol.CmdPing, 104, nil))
	r = readFrame(t, nc)
	if r.RequestID != 104 || envelopeOf(t, r).Status != protocol.StatusOK {
		t.Fatalf("PING after abrupt close = %+v", r)
	}

	// And a brand-new SDK client can still fetch the split PUBLISH message.
	consumer := dialSDK(t, addr, "fragment-consumer", client.RoleConsumer)
	res, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0)
	if err != nil || len(res.Messages) != 1 || string(res.Messages[0].Value) != "fragmented-body" {
		t.Fatalf("fetch fragmented publish = %+v, err = %v", res, err)
	}
	_ = consumer.Close()

	_ = nc.Close()
	waitFor(t, 2*time.Second, "connections cleared", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})
}

func TestIdleTimeoutClosesConnection(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Consumer.SessionTimeout = config.Duration(150 * time.Millisecond)
	})
	c := dialSDK(t, addr, "idle-client", client.RoleBoth)
	time.Sleep(350 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.Ping(ctx); err == nil {
		t.Fatal("Ping after idle timeout succeeded, want error")
	}
	waitFor(t, 2*time.Second, "idle connection closed", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})
}

func TestMaxConnectionsLimit(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Broker.MaxConnections = 2
	})
	conn1 := dialRaw(t, addr)
	connectRaw(t, conn1, "max-1")
	conn2 := dialRaw(t, addr)
	connectRaw(t, conn2, "max-2")
	if got := srv.ActiveConnections(); got != 2 {
		t.Fatalf("ActiveConnections = %d, want 2", got)
	}

	conn3 := dialRaw(t, addr)
	_ = conn3.SetDeadline(time.Now().Add(time.Second))
	body := mustConnectBody(t, protocol.ConnectRequest{ClientID: "max-3", Role: protocol.RoleBoth})
	err := protocol.WriteFrame(conn3, reqFrame(protocol.CmdConnect, 1, body))
	if err == nil {
		_, err = protocol.ReadFrame(conn3, 8<<20)
	}
	if err == nil {
		t.Fatal("third connection was served beyond max_connections")
	}
	if got := srv.ActiveConnections(); got != 2 {
		t.Fatalf("ActiveConnections after rejected dial = %d, want 2", got)
	}

	_ = conn1.Close()
	waitFor(t, 2*time.Second, "one connection freed", func() bool { return srv.ActiveConnections() == 1 })

	conn4 := dialRaw(t, addr)
	connectRaw(t, conn4, "max-4")
	if got := srv.ActiveConnections(); got != 2 {
		t.Fatalf("ActiveConnections after reconnect = %d, want 2", got)
	}
}

func TestLongPollNetwork(t *testing.T) {
	_, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "lp-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "lp-consumer", client.RoleConsumer)

	start := time.Now()
	empty, err := consumer.Fetch(ctx, "lp-group", "orders", 0, 10, 120*time.Millisecond)
	if err != nil {
		t.Fatalf("empty long-poll Fetch: %v", err)
	}
	if len(empty.Messages) != 0 || empty.CommittedOffset != 0 || empty.HighWatermark != 0 {
		t.Fatalf("empty fetch = %+v", empty)
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("long poll returned too early: %v", elapsed)
	}

	type fetchResult struct {
		res *client.FetchResult
		err error
	}
	done := make(chan fetchResult, 1)
	go func() {
		res, err := consumer.Fetch(ctx, "lp-group", "orders", 0, 10, 2*time.Second)
		done <- fetchResult{res, err}
	}()
	time.Sleep(60 * time.Millisecond)
	if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("wake-up")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("waiting Fetch: %v", r.err)
		}
		if len(r.res.Messages) != 1 || string(r.res.Messages[0].Value) != "wake-up" {
			t.Fatalf("waiting fetch = %+v", r.res)
		}
		if r.res.CommittedOffset != 0 || r.res.HighWatermark != 1 {
			t.Fatalf("waiting fetch offsets = %+v, want committed 0 hw 1 before ACK", r.res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poll Fetch did not wake after publish")
	}
}

func TestFetchResponseRespectsFrameSizeBudget(t *testing.T) {
	const maxMessageSize = 1024
	_, _, addr := newTestServer(t, 1, func(cfg *config.Config) {
		cfg.Broker.MaxMessageSize = maxMessageSize
	})
	ctx := sdkContext(t, 15*time.Second)
	producer := dialSDK(t, addr, "budget-producer", client.RoleProducer)
	payload := bytes.Repeat([]byte("z"), 900)
	const total = 100
	for i := 0; i < total; i++ {
		if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: payload}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	consumer := dialSDK(t, addr, "budget-consumer", client.RoleConsumer)
	var seen []uint64
	firstLen := -1
	for fetched := 0; fetched < total; {
		res, err := consumer.Fetch(ctx, "budget-group", "orders", 0, 1000, 0)
		if err != nil {
			t.Fatalf("Fetch after %d: %v", fetched, err)
		}
		if firstLen < 0 {
			firstLen = len(res.Messages)
		}
		if len(res.Messages) == 0 {
			t.Fatalf("Fetch made no progress at %d", fetched)
		}
		if len(res.Messages) > total {
			t.Fatalf("Fetch returned %d > %d messages", len(res.Messages), total)
		}
		for _, m := range res.Messages {
			if !bytes.Equal(m.Value, payload) {
				t.Fatalf("payload mismatch at offset %d", m.Offset)
			}
			seen = append(seen, m.Offset)
		}
		fetched += len(res.Messages)
	}
	if firstLen >= total {
		t.Fatalf("first Fetch returned all %d messages; frame budget was not applied", firstLen)
	}
	if len(seen) != total {
		t.Fatalf("fetched %d messages, want %d", len(seen), total)
	}
	for i, off := range seen {
		if off != uint64(i) {
			t.Fatalf("seen[%d] = offset %d, want %d", i, off, i)
		}
	}

	// Raw FETCH with an explicit MaxBytes soft limit.
	raw := dialRaw(t, addr)
	connectRaw(t, raw, "raw-fetch")
	fetchBody, _ := protocol.EncodeFetchRequest(protocol.FetchRequest{
		Group: "raw-group", Topic: "orders", Partition: 0, MaxCount: 100, MaxBytes: 2000, WaitTimeoutMs: 0,
	})
	writeFrame(t, raw, reqFrame(protocol.CmdFetch, 5, fetchBody))
	resp := readFrame(t, raw)
	// Response must fit within the negotiated frame limit.
	if gotLen := protocol.HeaderSize + len(resp.Body) + protocol.CRCSize; gotLen > maxMessageSize+65536 {
		t.Fatalf("FETCH frame length %d exceeds max %d", gotLen, maxMessageSize+65536)
	}
	env := envelopeOf(t, resp)
	if env.Status != protocol.StatusOK {
		t.Fatalf("FETCH status = %s", env.Status)
	}
	fresp, err := protocol.DecodeFetchResponse(env.Payload)
	if err != nil {
		t.Fatalf("DecodeFetchResponse: %v", err)
	}
	// Footprint per message is 64+900=964: 2 messages (1928) fit in 2000, 3 do not.
	if len(fresp.Messages) != 2 {
		t.Fatalf("raw FETCH with MaxBytes=2000 returned %d messages, want 2", len(fresp.Messages))
	}
}

func TestShutdownWhileLongPoll(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	consumer := dialSDK(t, addr, "shutdown-consumer", client.RoleConsumer)

	errCh := make(chan error, 1)
	go func() {
		_, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 5*time.Second)
		errCh <- err
	}()
	time.Sleep(80 * time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := srv.Shutdown(stopCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Shutdown with in-flight long poll took %v", elapsed)
	}
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("in-flight Fetch succeeded after server shutdown, want error")
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight Fetch did not return after Shutdown")
	}
	if srv.ActiveConnections() != 0 || srv.ActiveSessions() != 0 {
		t.Fatalf("after Shutdown: connections=%d sessions=%d", srv.ActiveConnections(), srv.ActiveSessions())
	}
	if err := srv.Shutdown(stopCtx); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestConcurrent50Clients(t *testing.T) {
	srv, _, addr := newTestServer(t, 1, nil)
	const clients = 50
	type clientResult struct {
		id     int
		o1, o2 uint64
		err    error
	}
	results := make(chan clientResult, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			res := clientResult{id: id}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, err := client.Dial(ctx, addr, client.Options{
				ClientID: fmt.Sprintf("concurrent-%d", id),
				Role:     client.RoleBoth,
			})
			if err != nil {
				res.err = err
				results <- res
				return
			}
			defer func() { _ = c.Close() }()
			if _, err := c.Ping(ctx); err != nil {
				res.err = err
				results <- res
				return
			}
			v1 := []byte(fmt.Sprintf("client-%d-msg-0", id))
			v2 := []byte(fmt.Sprintf("client-%d-msg-1", id))
			p1, err := c.Publish(ctx, "orders", 0, client.Message{Value: v1})
			if err != nil {
				res.err = err
				results <- res
				return
			}
			p2, err := c.Publish(ctx, "orders", 0, client.Message{Value: v2})
			if err != nil {
				res.err = err
				results <- res
				return
			}
			res.o1, res.o2 = p1.Offset, p2.Offset
			fres, err := c.Fetch(ctx, fmt.Sprintf("group-%d", id), "orders", 0, 1000, 0)
			if err != nil {
				res.err = err
				results <- res
				return
			}
			found := 0
			for _, m := range fres.Messages {
				if m.Offset == p1.Offset || m.Offset == p2.Offset {
					found++
				}
			}
			if found != 2 {
				res.err = fmt.Errorf("client %d fetch saw %d of its own 2 messages", id, found)
			}
			results <- res
		}(i)
	}
	wg.Wait()
	close(results)

	offsets := make(map[uint64]string, clients*2)
	for r := range results {
		if r.err != nil {
			t.Fatalf("client %d: %v", r.id, r.err)
		}
		for _, off := range []uint64{r.o1, r.o2} {
			if prev, dup := offsets[off]; dup {
				t.Fatalf("offset %d assigned to both client %d and %s", off, r.id, prev)
			}
			offsets[off] = fmt.Sprintf("%d", r.id)
		}
	}
	if len(offsets) != clients*2 {
		t.Fatalf("distinct offsets = %d, want %d", len(offsets), clients*2)
	}
	for off := uint64(0); off < clients*2; off++ {
		if _, ok := offsets[off]; !ok {
			t.Fatalf("missing offset %d", off)
		}
	}

	// Verify final high watermark and all messages via a fresh consumer.
	ctx := sdkContext(t, 10*time.Second)
	consumer := dialSDK(t, addr, "concurrent-verifier", client.RoleConsumer)
	final, err := consumer.Fetch(ctx, "final-group", "orders", 0, 1000, 0)
	if err != nil {
		t.Fatalf("final Fetch: %v", err)
	}
	if final.HighWatermark != clients*2 || len(final.Messages) != clients*2 {
		t.Fatalf("final state: hw=%d len=%d, want %d", final.HighWatermark, len(final.Messages), clients*2)
	}
	for i, m := range final.Messages {
		if m.Offset != uint64(i) {
			t.Fatalf("final message[%d] offset = %d", i, m.Offset)
		}
	}
	_ = consumer.Close()
	waitFor(t, 3*time.Second, "all connections closed", func() bool {
		return srv.ActiveConnections() == 0 && srv.ActiveSessions() == 0
	})
}

func TestShutdownReturnsGoroutinesToBaseline(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	srv, b, addr := newTestServer(t, 1, nil)
	ctx := sdkContext(t, 5*time.Second)
	producer := dialSDK(t, addr, "baseline-producer", client.RoleProducer)
	consumer := dialSDK(t, addr, "baseline-consumer", client.RoleConsumer)
	if _, err := producer.Publish(ctx, "orders", 0, client.Message{Value: []byte("baseline")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := consumer.Fetch(ctx, "g", "orders", 0, 10, 0); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	_ = producer.Close()
	_ = consumer.Close()

	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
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
	waitFor(t, 2*time.Second, "goroutines to return to baseline", func() bool {
		final = runtime.NumGoroutine()
		return final <= baseline+2
	})
	t.Logf("goroutines baseline=%d final=%d", baseline, final)
}
