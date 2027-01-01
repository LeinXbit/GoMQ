package client

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

func fakeServer(t *testing.T, afterHandshake func(nc net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = nc.Close() }()
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		payload, _ := protocol.EncodeConnectResponse(protocol.ConnectResponse{
			BrokerID:            1,
			ServerVersion:       "fake",
			SessionTimeoutMs:    1000,
			VisibilityTimeoutMs: 1000,
			MaxMessageSize:      1024,
			MaxFrameSize:        66560,
		})
		if err := protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload})); err != nil {
			return
		}
		if afterHandshake != nil {
			afterHandshake(nc)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return ln.Addr().String()
}

func dialFake(t *testing.T, addr string) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := Dial(ctx, addr, Options{ClientID: "test-client", Role: RoleBoth})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestDialValidatesOptions(t *testing.T) {
	ctx := context.Background()
	if _, err := Dial(ctx, "127.0.0.1:1", Options{ClientID: "x", Role: 9}); err == nil {
		t.Fatal("expected invalid role error")
	}
	if _, err := Dial(ctx, "127.0.0.1:1", Options{ClientID: strings.Repeat("a", 129)}); err == nil {
		t.Fatal("expected client id too long error")
	}
	cctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	if _, err := Dial(cctx, "127.0.0.1:0", Options{ClientID: "x"}); err == nil {
		t.Fatal("expected dial error")
	}
}

func TestDialHandshakeStatusError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = nc.Close() }()
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusInvalidRequest, Message: "bad connect"}))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = Dial(ctx, ln.Addr().String(), Options{ClientID: "bad"})
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.Status != protocol.StatusInvalidRequest {
		t.Fatalf("Dial error = %v, want StatusError INVALID_REQUEST", err)
	}
}

func TestClientPingAndHeartbeat(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		for {
			f, err := protocol.ReadFrame(nc, 1<<20)
			if err != nil {
				return
			}
			var resp *protocol.Frame
			switch f.Command {
			case protocol.CmdPing:
				resp = protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK})
			case protocol.CmdHeartbeat:
				payload, _ := protocol.EncodeHeartbeatResponse(protocol.HeartbeatResponse{ServerTimeMs: 1700000000123})
				resp = protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload})
			default:
				resp = protocol.NewErrorFrame(f.RequestID, protocol.StatusUnknownCommand, "unexpected")
			}
			if err := protocol.WriteFrame(nc, resp); err != nil {
				return
			}
		}
	})
	c := dialFake(t, addr)
	if c.Info().BrokerID != 1 || c.Info().ServerVersion != "fake" || c.Info().MaxFrameSize != 66560 {
		t.Fatalf("info = %+v", c.Info())
	}
	ctx := context.Background()
	if _, err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	ms, err := c.Heartbeat(ctx)
	if err != nil || ms != 1700000000123 {
		t.Fatalf("Heartbeat = %d, err = %v", ms, err)
	}
}

func TestClientRejectsRequestIDMismatch(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		bad := protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK})
		bad.RequestID++
		_ = protocol.WriteFrame(nc, bad)
	})
	c := dialFake(t, addr)
	_, err := c.Ping(context.Background())
	if err == nil || !strings.Contains(err.Error(), "request id mismatch") {
		t.Fatalf("Ping err = %v, want request id mismatch", err)
	}
}

func TestClientErrorsFromErrorFrameAndStatus(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		_ = protocol.WriteFrame(nc, protocol.NewErrorFrame(f.RequestID, protocol.StatusNotConnected, "connect first"))
		if f, err = protocol.ReadFrame(nc, 1<<20); err != nil {
			return
		}
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusInvalidRequest, Message: "bad request"}))
	})
	c := dialFake(t, addr)
	_, err := c.Ping(context.Background())
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.Status != protocol.StatusNotConnected || !strings.Contains(se.Message, "connect first") {
		t.Fatalf("Ping error = %v, want StatusError NOT_CONNECTED", err)
	}
	_, err = c.Ping(context.Background())
	if !errors.As(err, &se) || se.Status != protocol.StatusInvalidRequest {
		t.Fatalf("Ping error = %v, want StatusError INVALID_REQUEST", err)
	}
}

func TestClientPublishRejectedPerRecord(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		payload, _ := protocol.EncodePublishResponse(protocol.PublishResponse{Results: []protocol.PublishResult{
			{Status: protocol.StatusInvalidTopic, Partition: -1},
		}})
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}))
	})
	c := dialFake(t, addr)
	_, err := c.Publish(context.Background(), "bad topic", 0, Message{Value: []byte("x")})
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.Status != protocol.StatusInvalidTopic {
		t.Fatalf("Publish err = %v, want StatusError INVALID_TOPIC", err)
	}
}

func TestClientContextCancelUnblocksFetch(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		// Consume the FETCH request and never reply until the client closes.
		_, _ = protocol.ReadFrame(nc, 1<<20)
		_, _ = io.Copy(io.Discard, nc)
	})
	c := dialFake(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := c.Fetch(ctx, "g", "orders", 0, 10, 5*time.Second)
		errCh <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Fetch err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Fetch did not return after context cancel")
	}
	if _, err := c.Ping(context.Background()); !errors.Is(err, ErrBroken) {
		t.Fatalf("Ping after cancel err = %v, want ErrBroken", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := c.Ping(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping after Close err = %v, want ErrClosed", err)
	}
}

func TestClientValidatesArgumentsBeforeNetwork(t *testing.T) {
	c := &Client{}
	if _, err := c.Fetch(context.Background(), "g", "t", 0, -1, 0); err == nil {
		t.Fatal("Fetch negative maxCount should fail")
	}
	if _, err := c.Ack(context.Background(), "g", "t", 0, nil); err == nil {
		t.Fatal("Ack empty offsets should fail")
	}
	tooMany := make([]uint64, protocol.MaxBatchCount+1)
	if _, err := c.Ack(context.Background(), "g", "t", 0, tooMany); err == nil {
		t.Fatal("Ack too many offsets should fail")
	}
	if _, err := c.Publish(context.Background(), "t", 0, Message{Headers: make([]Header, protocol.MaxRecordHeaders+1)}); err == nil {
		t.Fatal("Publish with too many headers should fail encoding")
	}
	if _, err := c.Nack(context.Background(), "g", "t", 0, 0, strings.Repeat("e", protocol.MaxNackErrorLen+1)); err == nil {
		t.Fatal("Nack with oversized error message should fail before network")
	}
}

func TestClientNackRoundTrip(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		if f.Command != protocol.CmdNack {
			return
		}
		req, err := protocol.DecodeNackRequest(f.Body)
		if err != nil {
			return
		}
		if req.Group != "g" || req.Topic != "orders" || req.Partition != 2 || req.Offset != 7 || req.ErrorMessage != "boom" {
			return
		}
		payload, _ := protocol.EncodeNackResponse(protocol.NackResponse{
			Attempt:         2,
			MaxRetries:      3,
			RetryAfterMs:    250,
			WillRetry:       1,
			DeadLettered:    0,
			CommittedOffset: 7,
		})
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}))
	})
	c := dialFake(t, addr)
	res, err := c.Nack(context.Background(), "g", "orders", 2, 7, "boom")
	if err != nil {
		t.Fatalf("Nack: %v", err)
	}
	if res.Attempt != 2 || res.MaxRetries != 3 || res.RetryAfterMs != 250 || !res.WillRetry || res.DeadLettered || res.CommittedOffset != 7 {
		t.Fatalf("Nack result = %+v", res)
	}
}

func TestClientCloseInterruptsInFlightCall(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		_, _ = protocol.ReadFrame(nc, 1<<20)
		_, _ = io.Copy(io.Discard, nc)
	})
	c := dialFake(t, addr)
	errCh := make(chan error, 1)
	go func() {
		_, err := c.Ping(context.Background())
		errCh <- err
	}()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("in-flight Ping err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not interrupt in-flight Ping")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Close took %v, want immediate", elapsed)
	}
	if _, err := c.Ping(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping after Close err = %v, want ErrClosed", err)
	}
}

func TestClientTimeoutMarksConnectionBroken(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		_, _ = protocol.ReadFrame(nc, 1<<20)
		_, _ = io.Copy(io.Discard, nc)
	})
	c := dialFake(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if _, err := c.Ping(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ping timeout err = %v, want DeadlineExceeded", err)
	}
	if _, err := c.Ping(context.Background()); !errors.Is(err, ErrBroken) {
		t.Fatalf("Ping after timeout err = %v, want ErrBroken", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close after broken: %v", err)
	}
	if _, err := c.Ping(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping after Close err = %v, want ErrClosed", err)
	}
}

func TestClientPublishBatchPartialSuccess(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		req, err := protocol.DecodePublishRequest(f.Body)
		if err != nil || len(req.Records) != 3 {
			return
		}
		payload, _ := protocol.EncodePublishResponse(protocol.PublishResponse{Results: []protocol.PublishResult{
			{Status: protocol.StatusOK, Partition: 0, Offset: 5, Timestamp: 1700000000123},
			{Status: protocol.StatusInvalidTopic, Partition: -1},
			{Status: protocol.StatusOK, Partition: 0, Offset: 6, Timestamp: 1700000000456},
		}})
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}))
	})
	c := dialFake(t, addr)
	msgs := []Message{{Value: []byte("a")}, {Value: []byte("b")}, {Value: []byte("c")}}
	out, err := c.PublishBatch(context.Background(), "orders", 0, msgs)
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.Status != protocol.StatusInvalidTopic {
		t.Fatalf("PublishBatch err = %v, want StatusError INVALID_TOPIC", err)
	}
	if len(out) != 3 {
		t.Fatalf("PublishBatch result count = %d, want 3", len(out))
	}
	if out[0].Partition != 0 || out[0].Offset != 5 || out[0].Timestamp.UnixMilli() != 1700000000123 {
		t.Fatalf("result 0 = %+v", out[0])
	}
	if out[1].Partition != -1 || out[1].Offset != 0 || !out[1].Timestamp.IsZero() {
		t.Fatalf("rejected result 1 = %+v, want zero-value offset and Partition -1", out[1])
	}
	if out[2].Partition != 0 || out[2].Offset != 6 || out[2].Timestamp.UnixMilli() != 1700000000456 {
		t.Fatalf("result 2 = %+v", out[2])
	}
}

func TestClientPublishBatchMultipleFailuresJoined(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		f, err := protocol.ReadFrame(nc, 1<<20)
		if err != nil {
			return
		}
		payload, _ := protocol.EncodePublishResponse(protocol.PublishResponse{Results: []protocol.PublishResult{
			{Status: protocol.StatusInvalidTopic, Partition: -1},
			{Status: protocol.StatusInvalidRequest, Partition: -1},
			{Status: protocol.StatusOK, Partition: 0, Offset: 9, Timestamp: 1700000000999},
		}})
		_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}))
	})
	c := dialFake(t, addr)
	out, err := c.PublishBatch(context.Background(), "orders", 0, []Message{{Value: []byte("a")}, {Value: []byte("b")}, {Value: []byte("c")}})
	if err == nil {
		t.Fatal("PublishBatch with two rejected records returned nil error")
	}
	var se *protocol.StatusError
	if !errors.As(err, &se) || se.Status != protocol.StatusInvalidTopic {
		t.Fatalf("joined error = %v, want to wrap INVALID_TOPIC", err)
	}
	if !strings.Contains(err.Error(), "publish record 0") || !strings.Contains(err.Error(), "publish record 1") {
		t.Fatalf("joined error should identify both failed records: %v", err)
	}
	if len(out) != 3 || out[0].Partition != -1 || out[1].Partition != -1 || out[2].Offset != 9 {
		t.Fatalf("partial results = %+v", out)
	}
}

func TestClientDialDefaultClientIDAndError(t *testing.T) {
	addr := fakeServer(t, func(nc net.Conn) {
		for {
			f, err := protocol.ReadFrame(nc, 1<<20)
			if err != nil {
				return
			}
			_ = protocol.WriteFrame(nc, protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK}))
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c1, err := Dial(ctx, addr, Options{})
	if err != nil {
		t.Fatalf("Dial 1: %v", err)
	}
	defer func() { _ = c1.Close() }()
	if c1.Info().BrokerID != 1 || c1.Info().ServerVersion != "fake" {
		t.Fatalf("info = %+v", c1.Info())
	}
}
