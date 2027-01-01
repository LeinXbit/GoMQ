// Package client is the Go SDK for GoMQ's TCP data plane.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LeinXbit/GoMQ/internal/version"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

// ErrClosed is returned after Close has been called.
var ErrClosed = errors.New("client: closed")

// ErrBroken is returned when the connection was invalidated by a previous
// timeout, cancellation, transport failure, or protocol desynchronization.
var ErrBroken = errors.New("client: connection broken")

var clientSeq atomic.Uint64

// Client roles accepted by CONNECT.
const (
	RoleProducer = protocol.RoleProducer
	RoleConsumer = protocol.RoleConsumer
	RoleBoth     = protocol.RoleBoth
)

// Options configures Dial.
type Options struct {
	ClientID    string
	Role        uint8 // protocol.RoleProducer, RoleConsumer, RoleBoth
	ClientInfo  string
	DialTimeout time.Duration
}

// Header is one message header. It aliases protocol.Header.
type Header = protocol.Header

// Client is a synchronous GoMQ TCP client. Calls on one Client are serialized;
// use separate Clients (connections) for concurrent producers/consumers.
// Close may be called concurrently with an in-flight call and interrupts it.
type Client struct {
	callMu        sync.Mutex
	stateMu       sync.Mutex
	conn          net.Conn
	nextRequestID uint32
	maxFrameSize  int
	info          protocol.ConnectResponse
	closed        bool
	brokenErr     error
}

// Dial connects to addr and performs the CONNECT handshake.
func Dial(ctx context.Context, addr string, opts Options) (*Client, error) {
	if opts.ClientID == "" {
		opts.ClientID = fmt.Sprintf("gomq-client-%d-%d", os.Getpid(), clientSeq.Add(1))
	}
	if n := len(opts.ClientID); n < 1 || n > 128 {
		return nil, fmt.Errorf("client id length must be between 1 and 128 bytes (got %d)", n)
	}
	if opts.Role > protocol.RoleBoth {
		return nil, fmt.Errorf("invalid role %d", opts.Role)
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 5 * time.Second
	}
	if opts.ClientInfo == "" {
		opts.ClientInfo = "gomq-go-sdk/" + version.Version
	}

	dialer := &net.Dialer{Timeout: opts.DialTimeout}
	nc, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	c := &Client{conn: nc, maxFrameSize: 1 << 20}

	body, err := protocol.EncodeConnectRequest(protocol.ConnectRequest{
		ClientID:   opts.ClientID,
		Role:       opts.Role,
		ClientInfo: opts.ClientInfo,
	})
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	payload, err := c.do(ctx, protocol.CmdConnect, body)
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	info, err := protocol.DecodeConnectResponse(payload)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("decode CONNECT response: %w", err)
	}
	c.info = info
	if info.MaxFrameSize > 0 {
		c.maxFrameSize = int(info.MaxFrameSize)
	}
	return c, nil
}

// Info returns the negotiated CONNECT response from the server.
func (c *Client) Info() protocol.ConnectResponse { return c.info }

// Close closes the underlying connection. It is safe to call more than once
// and does not wait for an in-flight request; closing the socket immediately
// unblocks reads/writes in progress.
func (c *Client) Close() error {
	c.stateMu.Lock()
	if c.closed {
		c.stateMu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	c.conn = nil
	c.stateMu.Unlock()
	if conn == nil {
		return nil
	}
	err := conn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func (c *Client) connection() (net.Conn, error) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if c.brokenErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrBroken, c.brokenErr)
	}
	if c.conn == nil {
		return nil, ErrBroken
	}
	return c.conn, nil
}

// recordFailure invalidates the connection after an operation fails so no
// later call can read a late response from the old stream. It returns ErrClosed
// when Close raced with the failure, otherwise cause.
func (c *Client) recordFailure(cause error) error {
	c.stateMu.Lock()
	closed := c.closed
	if !closed && c.brokenErr == nil {
		c.brokenErr = cause
		if c.conn != nil {
			_ = c.conn.Close()
			c.conn = nil
		}
	}
	c.stateMu.Unlock()
	if closed {
		return ErrClosed
	}
	return cause
}

func (c *Client) do(ctx context.Context, cmd protocol.Command, body []byte) ([]byte, error) {
	c.callMu.Lock()
	defer c.callMu.Unlock()

	conn, err := c.connection()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.nextRequestID++
	if c.nextRequestID == 0 {
		c.nextRequestID = 1
	}
	req := &protocol.Frame{
		Version:   protocol.Version,
		Type:      protocol.FrameTypeRequest,
		Command:   cmd,
		RequestID: c.nextRequestID,
		Body:      body,
	}

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(10 * time.Second)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, c.recordFailure(err)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stop()

	if err := protocol.WriteFrame(conn, req); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, c.recordFailure(ctxErr)
		}
		return nil, c.recordFailure(err)
	}
	resp, err := protocol.ReadFrame(conn, c.maxFrameSize)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, c.recordFailure(ctxErr)
		}
		return nil, c.recordFailure(err)
	}
	if resp.Type != protocol.FrameTypeResponse {
		return nil, c.recordFailure(fmt.Errorf("unexpected frame type %d", resp.Type))
	}
	if resp.RequestID != req.RequestID {
		return nil, c.recordFailure(fmt.Errorf("request id mismatch: got %d want %d", resp.RequestID, req.RequestID))
	}
	if resp.Command == protocol.CmdError {
		env, err := protocol.DecodeEnvelope(resp.Body)
		if err != nil {
			return nil, c.recordFailure(fmt.Errorf("decode ERROR frame: %w", err))
		}
		return nil, &protocol.StatusError{Status: env.Status, Message: env.Message}
	}
	if resp.Command != cmd {
		return nil, c.recordFailure(fmt.Errorf("command mismatch: got %s want %s", resp.Command, cmd))
	}
	env, err := protocol.DecodeEnvelope(resp.Body)
	if err != nil {
		return nil, c.recordFailure(fmt.Errorf("decode response envelope: %w", err))
	}
	if env.Status != protocol.StatusOK {
		return nil, &protocol.StatusError{Status: env.Status, Message: env.Message}
	}
	return env.Payload, nil
}

// Ping measures a PING round trip.
func (c *Client) Ping(ctx context.Context) (time.Duration, error) {
	start := time.Now()
	if _, err := c.do(ctx, protocol.CmdPing, nil); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

// Heartbeat sends HEARTBEAT and returns the server time in Unix milliseconds.
func (c *Client) Heartbeat(ctx context.Context) (int64, error) {
	payload, err := c.do(ctx, protocol.CmdHeartbeat, nil)
	if err != nil {
		return 0, err
	}
	resp, err := protocol.DecodeHeartbeatResponse(payload)
	if err != nil {
		return 0, fmt.Errorf("decode HEARTBEAT response: %w", err)
	}
	return resp.ServerTimeMs, nil
}

// Message is a publish input.
type Message struct {
	MessageID []byte
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time // zero = broker assigns receive time
}

// PublishResult is the stored position of one published message.
type PublishResult struct {
	Partition int32
	Offset    uint64
	Timestamp time.Time
}

// Publish sends one message. partition >= 0 selects a partition explicitly;
// -1 routes by key (FNV-1a) or round-robin when key is empty.
func (c *Client) Publish(ctx context.Context, topic string, partition int32, msg Message) (PublishResult, error) {
	var ts int64
	if !msg.Timestamp.IsZero() {
		ts = msg.Timestamp.UnixMilli()
	}
	body, err := protocol.EncodePublishRequest(protocol.PublishRequest{
		Records: []protocol.PublishRecord{{
			Topic:     topic,
			Partition: partition,
			MessageID: msg.MessageID,
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   msg.Headers,
			Timestamp: ts,
		}},
	})
	if err != nil {
		return PublishResult{}, err
	}
	payload, err := c.do(ctx, protocol.CmdPublish, body)
	if err != nil {
		return PublishResult{}, err
	}
	resp, err := protocol.DecodePublishResponse(payload)
	if err != nil {
		return PublishResult{}, fmt.Errorf("decode PUBLISH response: %w", err)
	}
	if len(resp.Results) != 1 {
		return PublishResult{}, fmt.Errorf("unexpected publish result count %d", len(resp.Results))
	}
	res := resp.Results[0]
	if res.Status != protocol.StatusOK {
		return PublishResult{}, &protocol.StatusError{Status: res.Status, Message: "publish rejected: " + res.Status.String()}
	}
	out := PublishResult{Partition: res.Partition, Offset: res.Offset}
	if res.Timestamp > 0 {
		out.Timestamp = time.UnixMilli(res.Timestamp).UTC()
	}
	return out, nil
}

// PublishBatch sends multiple messages to the same topic and partition in one
// PUBLISH frame. The returned slice always has one entry per input: accepted
// records contain their partition/offset/timestamp, while rejected records
// have Partition = -1. If any record is rejected, the call returns those
// partial results together with an error describing each rejected record, so
// callers can retry only the rejected entries instead of duplicating accepted
// ones.
func (c *Client) PublishBatch(ctx context.Context, topic string, partition int32, msgs []Message) ([]PublishResult, error) {
	if len(msgs) == 0 {
		return nil, errors.New("client: at least one message is required")
	}
	if len(msgs) > protocol.MaxBatchCount {
		return nil, fmt.Errorf("client: too many messages: %d (max %d)", len(msgs), protocol.MaxBatchCount)
	}
	records := make([]protocol.PublishRecord, len(msgs))
	for i, msg := range msgs {
		var ts int64
		if !msg.Timestamp.IsZero() {
			ts = msg.Timestamp.UnixMilli()
		}
		records[i] = protocol.PublishRecord{
			Topic:     topic,
			Partition: partition,
			MessageID: msg.MessageID,
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   msg.Headers,
			Timestamp: ts,
		}
	}
	body, err := protocol.EncodePublishRequest(protocol.PublishRequest{Records: records})
	if err != nil {
		return nil, err
	}
	payload, err := c.do(ctx, protocol.CmdPublish, body)
	if err != nil {
		return nil, err
	}
	resp, err := protocol.DecodePublishResponse(payload)
	if err != nil {
		return nil, fmt.Errorf("decode PUBLISH response: %w", err)
	}
	if len(resp.Results) != len(msgs) {
		return nil, fmt.Errorf("unexpected publish result count %d (want %d)", len(resp.Results), len(msgs))
	}
	out := make([]PublishResult, len(resp.Results))
	var failures []error
	for i, res := range resp.Results {
		if res.Status != protocol.StatusOK {
			out[i] = PublishResult{Partition: -1}
			failures = append(failures, &protocol.StatusError{
				Status:  res.Status,
				Message: fmt.Sprintf("publish record %d rejected: %s", i, res.Status),
			})
			continue
		}
		out[i] = PublishResult{Partition: res.Partition, Offset: res.Offset}
		if res.Timestamp > 0 {
			out[i].Timestamp = time.UnixMilli(res.Timestamp).UTC()
		}
	}
	if len(failures) == 1 {
		return out, failures[0]
	}
	if len(failures) > 1 {
		return out, errors.Join(failures...)
	}
	return out, nil
}

// FetchMessage is one message returned by FETCH.
type FetchMessage struct {
	Offset    uint64
	Timestamp time.Time
	Attempt   uint16
	MessageID []byte
	Key       []byte
	Value     []byte
	Headers   []Header
}

// FetchResult is the result of FETCH.
type FetchResult struct {
	CommittedOffset uint64
	HighWatermark   uint64
	Messages        []FetchMessage
}

// Fetch pulls messages for a consumer group from a partition. maxCount 0 uses
// the broker's consumer.max_poll_records. wait < 0 is treated as 0.
func (c *Client) Fetch(ctx context.Context, group, topic string, partition int32, maxCount int, wait time.Duration) (*FetchResult, error) {
	if maxCount < 0 {
		return nil, fmt.Errorf("maxCount must be >= 0 (got %d)", maxCount)
	}
	waitMs := wait.Milliseconds()
	if waitMs < 0 {
		waitMs = 0
	}
	if waitMs > protocol.MaxWaitTimeoutMs {
		waitMs = protocol.MaxWaitTimeoutMs
	}
	body, err := protocol.EncodeFetchRequest(protocol.FetchRequest{
		Group:         group,
		Topic:         topic,
		Partition:     partition,
		MaxCount:      uint32(maxCount),
		WaitTimeoutMs: uint32(waitMs),
	})
	if err != nil {
		return nil, err
	}

	opCtx := ctx
	var cancel context.CancelFunc
	if _, ok := ctx.Deadline(); !ok {
		opCtx, cancel = context.WithTimeout(ctx, time.Duration(waitMs)*time.Millisecond+5*time.Second)
		defer cancel()
	}
	payload, err := c.do(opCtx, protocol.CmdFetch, body)
	if err != nil {
		return nil, err
	}
	resp, err := protocol.DecodeFetchResponse(payload)
	if err != nil {
		return nil, fmt.Errorf("decode FETCH response: %w", err)
	}
	out := &FetchResult{
		CommittedOffset: resp.CommittedOffset,
		HighWatermark:   resp.HighWatermark,
		Messages:        make([]FetchMessage, 0, len(resp.Messages)),
	}
	for _, m := range resp.Messages {
		fm := FetchMessage{
			Offset:    m.Offset,
			Attempt:   m.Attempt,
			MessageID: m.MessageID,
			Key:       m.Key,
			Value:     m.Value,
			Headers:   m.Headers,
		}
		if m.Timestamp > 0 {
			fm.Timestamp = time.UnixMilli(m.Timestamp).UTC()
		}
		out.Messages = append(out.Messages, fm)
	}
	return out, nil
}

// Ack acknowledges offsets and returns the current committed offset.
func (c *Client) Ack(ctx context.Context, group, topic string, partition int32, offsets []uint64) (uint64, error) {
	if len(offsets) == 0 {
		return 0, errors.New("client: at least one offset is required")
	}
	if len(offsets) > protocol.MaxBatchCount {
		return 0, fmt.Errorf("client: too many offsets: %d (max %d)", len(offsets), protocol.MaxBatchCount)
	}
	body, err := protocol.EncodeAckRequest(protocol.AckRequest{
		Group:     group,
		Topic:     topic,
		Partition: partition,
		Offsets:   offsets,
	})
	if err != nil {
		return 0, err
	}
	payload, err := c.do(ctx, protocol.CmdAck, body)
	if err != nil {
		return 0, err
	}
	resp, err := protocol.DecodeAckResponse(payload)
	if err != nil {
		return 0, fmt.Errorf("decode ACK response: %w", err)
	}
	return resp.CommittedOffset, nil
}

// NackResult is the broker's response to a consumer failure report.
type NackResult struct {
	Attempt         uint16
	MaxRetries      uint16
	RetryAfterMs    uint32
	WillRetry       bool
	DeadLettered    bool
	CommittedOffset uint64
}

// Nack reports that processing the in-flight offset failed. errorMessage may be
// empty and must not exceed 512 bytes. If WillRetry is true the broker will
// redeliver the offset after RetryAfterMs with an incremented Attempt; if
// DeadLettered is true the message was persisted to the DLQ topic and the
// original offset was acknowledged.
func (c *Client) Nack(ctx context.Context, group, topic string, partition int32, offset uint64, errorMessage string) (NackResult, error) {
	if len(errorMessage) > protocol.MaxNackErrorLen {
		return NackResult{}, fmt.Errorf("client: error message too long: %d bytes (max %d)", len(errorMessage), protocol.MaxNackErrorLen)
	}
	body, err := protocol.EncodeNackRequest(protocol.NackRequest{
		Group:        group,
		Topic:        topic,
		Partition:    partition,
		Offset:       offset,
		ErrorMessage: errorMessage,
	})
	if err != nil {
		return NackResult{}, err
	}
	payload, err := c.do(ctx, protocol.CmdNack, body)
	if err != nil {
		return NackResult{}, err
	}
	resp, err := protocol.DecodeNackResponse(payload)
	if err != nil {
		return NackResult{}, fmt.Errorf("decode NACK response: %w", err)
	}
	return NackResult{
		Attempt:         resp.Attempt,
		MaxRetries:      resp.MaxRetries,
		RetryAfterMs:    resp.RetryAfterMs,
		WillRetry:       resp.WillRetry == 1,
		DeadLettered:    resp.DeadLettered == 1,
		CommittedOffset: resp.CommittedOffset,
	}, nil
}
