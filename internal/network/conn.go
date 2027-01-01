package network

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/LeinXbit/GoMQ/internal/broker"
	"github.com/LeinXbit/GoMQ/internal/model"
	"github.com/LeinXbit/GoMQ/internal/version"
	"github.com/LeinXbit/GoMQ/pkg/protocol"
)

type conn struct {
	srv       *Server
	nc        net.Conn
	ctx       context.Context
	cancel    context.CancelFunc
	sessionID uint64

	// clientID, closed and inflight are guarded by srv.mu.
	clientID string
	closed   bool
	// inflight is the number of requests currently being handled for this
	// connection (0 when idle/blocked reading the next frame). Shutdown uses
	// it to drain accepted requests before closing the connection.
	inflight int
}

type session struct {
	connected bool
	clientID  string
	role      uint8
}

func newConn(s *Server, nc net.Conn) *conn {
	// Connection contexts are independent of the server long-poll context:
	// Shutdown interrupts long-poll FETCH requests explicitly while allowing
	// already accepted PUBLISH/ACK/NACK handlers to drain before close.
	ctx, cancel := context.WithCancel(context.Background())
	return &conn{srv: s, nc: nc, ctx: ctx, cancel: cancel, sessionID: s.nextSession.Add(1)}
}

func (c *conn) brokerContext(sess *session) context.Context {
	return broker.WithClientSession(c.ctx, c.sessionID, sess.clientID)
}

// close is idempotent and safe to call from any goroutine.
func (c *conn) close() {
	c.srv.mu.Lock()
	already := c.closed
	c.closed = true
	c.srv.mu.Unlock()
	if already {
		return
	}
	c.cancel()
	_ = c.nc.Close()
}

func (c *conn) serve() {
	sess := &session{}
	for {
		if c.srv.isShuttingDown() {
			return
		}
		timeout := handshakeTimeout
		if sess.connected {
			timeout = c.srv.cfg.Consumer.SessionTimeout.Std()
		}
		if err := c.nc.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			return
		}
		frame, err := protocol.ReadFrame(c.nc, c.srv.maxFrameSize)
		if err != nil {
			c.handleReadError(sess, err)
			return
		}
		if !c.srv.beginRequest(c) {
			return
		}
		if frame.Type != protocol.FrameTypeRequest {
			_ = c.writeFrame(protocol.NewErrorFrame(frame.RequestID, protocol.StatusInvalidFrame, "client frames must be Request"))
			c.srv.endRequest(c)
			return
		}

		resp, closeAfter := c.handleFrame(sess, frame)
		var writeErr error
		if resp != nil {
			writeErr = c.writeFrame(resp)
		}
		c.srv.endRequest(c)
		if writeErr != nil {
			c.srv.log.Debug("connection write failed", "remote", c.nc.RemoteAddr().String(), "error", writeErr)
			return
		}
		if closeAfter {
			return
		}
	}
}

func (c *conn) writeFrame(f *protocol.Frame) error {
	if err := c.nc.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	return protocol.WriteFrame(c.nc, f)
}

func (c *conn) handleReadError(sess *session, err error) {
	remote := c.nc.RemoteAddr().String()
	if sctxErr := c.ctx.Err(); sctxErr != nil {
		return
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		c.srv.log.Debug("connection closed", "remote", remote, "client_id", sess.clientID)
		return
	}
	var ferr *protocol.FrameReadError
	if errors.As(err, &ferr) {
		status := protocol.StatusInvalidFrame
		requestID := ferr.RequestID
		switch {
		case errors.Is(err, protocol.ErrFrameTooLarge):
			status = protocol.StatusFrameTooLarge
		case errors.Is(err, protocol.ErrUnsupportedVersion):
			status = protocol.StatusUnsupportedVersion
		case errors.Is(err, protocol.ErrInvalidMagic):
			// The header may not be trustworthy when the magic is wrong.
			status = protocol.StatusInvalidFrame
			requestID = 0
		case errors.Is(err, protocol.ErrCRCMismatch):
			status = protocol.StatusInvalidFrame
		case errors.Is(err, protocol.ErrInvalidFrameType):
			status = protocol.StatusInvalidFrame
		}
		// Best-effort protocol error reply before closing.
		_ = c.writeFrame(protocol.NewErrorFrame(requestID, status, ferr.Error()))
		c.srv.log.Warn("protocol frame error", "remote", remote, "client_id", sess.clientID, "status", status.String(), "error", err)
		return
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		c.srv.log.Debug("connection idle timeout", "remote", remote, "client_id", sess.clientID)
		return
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		c.srv.log.Debug("connection closed mid-frame", "remote", remote, "client_id", sess.clientID)
		return
	}
	c.srv.log.Debug("connection read error", "remote", remote, "client_id", sess.clientID, "error", err)
}

func (c *conn) handleFrame(sess *session, f *protocol.Frame) (*protocol.Frame, bool) {
	switch f.Command {
	case protocol.CmdPing:
		return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK}), false

	case protocol.CmdConnect:
		if sess.connected {
			return protocol.NewResponse(f, errEnvelope(protocol.StatusAlreadyConnected, "connection is already established")), false
		}
		payload, err := c.handleConnect(sess, f)
		if err != nil {
			return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, err.Error())), false
		}
		return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}), false
	}

	if !sess.connected {
		if !f.Command.Known() {
			return protocol.NewErrorFrame(f.RequestID, protocol.StatusUnknownCommand, "unknown command "+f.Command.String()), false
		}
		return protocol.NewResponse(f, errEnvelope(protocol.StatusNotConnected, "CONNECT is required before "+f.Command.String())), false
	}

	switch f.Command {
	case protocol.CmdHeartbeat:
		hctx := c.brokerContext(sess)
		if err := c.srv.broker.Heartbeat(hctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil, true
			}
			status := statusForError(err)
			msg := err.Error()
			if status == protocol.StatusInternalError {
				msg = "internal error"
			}
			return protocol.NewResponse(f, errEnvelope(status, msg)), false
		}
		payload, err := protocol.EncodeHeartbeatResponse(protocol.HeartbeatResponse{ServerTimeMs: time.Now().UnixMilli()})
		if err != nil {
			return protocol.NewResponse(f, errEnvelope(protocol.StatusInternalError, "encode response failed")), false
		}
		return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}), false

	case protocol.CmdPublish:
		return c.handlePublish(f), false

	case protocol.CmdFetch:
		return c.handleFetch(f, sess)

	case protocol.CmdAck:
		return c.handleAck(f, sess)

	case protocol.CmdNack:
		return c.handleNack(f, sess)

	case protocol.CmdError:
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, "ERROR is a server-to-client command")), false

	default:
		return protocol.NewErrorFrame(f.RequestID, protocol.StatusUnknownCommand, "unknown command "+f.Command.String()), false
	}
}

func (c *conn) handleConnect(sess *session, f *protocol.Frame) ([]byte, error) {
	req, err := protocol.DecodeConnectRequest(f.Body)
	if err != nil {
		return nil, fmt.Errorf("invalid CONNECT body: %w", err)
	}
	if n := len(req.ClientID); n < 1 || n > 128 {
		return nil, fmt.Errorf("client_id length must be between 1 and 128 bytes (got %d)", n)
	}
	if req.Role > protocol.RoleBoth {
		return nil, fmt.Errorf("invalid role %d", req.Role)
	}

	fenced := c.srv.registerSession(c, req.ClientID)
	c.srv.broker.AttachClientSession(req.ClientID, c.sessionID)
	if fenced {
		c.srv.log.Info("session fenced previous connection", "client_id", req.ClientID)
	}
	sess.connected = true
	sess.clientID = req.ClientID
	sess.role = req.Role
	c.srv.log.Debug("client connected", "client_id", req.ClientID, "role", req.Role, "remote", c.nc.RemoteAddr().String())

	cfg := c.srv.cfg
	resp := protocol.ConnectResponse{
		BrokerID:            cfg.Broker.ID,
		ServerVersion:       version.Version,
		SessionTimeoutMs:    durationMs(cfg.Consumer.SessionTimeout.Std()),
		VisibilityTimeoutMs: durationMs(cfg.Consumer.VisibilityTimeout.Std()),
		MaxMessageSize:      uint32(cfg.Broker.MaxMessageSize),
		MaxFrameSize:        uint32(c.srv.maxFrameSize),
	}
	return protocol.EncodeConnectResponse(resp)
}

func durationMs(d time.Duration) uint32 {
	ms := int64(d / time.Millisecond)
	if ms < 0 {
		return 0
	}
	if ms > int64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(ms)
}

type preparedPublish struct {
	topic     string
	partition int32
	msg       *model.Message
}

func (c *conn) handlePublish(f *protocol.Frame) *protocol.Frame {
	req, err := protocol.DecodePublishRequest(f.Body)
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, "invalid PUBLISH body: "+err.Error()))
	}
	results := make([]protocol.PublishResult, len(req.Records))
	prepared := make([]*preparedPublish, len(req.Records))
	for i := range req.Records {
		results[i] = protocol.PublishResult{Status: protocol.StatusInvalidRequest, Partition: -1}
		p, fail := c.preparePublish(&req.Records[i])
		if fail != nil {
			results[i] = *fail
			continue
		}
		prepared[i] = p
	}

	var abortErr error
	for i := 0; i < len(req.Records); {
		p := prepared[i]
		if p == nil {
			i++
			continue
		}
		j := i + 1
		for j < len(req.Records) && prepared[j] != nil &&
			prepared[j].topic == p.topic && prepared[j].partition == p.partition {
			j++
		}
		if abortErr != nil {
			for k := i; k < j; k++ {
				results[k] = failedPublishResult(statusForError(abortErr))
			}
			i = j
			continue
		}
		msgs := make([]*model.Message, 0, j-i)
		for k := i; k < j; k++ {
			msgs = append(msgs, prepared[k].msg)
		}
		outcomes, err := c.srv.broker.PublishBatch(c.ctx, p.topic, p.partition, msgs)
		if err == nil && len(outcomes) != len(msgs) {
			err = fmt.Errorf("%w: publish batch returned %d outcomes for %d messages", broker.ErrStorageFailure, len(outcomes), len(msgs))
		}
		if err != nil {
			abortErr = err
			status := statusForError(err)
			for k := i; k < j; k++ {
				results[k] = failedPublishResult(status)
			}
			i = j
			continue
		}
		for k := i; k < j; k++ {
			out := outcomes[k-i]
			results[k] = protocol.PublishResult{
				Status:    protocol.StatusOK,
				Partition: out.Partition,
				Offset:    out.Offset,
				Timestamp: out.Timestamp.UnixMilli(),
			}
		}
		i = j
	}
	payload, err := protocol.EncodePublishResponse(protocol.PublishResponse{Results: results})
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInternalError, "encode response failed"))
	}
	return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload})
}

func failedPublishResult(status protocol.Status) protocol.PublishResult {
	return protocol.PublishResult{Status: status, Partition: -1}
}

func (c *conn) preparePublish(rec *protocol.PublishRecord) (*preparedPublish, *protocol.PublishResult) {
	fail := func(status protocol.Status) (*preparedPublish, *protocol.PublishResult) {
		res := failedPublishResult(status)
		return nil, &res
	}

	if rec.Partition < -1 {
		return fail(protocol.StatusInvalidPartition)
	}
	if err := model.ValidateUserTopicName(rec.Topic); err != nil {
		return fail(protocol.StatusInvalidTopic)
	}
	if rec.Timestamp < 0 || len(rec.MessageID) > protocol.MaxMessageIDLen || len(rec.Key) > 65535 {
		return fail(protocol.StatusInvalidRequest)
	}
	if err := validateUserHeaders(rec.Headers); err != nil {
		return fail(protocol.StatusInvalidRequest)
	}

	partition, err := c.srv.broker.ResolvePartition(rec.Topic, rec.Partition, rec.Key)
	if err != nil {
		return fail(statusForError(err))
	}

	size := headersSize(rec.Headers) + int64(len(rec.MessageID)+len(rec.Key)+len(rec.Value))
	if size > c.srv.cfg.Broker.MaxMessageSize {
		return fail(protocol.StatusMessageTooLarge)
	}

	var ts time.Time
	if rec.Timestamp > 0 {
		ts = time.UnixMilli(rec.Timestamp).UTC()
	}
	headers := make(map[string][]byte, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = h.Value
	}
	return &preparedPublish{
		topic:     rec.Topic,
		partition: partition,
		msg: &model.Message{
			ID:        string(rec.MessageID),
			Key:       rec.Key,
			Value:     rec.Value,
			Headers:   headers,
			Timestamp: ts,
		},
	}, nil
}

func validateUserHeaders(headers []protocol.Header) error {
	if len(headers) > protocol.MaxUserHeaders {
		return fmt.Errorf("too many user headers: %d (max %d)", len(headers), protocol.MaxUserHeaders)
	}
	for _, h := range headers {
		if len(h.Key) < 1 || len(h.Key) > protocol.MaxHeaderKeyLen {
			return fmt.Errorf("invalid header key length: %d", len(h.Key))
		}
		if strings.HasPrefix(h.Key, model.ReservedHeaderPrefix) {
			return fmt.Errorf("header key %q uses reserved prefix %q", h.Key, model.ReservedHeaderPrefix)
		}
	}
	return nil
}

func headersSize(headers []protocol.Header) int64 {
	var n int64
	for _, h := range headers {
		n += 6 + int64(len(h.Key)) + int64(len(h.Value))
	}
	return n
}

func (c *conn) handleFetch(f *protocol.Frame, sess *session) (*protocol.Frame, bool) {
	req, err := protocol.DecodeFetchRequest(f.Body)
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, "invalid FETCH body: "+err.Error())), false
	}
	if err := model.ValidateGroupName(req.Group); err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, err.Error())), false
	}
	if err := model.ValidateTopicName(req.Topic); err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidTopic, err.Error())), false
	}

	maxCount := int(req.MaxCount)
	if maxCount == 0 {
		maxCount = c.srv.cfg.Consumer.MaxPollRecords
	}
	waitMs := req.WaitTimeoutMs
	if waitMs > protocol.MaxWaitTimeoutMs {
		waitMs = protocol.MaxWaitTimeoutMs
	}
	wait := time.Duration(waitMs) * time.Millisecond

	// Keep the response frame within the negotiated frame limit. The broker
	// counts a conservative per-message footprint (including headers, key,
	// value, ID and per-record overhead).
	safeBudget := int64(c.srv.maxFrameSize) - 256
	maxBytes := safeBudget
	if req.MaxBytes > 0 && int64(req.MaxBytes) < maxBytes {
		maxBytes = int64(req.MaxBytes)
	}

	// Combine the connection session context with the server long-poll context:
	// client disconnect cancels c.ctx; server Shutdown cancels s.srv.ctx so a
	// pending long poll returns promptly without cancelling draining writes.
	fetchCtx, cancelFetch := context.WithCancel(c.brokerContext(sess))
	stopShutdownCancel := context.AfterFunc(c.srv.ctx, cancelFetch)
	outcome, err := c.srv.broker.Fetch(fetchCtx, req.Group, req.Topic, req.Partition, maxCount, maxBytes, wait)
	stopShutdownCancel()
	cancelFetch()
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, true
		}
		status := statusForError(err)
		msg := err.Error()
		if status == protocol.StatusInternalError {
			msg = "internal error"
			c.srv.log.Error("fetch failed", "topic", req.Topic, "partition", req.Partition, "error", err)
		} else if status == protocol.StatusStorageError {
			msg = "storage unavailable"
			c.srv.log.Error("fetch failed", "topic", req.Topic, "partition", req.Partition, "error", err)
		}
		return protocol.NewResponse(f, errEnvelope(status, msg)), false
	}

	resp := protocol.FetchResponse{
		CommittedOffset: outcome.CommittedOffset,
		HighWatermark:   outcome.HighWatermark,
		Messages:        make([]protocol.FetchRecord, 0, len(outcome.Messages)),
	}
	for _, m := range outcome.Messages {
		resp.Messages = append(resp.Messages, protocol.FetchRecord{
			Offset:    m.Offset,
			Timestamp: m.Timestamp.UnixMilli(),
			Attempt:   m.Attempt,
			MessageID: []byte(m.ID),
			Key:       m.Key,
			Value:     m.Value,
			Headers:   headersFromMap(m.Headers),
		})
	}
	payload, err := protocol.EncodeFetchResponse(resp)
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInternalError, "encode response failed")), false
	}
	return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}), false
}

func (c *conn) handleAck(f *protocol.Frame, sess *session) (*protocol.Frame, bool) {
	req, err := protocol.DecodeAckRequest(f.Body)
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, "invalid ACK body: "+err.Error())), false
	}
	committed, err := c.srv.broker.Ack(c.brokerContext(sess), req.Group, req.Topic, req.Partition, req.Offsets)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, true
		}
		status := statusForError(err)
		msg := err.Error()
		if status == protocol.StatusInternalError {
			msg = "internal error"
		}
		return protocol.NewResponse(f, errEnvelope(status, msg)), false
	}
	payload, err := protocol.EncodeAckResponse(protocol.AckResponse{CommittedOffset: committed})
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInternalError, "encode response failed")), false
	}
	return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}), false
}

func (c *conn) handleNack(f *protocol.Frame, sess *session) (*protocol.Frame, bool) {
	req, err := protocol.DecodeNackRequest(f.Body)
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest, "invalid NACK body: "+err.Error())), false
	}
	if len(req.ErrorMessage) > protocol.MaxNackErrorLen {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInvalidRequest,
			fmt.Sprintf("error_message length %d exceeds %d bytes", len(req.ErrorMessage), protocol.MaxNackErrorLen))), false
	}
	outcome, err := c.srv.broker.Nack(c.brokerContext(sess), req.Group, req.Topic, req.Partition, req.Offset, req.ErrorMessage)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, true
		}
		status := statusForError(err)
		msg := err.Error()
		if status == protocol.StatusInternalError {
			msg = "internal error"
		} else if status == protocol.StatusStorageError {
			msg = "storage unavailable"
			c.srv.log.Error("nack failed", "topic", req.Topic, "partition", req.Partition, "offset", req.Offset, "error", err)
		}
		return protocol.NewResponse(f, errEnvelope(status, msg)), false
	}
	var willRetry, deadLettered uint8
	if outcome.WillRetry {
		willRetry = 1
	}
	if outcome.DeadLettered {
		deadLettered = 1
	}
	payload, err := protocol.EncodeNackResponse(protocol.NackResponse{
		Attempt:         outcome.Attempt,
		MaxRetries:      outcome.MaxRetries,
		RetryAfterMs:    outcome.RetryAfterMs,
		WillRetry:       willRetry,
		DeadLettered:    deadLettered,
		CommittedOffset: outcome.CommittedOffset,
	})
	if err != nil {
		return protocol.NewResponse(f, errEnvelope(protocol.StatusInternalError, "encode response failed")), false
	}
	return protocol.NewResponse(f, protocol.Envelope{Status: protocol.StatusOK, Payload: payload}), false
}

func headersFromMap(m map[string][]byte) []protocol.Header {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]protocol.Header, 0, len(keys))
	for _, k := range keys {
		out = append(out, protocol.Header{Key: k, Value: m[k]})
	}
	return out
}

func errEnvelope(status protocol.Status, message string) protocol.Envelope {
	return protocol.Envelope{Status: status, Message: message}
}

func statusForError(err error) protocol.Status {
	switch {
	case err == nil:
		return protocol.StatusOK
	case errors.Is(err, broker.ErrBrokerNotRunning):
		return protocol.StatusNotRunning
	case errors.Is(err, broker.ErrTopicNotFound):
		return protocol.StatusTopicNotFound
	case errors.Is(err, broker.ErrTopicExists):
		return protocol.StatusTopicAlreadyExists
	case errors.Is(err, broker.ErrInvalidPartition):
		return protocol.StatusInvalidPartition
	case errors.Is(err, broker.ErrInvalidAckOffset):
		return protocol.StatusInvalidAckOffset
	case errors.Is(err, broker.ErrInvalidNackMessage):
		return protocol.StatusInvalidRequest
	case errors.Is(err, broker.ErrPartitionOwnedByOther):
		return protocol.StatusPartitionOwnedByOther
	case errors.Is(err, broker.ErrNotPartitionOwner):
		return protocol.StatusNotPartitionOwner
	case errors.Is(err, broker.ErrMessageTooLarge):
		return protocol.StatusMessageTooLarge
	case errors.Is(err, broker.ErrStorageFailure):
		return protocol.StatusStorageError
	case errors.Is(err, model.ErrInvalidTopicName):
		return protocol.StatusInvalidTopic
	case errors.Is(err, model.ErrInvalidGroupName):
		return protocol.StatusInvalidRequest
	case errors.Is(err, model.ErrInvalidPartitionCount):
		return protocol.StatusInvalidPartition
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return protocol.StatusTimeout
	default:
		return protocol.StatusInternalError
	}
}
