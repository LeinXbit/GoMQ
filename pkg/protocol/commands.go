package protocol

import "fmt"

// Command is a protocol command code.
type Command uint16

const (
	CmdConnect   Command = 0x0001
	CmdPublish   Command = 0x0002
	CmdFetch     Command = 0x0003
	CmdAck       Command = 0x0004
	CmdNack      Command = 0x0005
	CmdHeartbeat Command = 0x0006
	CmdPing      Command = 0x0007
	CmdError     Command = 0x00FF
)

// String returns a stable command name.
func (c Command) String() string {
	switch c {
	case CmdConnect:
		return "CONNECT"
	case CmdPublish:
		return "PUBLISH"
	case CmdFetch:
		return "FETCH"
	case CmdAck:
		return "ACK"
	case CmdNack:
		return "NACK"
	case CmdHeartbeat:
		return "HEARTBEAT"
	case CmdPing:
		return "PING"
	case CmdError:
		return "ERROR"
	default:
		return fmt.Sprintf("UNKNOWN(0x%04X)", uint16(c))
	}
}

// Known reports whether c is a command defined by protocol v1.
func (c Command) Known() bool {
	switch c {
	case CmdConnect, CmdPublish, CmdFetch, CmdAck, CmdNack, CmdHeartbeat, CmdPing, CmdError:
		return true
	default:
		return false
	}
}

// Status is a response status code.
type Status uint16

const (
	StatusOK                    Status = 0
	StatusInvalidRequest        Status = 1
	StatusInvalidFrame          Status = 2
	StatusUnsupportedVersion    Status = 3
	StatusFrameTooLarge         Status = 4
	StatusUnknownCommand        Status = 5
	StatusNotConnected          Status = 6
	StatusAlreadyConnected      Status = 7
	StatusInvalidTopic          Status = 8
	StatusTopicNotFound         Status = 9
	StatusTopicAlreadyExists    Status = 10
	StatusInvalidPartition      Status = 11
	StatusPartitionOwnedByOther Status = 12
	StatusNotPartitionOwner     Status = 13
	StatusOffsetOutOfRange      Status = 14
	StatusInvalidAckOffset      Status = 15
	StatusMessageTooLarge       Status = 16
	StatusStorageError          Status = 17
	StatusInternalError         Status = 18
	StatusTimeout               Status = 19
	StatusNotRunning            Status = 20
	StatusNotImplemented        Status = 21
)

// String returns a stable status name.
func (s Status) String() string {
	switch s {
	case StatusOK:
		return "OK"
	case StatusInvalidRequest:
		return "INVALID_REQUEST"
	case StatusInvalidFrame:
		return "INVALID_FRAME"
	case StatusUnsupportedVersion:
		return "UNSUPPORTED_VERSION"
	case StatusFrameTooLarge:
		return "FRAME_TOO_LARGE"
	case StatusUnknownCommand:
		return "UNKNOWN_COMMAND"
	case StatusNotConnected:
		return "NOT_CONNECTED"
	case StatusAlreadyConnected:
		return "ALREADY_CONNECTED"
	case StatusInvalidTopic:
		return "INVALID_TOPIC"
	case StatusTopicNotFound:
		return "TOPIC_NOT_FOUND"
	case StatusTopicAlreadyExists:
		return "TOPIC_ALREADY_EXISTS"
	case StatusInvalidPartition:
		return "INVALID_PARTITION"
	case StatusPartitionOwnedByOther:
		return "PARTITION_OWNED_BY_OTHER"
	case StatusNotPartitionOwner:
		return "NOT_PARTITION_OWNER"
	case StatusOffsetOutOfRange:
		return "OFFSET_OUT_OF_RANGE"
	case StatusInvalidAckOffset:
		return "INVALID_ACK_OFFSET"
	case StatusMessageTooLarge:
		return "MESSAGE_TOO_LARGE"
	case StatusStorageError:
		return "STORAGE_ERROR"
	case StatusInternalError:
		return "INTERNAL_ERROR"
	case StatusTimeout:
		return "TIMEOUT"
	case StatusNotRunning:
		return "NOT_RUNNING"
	case StatusNotImplemented:
		return "NOT_IMPLEMENTED"
	default:
		return fmt.Sprintf("STATUS_%d", uint16(s))
	}
}

// StatusError is returned by the client SDK when the server responds with a non-OK status.
type StatusError struct {
	Status  Status
	Message string
}

func (e *StatusError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("server returned %s: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("server returned %s", e.Status)
}

// Envelope is the common response body: status, message, optional payload.
type Envelope struct {
	Status  Status
	Message string
	Payload []byte
}

// EncodeEnvelope serializes a response envelope, appending payload verbatim.
func EncodeEnvelope(env Envelope) []byte {
	w := NewWriter()
	w.WriteU16(uint16(env.Status))
	w.WriteString(env.Message)
	return append(w.Bytes(), env.Payload...)
}

// DecodeEnvelope parses a response envelope and returns the remaining payload slice.
func DecodeEnvelope(body []byte) (Envelope, error) {
	r := NewReader(body)
	env := Envelope{
		Status:  Status(r.U16()),
		Message: r.String(),
	}
	if err := r.Err(); err != nil {
		return Envelope{}, err
	}
	env.Payload = r.Rest()
	return env, nil
}

// --- CONNECT ---

type ConnectRequest struct {
	ClientID   string
	Role       uint8
	ClientInfo string
}

const (
	RoleProducer uint8 = 0
	RoleConsumer uint8 = 1
	RoleBoth     uint8 = 2
)

type ConnectResponse struct {
	BrokerID            uint32
	ServerVersion       string
	SessionTimeoutMs    uint32
	VisibilityTimeoutMs uint32
	MaxMessageSize      uint32
	MaxFrameSize        uint32
}

func EncodeConnectRequest(req ConnectRequest) ([]byte, error) {
	w := NewWriter()
	w.WriteString(req.ClientID)
	w.WriteU8(req.Role)
	w.WriteString(req.ClientInfo)
	return w.Bytes(), w.Err()
}

func DecodeConnectRequest(body []byte) (ConnectRequest, error) {
	r := NewReader(body)
	var req ConnectRequest
	req.ClientID = r.String()
	req.Role = r.U8()
	req.ClientInfo = r.String()
	if err := r.RequireDone(); err != nil {
		return ConnectRequest{}, err
	}
	return req, nil
}

func EncodeConnectResponse(resp ConnectResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteU32(resp.BrokerID)
	w.WriteString(resp.ServerVersion)
	w.WriteU32(resp.SessionTimeoutMs)
	w.WriteU32(resp.VisibilityTimeoutMs)
	w.WriteU32(resp.MaxMessageSize)
	w.WriteU32(resp.MaxFrameSize)
	return w.Bytes(), w.Err()
}

func DecodeConnectResponse(payload []byte) (ConnectResponse, error) {
	r := NewReader(payload)
	var resp ConnectResponse
	resp.BrokerID = r.U32()
	resp.ServerVersion = r.String()
	resp.SessionTimeoutMs = r.U32()
	resp.VisibilityTimeoutMs = r.U32()
	resp.MaxMessageSize = r.U32()
	resp.MaxFrameSize = r.U32()
	if err := r.Err(); err != nil {
		return ConnectResponse{}, err
	}
	return resp, nil
}

// --- PUBLISH ---

type PublishRecord struct {
	Topic     string
	Partition int32 // >= 0 explicit; -1 route by key
	MessageID []byte
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp int64 // Unix ms; 0 = broker assigns
}

type PublishRequest struct {
	Records []PublishRecord
}

type PublishResult struct {
	Status    Status
	Partition int32
	Offset    uint64
	Timestamp int64
}

type PublishResponse struct {
	Results []PublishResult
}

func EncodePublishRequest(req PublishRequest) ([]byte, error) {
	w := NewWriter()
	w.WriteU32(uint32(len(req.Records)))
	for _, rec := range req.Records {
		w.WriteString(rec.Topic)
		w.WriteI32(rec.Partition)
		w.WriteBytes(rec.MessageID)
		w.WriteBytes(rec.Key)
		w.WriteBytes(rec.Value)
		w.WriteHeaders(rec.Headers)
		w.WriteI64(rec.Timestamp)
	}
	return w.Bytes(), w.Err()
}

func DecodePublishRequest(body []byte) (PublishRequest, error) {
	r := NewReader(body)
	count := r.U32()
	if r.Err() != nil {
		return PublishRequest{}, r.Err()
	}
	if count == 0 || count > MaxBatchCount {
		return PublishRequest{}, fmt.Errorf("%w: publish count %d out of range [1,%d]", ErrMalformed, count, MaxBatchCount)
	}
	records := make([]PublishRecord, 0, count)
	for i := uint32(0); i < count; i++ {
		if r.Err() != nil {
			break
		}
		rec := PublishRecord{
			Topic:     r.String(),
			Partition: r.I32(),
			MessageID: r.Bytes(),
			Key:       r.Bytes(),
			Value:     r.Bytes(),
			Headers:   r.Headers(),
			Timestamp: r.I64(),
		}
		records = append(records, rec)
	}
	if err := r.RequireDone(); err != nil {
		return PublishRequest{}, err
	}
	return PublishRequest{Records: records}, nil
}

func EncodePublishResponse(resp PublishResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteU32(uint32(len(resp.Results)))
	for _, res := range resp.Results {
		w.WriteU16(uint16(res.Status))
		w.WriteI32(res.Partition)
		w.WriteU64(res.Offset)
		w.WriteI64(res.Timestamp)
	}
	return w.Bytes(), w.Err()
}

func DecodePublishResponse(payload []byte) (PublishResponse, error) {
	r := NewReader(payload)
	count := r.U32()
	if r.Err() != nil {
		return PublishResponse{}, r.Err()
	}
	if count > MaxBatchCount {
		return PublishResponse{}, fmt.Errorf("%w: publish result count %d exceeds %d", ErrMalformed, count, MaxBatchCount)
	}
	results := make([]PublishResult, 0, count)
	for i := uint32(0); i < count; i++ {
		if r.Err() != nil {
			break
		}
		results = append(results, PublishResult{
			Status:    Status(r.U16()),
			Partition: r.I32(),
			Offset:    r.U64(),
			Timestamp: r.I64(),
		})
	}
	if err := r.Err(); err != nil {
		return PublishResponse{}, err
	}
	return PublishResponse{Results: results}, nil
}

// --- FETCH ---

type FetchRequest struct {
	Group         string
	Topic         string
	Partition     int32
	MaxCount      uint32
	MaxBytes      uint32
	WaitTimeoutMs uint32
}

type FetchRecord struct {
	Offset    uint64
	Timestamp int64
	Attempt   uint16
	MessageID []byte
	Key       []byte
	Value     []byte
	Headers   []Header
}

type FetchResponse struct {
	CommittedOffset uint64
	HighWatermark   uint64
	Messages        []FetchRecord
}

func EncodeFetchRequest(req FetchRequest) ([]byte, error) {
	w := NewWriter()
	w.WriteString(req.Group)
	w.WriteString(req.Topic)
	w.WriteI32(req.Partition)
	w.WriteU32(req.MaxCount)
	w.WriteU32(req.MaxBytes)
	w.WriteU32(req.WaitTimeoutMs)
	return w.Bytes(), w.Err()
}

func DecodeFetchRequest(body []byte) (FetchRequest, error) {
	r := NewReader(body)
	var req FetchRequest
	req.Group = r.String()
	req.Topic = r.String()
	req.Partition = r.I32()
	req.MaxCount = r.U32()
	req.MaxBytes = r.U32()
	req.WaitTimeoutMs = r.U32()
	if err := r.RequireDone(); err != nil {
		return FetchRequest{}, err
	}
	return req, nil
}

func EncodeFetchResponse(resp FetchResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteU64(resp.CommittedOffset)
	w.WriteU64(resp.HighWatermark)
	w.WriteU32(uint32(len(resp.Messages)))
	for _, msg := range resp.Messages {
		w.WriteU64(msg.Offset)
		w.WriteI64(msg.Timestamp)
		w.WriteU16(msg.Attempt)
		w.WriteBytes(msg.MessageID)
		w.WriteBytes(msg.Key)
		w.WriteBytes(msg.Value)
		w.WriteHeaders(msg.Headers)
	}
	return w.Bytes(), w.Err()
}

func DecodeFetchResponse(payload []byte) (FetchResponse, error) {
	r := NewReader(payload)
	var resp FetchResponse
	resp.CommittedOffset = r.U64()
	resp.HighWatermark = r.U64()
	count := r.U32()
	if r.Err() != nil {
		return FetchResponse{}, r.Err()
	}
	resp.Messages = make([]FetchRecord, 0, minInt(int(count), 1024))
	for i := uint32(0); i < count; i++ {
		if r.Err() != nil {
			break
		}
		resp.Messages = append(resp.Messages, FetchRecord{
			Offset:    r.U64(),
			Timestamp: r.I64(),
			Attempt:   r.U16(),
			MessageID: r.Bytes(),
			Key:       r.Bytes(),
			Value:     r.Bytes(),
			Headers:   r.Headers(),
		})
	}
	if err := r.Err(); err != nil {
		return FetchResponse{}, err
	}
	return resp, nil
}

// --- ACK ---

type AckRequest struct {
	Group     string
	Topic     string
	Partition int32
	Offsets   []uint64
}

type AckResponse struct {
	CommittedOffset uint64
}

func EncodeAckRequest(req AckRequest) ([]byte, error) {
	w := NewWriter()
	w.WriteString(req.Group)
	w.WriteString(req.Topic)
	w.WriteI32(req.Partition)
	w.WriteU32(uint32(len(req.Offsets)))
	for _, off := range req.Offsets {
		w.WriteU64(off)
	}
	return w.Bytes(), w.Err()
}

func DecodeAckRequest(body []byte) (AckRequest, error) {
	r := NewReader(body)
	var req AckRequest
	req.Group = r.String()
	req.Topic = r.String()
	req.Partition = r.I32()
	count := r.U32()
	if r.Err() != nil {
		return AckRequest{}, r.Err()
	}
	if count == 0 || count > MaxBatchCount {
		return AckRequest{}, fmt.Errorf("%w: ack count %d out of range [1,%d]", ErrMalformed, count, MaxBatchCount)
	}
	req.Offsets = make([]uint64, 0, count)
	for i := uint32(0); i < count; i++ {
		if r.Err() != nil {
			break
		}
		req.Offsets = append(req.Offsets, r.U64())
	}
	if err := r.RequireDone(); err != nil {
		return AckRequest{}, err
	}
	return req, nil
}

func EncodeAckResponse(resp AckResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteU64(resp.CommittedOffset)
	return w.Bytes(), w.Err()
}

func DecodeAckResponse(payload []byte) (AckResponse, error) {
	r := NewReader(payload)
	var resp AckResponse
	resp.CommittedOffset = r.U64()
	if err := r.Err(); err != nil {
		return AckResponse{}, err
	}
	return resp, nil
}

// --- NACK ---

type NackRequest struct {
	Group        string
	Topic        string
	Partition    int32
	Offset       uint64
	ErrorMessage string
}

type NackResponse struct {
	Attempt         uint16
	MaxRetries      uint16
	RetryAfterMs    uint32
	WillRetry       uint8
	DeadLettered    uint8
	CommittedOffset uint64
}

func EncodeNackRequest(req NackRequest) ([]byte, error) {
	w := NewWriter()
	w.WriteString(req.Group)
	w.WriteString(req.Topic)
	w.WriteI32(req.Partition)
	w.WriteU64(req.Offset)
	w.WriteString(req.ErrorMessage)
	return w.Bytes(), w.Err()
}

func DecodeNackRequest(body []byte) (NackRequest, error) {
	r := NewReader(body)
	var req NackRequest
	req.Group = r.String()
	req.Topic = r.String()
	req.Partition = r.I32()
	req.Offset = r.U64()
	req.ErrorMessage = r.String()
	if err := r.RequireDone(); err != nil {
		return NackRequest{}, err
	}
	return req, nil
}

func EncodeNackResponse(resp NackResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteU16(resp.Attempt)
	w.WriteU16(resp.MaxRetries)
	w.WriteU32(resp.RetryAfterMs)
	w.WriteU8(resp.WillRetry)
	w.WriteU8(resp.DeadLettered)
	w.WriteU64(resp.CommittedOffset)
	return w.Bytes(), w.Err()
}

func DecodeNackResponse(payload []byte) (NackResponse, error) {
	r := NewReader(payload)
	var resp NackResponse
	resp.Attempt = r.U16()
	resp.MaxRetries = r.U16()
	resp.RetryAfterMs = r.U32()
	resp.WillRetry = r.U8()
	resp.DeadLettered = r.U8()
	resp.CommittedOffset = r.U64()
	if err := r.Err(); err != nil {
		return NackResponse{}, err
	}
	return resp, nil
}

// --- HEARTBEAT ---

type HeartbeatResponse struct {
	ServerTimeMs int64
}

func EncodeHeartbeatResponse(resp HeartbeatResponse) ([]byte, error) {
	w := NewWriter()
	w.WriteI64(resp.ServerTimeMs)
	return w.Bytes(), w.Err()
}

func DecodeHeartbeatResponse(payload []byte) (HeartbeatResponse, error) {
	r := NewReader(payload)
	var resp HeartbeatResponse
	resp.ServerTimeMs = r.I64()
	if err := r.Err(); err != nil {
		return HeartbeatResponse{}, err
	}
	return resp, nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
