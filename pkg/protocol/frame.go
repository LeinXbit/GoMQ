// Package protocol implements the GoMQ v1 binary wire protocol: frame codec,
// status codes, and command body encoding/decoding shared by client and server.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// Protocol constants frozen by docs/protocol.md.
const (
	Magic         = "GMQ1"
	Version uint8 = 1

	HeaderSize    = 18
	CRCSize       = 4
	FrameOverhead = HeaderSize + CRCSize

	FrameTypeRequest  uint8 = 1
	FrameTypeResponse uint8 = 2

	MaxBatchCount    = 1000
	MaxRecordHeaders = 64
	MaxUserHeaders   = 48
	MaxNackErrorLen  = 512
	MaxHeaderKeyLen  = 64
	MaxMessageIDLen  = 256
	MaxWaitTimeoutMs = 30000
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrInvalidMagic indicates a frame with a bad magic number.
	ErrInvalidMagic = errors.New("protocol: invalid magic")
	// ErrUnsupportedVersion indicates an unsupported protocol version.
	ErrUnsupportedVersion = errors.New("protocol: unsupported version")
	// ErrFrameTooLarge indicates a frame exceeding the negotiated limit.
	ErrFrameTooLarge = errors.New("protocol: frame too large")
	// ErrCRCMismatch indicates a frame checksum failure.
	ErrCRCMismatch = errors.New("protocol: crc mismatch")
	// ErrInvalidFrameType indicates an unknown frame type.
	ErrInvalidFrameType = errors.New("protocol: invalid frame type")
	// ErrMalformed indicates malformed body encoding or invalid field values.
	ErrMalformed = errors.New("protocol: malformed body")
)

// FrameReadError wraps a protocol-level frame error with request context so a
// server can reply with an ERROR frame before closing the connection.
type FrameReadError struct {
	Kind      error
	Detail    string
	RequestID uint32
	Version   uint8
}

func (e *FrameReadError) Error() string {
	if e.Detail == "" {
		return e.Kind.Error()
	}
	return fmt.Sprintf("%s: %s", e.Kind, e.Detail)
}

// Unwrap allows errors.Is(err, ErrFrameTooLarge) etc.
func (e *FrameReadError) Unwrap() error { return e.Kind }

// Frame is one protocol frame (header fields plus body).
type Frame struct {
	Version   uint8
	Type      uint8
	Command   Command
	Flags     uint16
	RequestID uint32
	Body      []byte
}

// MaxFrameSize derives the total frame limit from broker.max_message_size.
func MaxFrameSize(maxMessageSize int64) int {
	if maxMessageSize < 0 {
		maxMessageSize = 0
	}
	return int(maxMessageSize + 64*1024)
}

// ReadFrame reads exactly one frame from r. maxFrameSize is the maximum total
// frame size (header + body + crc) and must be positive.
func ReadFrame(r io.Reader, maxFrameSize int) (*Frame, error) {
	if maxFrameSize <= 0 {
		return nil, fmt.Errorf("%w: non-positive max frame size %d", ErrFrameTooLarge, maxFrameSize)
	}
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	version := hdr[4]
	requestID := binary.BigEndian.Uint32(hdr[10:14])

	if string(hdr[0:4]) != Magic {
		return nil, &FrameReadError{
			Kind:      ErrInvalidMagic,
			Detail:    "magic mismatch",
			RequestID: requestID,
			Version:   version,
		}
	}
	if version != Version {
		return nil, &FrameReadError{
			Kind:      ErrUnsupportedVersion,
			Detail:    fmt.Sprintf("version %d", version),
			RequestID: requestID,
			Version:   version,
		}
	}
	frameType := hdr[5]
	if frameType != FrameTypeRequest && frameType != FrameTypeResponse {
		return nil, &FrameReadError{
			Kind:      ErrInvalidFrameType,
			Detail:    fmt.Sprintf("frame type %d", frameType),
			RequestID: requestID,
			Version:   version,
		}
	}
	bodyLen := binary.BigEndian.Uint32(hdr[14:18])
	total := int64(HeaderSize) + int64(bodyLen) + int64(CRCSize)
	if total > int64(maxFrameSize) {
		return nil, &FrameReadError{
			Kind:      ErrFrameTooLarge,
			Detail:    fmt.Sprintf("frame length %d exceeds max %d", total, maxFrameSize),
			RequestID: requestID,
			Version:   version,
		}
	}

	body := make([]byte, int(bodyLen))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	var crcBuf [CRCSize]byte
	if _, err := io.ReadFull(r, crcBuf[:]); err != nil {
		return nil, err
	}
	sum := crc32.Update(0, crcTable, hdr[:])
	sum = crc32.Update(sum, crcTable, body)
	if binary.BigEndian.Uint32(crcBuf[:]) != sum {
		return nil, &FrameReadError{
			Kind:      ErrCRCMismatch,
			Detail:    "crc32c mismatch",
			RequestID: requestID,
			Version:   version,
		}
	}
	return &Frame{
		Version:   version,
		Type:      frameType,
		Command:   Command(binary.BigEndian.Uint16(hdr[6:8])),
		Flags:     binary.BigEndian.Uint16(hdr[8:10]),
		RequestID: requestID,
		Body:      body,
	}, nil
}

// Encode serializes a frame into wire bytes including CRC32C.
func Encode(f *Frame) ([]byte, error) {
	if f == nil {
		return nil, errors.New("protocol: nil frame")
	}
	if uint64(len(f.Body)) > uint64(^uint32(0)) {
		return nil, ErrFrameTooLarge
	}
	total := HeaderSize + len(f.Body) + CRCSize
	out := make([]byte, total)
	copy(out[0:4], Magic)
	out[4] = f.Version
	out[5] = f.Type
	binary.BigEndian.PutUint16(out[6:8], uint16(f.Command))
	binary.BigEndian.PutUint16(out[8:10], f.Flags)
	binary.BigEndian.PutUint32(out[10:14], f.RequestID)
	binary.BigEndian.PutUint32(out[14:18], uint32(len(f.Body)))
	copy(out[HeaderSize:HeaderSize+len(f.Body)], f.Body)
	sum := crc32.Checksum(out[:HeaderSize+len(f.Body)], crcTable)
	binary.BigEndian.PutUint32(out[HeaderSize+len(f.Body):], sum)
	return out, nil
}

// WriteFrame encodes and writes a complete frame, handling short writes.
func WriteFrame(w io.Writer, f *Frame) error {
	raw, err := Encode(f)
	if err != nil {
		return err
	}
	for len(raw) > 0 {
		n, err := w.Write(raw)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		raw = raw[n:]
	}
	return nil
}

// NewResponse builds a normal response frame echoing the request's command and ID.
func NewResponse(req *Frame, env Envelope) *Frame {
	return &Frame{
		Version:   Version,
		Type:      FrameTypeResponse,
		Command:   req.Command,
		RequestID: req.RequestID,
		Body:      EncodeEnvelope(env),
	}
}

// NewErrorFrame builds an ERROR (0x00FF) response frame.
func NewErrorFrame(requestID uint32, status Status, message string) *Frame {
	return &Frame{
		Version:   Version,
		Type:      FrameTypeResponse,
		Command:   CmdError,
		RequestID: requestID,
		Body:      EncodeEnvelope(Envelope{Status: status, Message: message}),
	}
}
