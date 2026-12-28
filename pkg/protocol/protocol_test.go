package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestFrameEncodeWireLayout(t *testing.T) {
	f := &Frame{
		Version:   Version,
		Type:      FrameTypeRequest,
		Command:   CmdPublish,
		Flags:     0x1234,
		RequestID: 0x01020304,
		Body:      []byte("abc"),
	}
	raw, err := Encode(f)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(raw) != FrameOverhead+3 {
		t.Fatalf("len(raw) = %d, want %d", len(raw), FrameOverhead+3)
	}
	if got := string(raw[0:4]); got != Magic {
		t.Fatalf("magic = %q, want %q", got, Magic)
	}
	if raw[4] != Version || raw[5] != FrameTypeRequest {
		t.Fatalf("version/type = %d/%d", raw[4], raw[5])
	}
	if got := binary.BigEndian.Uint16(raw[6:8]); got != uint16(CmdPublish) {
		t.Fatalf("command = %#x", got)
	}
	if got := binary.BigEndian.Uint16(raw[8:10]); got != 0x1234 {
		t.Fatalf("flags = %#x", got)
	}
	if got := binary.BigEndian.Uint32(raw[10:14]); got != 0x01020304 {
		t.Fatalf("request id = %#x", got)
	}
	if got := binary.BigEndian.Uint32(raw[14:18]); got != 3 {
		t.Fatalf("body len = %d", got)
	}
	if string(raw[18:21]) != "abc" {
		t.Fatalf("body = %q", raw[18:21])
	}
	wantCRC := crc32.Checksum(raw[:HeaderSize+3], crc32.MakeTable(crc32.Castagnoli))
	if got := binary.BigEndian.Uint32(raw[21:25]); got != wantCRC {
		t.Fatalf("crc = %#x, want %#x", got, wantCRC)
	}

	decoded, err := ReadFrame(bytes.NewReader(raw), 1024)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if !reflect.DeepEqual(decoded, f) {
		t.Fatalf("decoded = %+v, want %+v", decoded, f)
	}
}

func TestReadFrameErrors(t *testing.T) {
	valid, err := Encode(&Frame{
		Version:   Version,
		Type:      FrameTypeRequest,
		Command:   CmdPing,
		RequestID: 42,
		Body:      []byte("payload"),
	})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	withHeader := func(mutate func(hdr []byte)) []byte {
		buf := append([]byte(nil), valid[:HeaderSize]...)
		mutate(buf)
		return buf
	}

	tests := []struct {
		name    string
		raw     []byte
		max     int
		wantIs  error
		wantReq uint32
	}{
		{
			name:    "invalid magic",
			raw:     withHeader(func(b []byte) { b[0] = 'X' }),
			max:     1024,
			wantIs:  ErrInvalidMagic,
			wantReq: 42,
		},
		{
			name:    "unsupported version",
			raw:     withHeader(func(b []byte) { b[4] = 2 }),
			max:     1024,
			wantIs:  ErrUnsupportedVersion,
			wantReq: 42,
		},
		{
			name:    "invalid frame type",
			raw:     withHeader(func(b []byte) { b[5] = 9 }),
			max:     1024,
			wantIs:  ErrInvalidFrameType,
			wantReq: 42,
		},
		{
			name: "frame too large",
			raw: withHeader(func(b []byte) {
				binary.BigEndian.PutUint32(b[14:18], 500)
			}),
			max:     100,
			wantIs:  ErrFrameTooLarge,
			wantReq: 42,
		},
		{
			name: "crc mismatch",
			raw: func() []byte {
				b := append([]byte(nil), valid...)
				b[len(b)-1] ^= 0xff
				return b
			}(),
			max:     1024,
			wantIs:  ErrCRCMismatch,
			wantReq: 42,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadFrame(bytes.NewReader(tc.raw), tc.max)
			if !errors.Is(err, tc.wantIs) {
				t.Fatalf("err = %v, want errors.Is(%v)", err, tc.wantIs)
			}
			var ferr *FrameReadError
			if !errors.As(err, &ferr) {
				t.Fatalf("err type = %T, want *FrameReadError", err)
			}
			if ferr.RequestID != tc.wantReq {
				t.Fatalf("RequestID = %d, want %d", ferr.RequestID, tc.wantReq)
			}
		})
	}

	t.Run("truncated header", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader(valid[:10]), 1024)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
		}
	})
	t.Run("truncated body", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader(valid[:HeaderSize+2]), 1024)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
		}
	})
	t.Run("non-positive max frame size", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader(valid), 0)
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("err = %v, want ErrFrameTooLarge", err)
		}
	})
}

type oneByteWriter struct {
	buf bytes.Buffer
}

func (w *oneByteWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.buf.WriteByte(p[0])
	return 1, nil
}

func TestWriteFrameHandlesShortWrites(t *testing.T) {
	f := &Frame{Version: Version, Type: FrameTypeRequest, Command: CmdPing, RequestID: 7, Body: []byte("hello")}
	w := &oneByteWriter{}
	if err := WriteFrame(w, f); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	got, err := ReadFrame(bytes.NewReader(w.buf.Bytes()), 1024)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if !reflect.DeepEqual(got, f) {
		t.Fatalf("got %+v, want %+v", got, f)
	}
	if err := WriteFrame(w, nil); err == nil {
		t.Fatal("WriteFrame(nil) error = nil, want error")
	}
}

func TestCodecPrimitivesRoundTrip(t *testing.T) {
	w := NewWriter()
	w.WriteU8(0xAB)
	w.WriteU16(0x1234)
	w.WriteU32(0xDEADBEEF)
	w.WriteU64(0x0102030405060708)
	w.WriteI32(-12345)
	w.WriteI64(-9876543210)
	w.WriteString("hello-中文")
	w.WriteBytes([]byte{0x00, 0x01, 0xFF})
	w.WriteBytes(nil)
	w.WriteHeaders([]Header{
		{Key: "alpha", Value: []byte("1")},
		{Key: "beta", Value: []byte{}},
	})
	if err := w.Err(); err != nil {
		t.Fatalf("writer err = %v", err)
	}

	r := NewReader(w.Bytes())
	if got := r.U8(); got != 0xAB {
		t.Fatalf("U8 = %#x", got)
	}
	if got := r.U16(); got != 0x1234 {
		t.Fatalf("U16 = %#x", got)
	}
	if got := r.U32(); got != 0xDEADBEEF {
		t.Fatalf("U32 = %#x", got)
	}
	if got := r.U64(); got != 0x0102030405060708 {
		t.Fatalf("U64 = %#x", got)
	}
	if got := r.I32(); got != -12345 {
		t.Fatalf("I32 = %d", got)
	}
	if got := r.I64(); got != -9876543210 {
		t.Fatalf("I64 = %d", got)
	}
	if got := r.String(); got != "hello-中文" {
		t.Fatalf("String = %q", got)
	}
	if got := r.Bytes(); !bytes.Equal(got, []byte{0x00, 0x01, 0xFF}) {
		t.Fatalf("Bytes = %v", got)
	}
	if got := r.Bytes(); got == nil || len(got) != 0 {
		t.Fatalf("empty Bytes = %#v, want non-nil empty or nil", got)
	}
	hs := r.Headers()
	wantHeaders := []Header{
		{Key: "alpha", Value: []byte("1")},
		{Key: "beta", Value: []byte{}},
	}
	if !reflect.DeepEqual(hs, wantHeaders) {
		t.Fatalf("Headers = %+v, want %+v", hs, wantHeaders)
	}
	if err := r.RequireDone(); err != nil {
		t.Fatalf("RequireDone: %v", err)
	}
}

func encodeHeaderList(count uint16, entries ...Header) []byte {
	w := NewWriter()
	w.WriteU16(count)
	for _, h := range entries {
		w.WriteString(h.Key)
		w.WriteBytes(h.Value)
	}
	return w.Bytes()
}

func TestCodecHeaderValidation(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{
			name: "too many headers",
			data: encodeHeaderList(MaxRecordHeaders + 1),
		},
		{
			name: "empty key",
			data: encodeHeaderList(1, Header{Key: "", Value: []byte("v")}),
		},
		{
			name: "key too long",
			data: encodeHeaderList(1, Header{Key: strings.Repeat("k", MaxHeaderKeyLen+1), Value: []byte("v")}),
		},
		{
			name: "duplicate key",
			data: encodeHeaderList(2,
				Header{Key: "dup", Value: []byte("1")},
				Header{Key: "dup", Value: []byte("2")},
			),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(tc.data)
			_ = r.Headers()
			if !errors.Is(r.Err(), ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", r.Err())
			}
		})
	}
}

func TestReaderAndWriterErrors(t *testing.T) {
	t.Run("reader truncated fixed int", func(t *testing.T) {
		r := NewReader([]byte{0x01})
		_ = r.U32()
		if !errors.Is(r.Err(), ErrMalformed) {
			t.Fatalf("err = %v, want ErrMalformed", r.Err())
		}
	})
	t.Run("reader bytes length beyond data", func(t *testing.T) {
		data := make([]byte, 4)
		binary.BigEndian.PutUint32(data, 10)
		r := NewReader(data)
		_ = r.Bytes()
		if !errors.Is(r.Err(), ErrMalformed) {
			t.Fatalf("err = %v, want ErrMalformed", r.Err())
		}
	})
	t.Run("reader string length beyond data", func(t *testing.T) {
		r := NewReader([]byte{0x00, 0x05, 'a'})
		_ = r.String()
		if !errors.Is(r.Err(), ErrMalformed) {
			t.Fatalf("err = %v, want ErrMalformed", r.Err())
		}
	})
	t.Run("trailing bytes", func(t *testing.T) {
		r := NewReader([]byte{1, 2, 3})
		if r.Remaining() != 3 {
			t.Fatalf("Remaining = %d", r.Remaining())
		}
		if !errors.Is(r.RequireDone(), ErrMalformed) {
			t.Fatal("RequireDone should reject trailing bytes")
		}
	})
	t.Run("writer string too long", func(t *testing.T) {
		w := NewWriter()
		w.WriteString(strings.Repeat("x", 65536))
		if !errors.Is(w.Err(), ErrMalformed) {
			t.Fatalf("err = %v, want ErrMalformed", w.Err())
		}
	})
	t.Run("writer too many headers", func(t *testing.T) {
		w := NewWriter()
		w.WriteHeaders(make([]Header, MaxRecordHeaders+1))
		if !errors.Is(w.Err(), ErrMalformed) {
			t.Fatalf("err = %v, want ErrMalformed", w.Err())
		}
	})
}

func TestEnvelope(t *testing.T) {
	env := Envelope{Status: StatusInvalidTopic, Message: "bad topic", Payload: []byte{9, 8, 7}}
	body := EncodeEnvelope(env)
	got, err := DecodeEnvelope(body)
	if err != nil {
		t.Fatalf("DecodeEnvelope: %v", err)
	}
	if !reflect.DeepEqual(got, env) {
		t.Fatalf("got %+v, want %+v", got, env)
	}
	if _, err := DecodeEnvelope([]byte{0x01}); !errors.Is(err, ErrMalformed) {
		t.Fatalf("truncated envelope err = %v, want ErrMalformed", err)
	}
}

func TestConnectRoundTrip(t *testing.T) {
	req := ConnectRequest{ClientID: "client-1", Role: RoleConsumer, ClientInfo: "test-sdk"}
	body, err := EncodeConnectRequest(req)
	if err != nil {
		t.Fatalf("EncodeConnectRequest: %v", err)
	}
	gotReq, err := DecodeConnectRequest(body)
	if err != nil {
		t.Fatalf("DecodeConnectRequest: %v", err)
	}
	if gotReq != req {
		t.Fatalf("req = %+v, want %+v", gotReq, req)
	}
	if _, err := DecodeConnectRequest(append(append([]byte(nil), body...), 0)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing byte err = %v, want ErrMalformed", err)
	}

	resp := ConnectResponse{
		BrokerID:            7,
		ServerVersion:       "v1.0.0-dev",
		SessionTimeoutMs:    30000,
		VisibilityTimeoutMs: 30000,
		MaxMessageSize:      1048576,
		MaxFrameSize:        1114112,
	}
	payload, err := EncodeConnectResponse(resp)
	if err != nil {
		t.Fatalf("EncodeConnectResponse: %v", err)
	}
	gotResp, err := DecodeConnectResponse(payload)
	if err != nil {
		t.Fatalf("DecodeConnectResponse: %v", err)
	}
	if gotResp != resp {
		t.Fatalf("resp = %+v, want %+v", gotResp, resp)
	}
}

func TestPublishRoundTrip(t *testing.T) {
	req := PublishRequest{Records: []PublishRecord{
		{
			Topic:     "orders",
			Partition: -1,
			MessageID: []byte("mid-1"),
			Key:       []byte("k1"),
			Value:     []byte("v1"),
			Headers:   []Header{{Key: "trace", Value: []byte("abc")}, {Key: "empty", Value: []byte{}}},
			Timestamp: 1700000000123,
		},
		{
			Topic:     "orders",
			Partition: 2,
			MessageID: []byte{},
			Key:       []byte{},
			Value:     []byte{},
			Headers:   []Header{},
			Timestamp: 0,
		},
	}}
	body, err := EncodePublishRequest(req)
	if err != nil {
		t.Fatalf("EncodePublishRequest: %v", err)
	}
	gotReq, err := DecodePublishRequest(body)
	if err != nil {
		t.Fatalf("DecodePublishRequest: %v", err)
	}
	if !reflect.DeepEqual(gotReq, req) {
		t.Fatalf("req = %#v, want %#v", gotReq, req)
	}
	if _, err := DecodePublishRequest(append(append([]byte(nil), body...), 0)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing byte err = %v, want ErrMalformed", err)
	}

	// Count validation.
	for _, count := range []uint32{0, MaxBatchCount + 1} {
		raw := make([]byte, 4)
		binary.BigEndian.PutUint32(raw, count)
		if _, err := DecodePublishRequest(raw); !errors.Is(err, ErrMalformed) {
			t.Fatalf("count %d err = %v, want ErrMalformed", count, err)
		}
	}

	resp := PublishResponse{Results: []PublishResult{
		{Status: StatusOK, Partition: 1, Offset: 5, Timestamp: 1700000000123},
		{Status: StatusInvalidTopic, Partition: -1, Offset: 0, Timestamp: 0},
	}}
	payload, err := EncodePublishResponse(resp)
	if err != nil {
		t.Fatalf("EncodePublishResponse: %v", err)
	}
	gotResp, err := DecodePublishResponse(payload)
	if err != nil {
		t.Fatalf("DecodePublishResponse: %v", err)
	}
	if !reflect.DeepEqual(gotResp, resp) {
		t.Fatalf("resp = %#v, want %#v", gotResp, resp)
	}
}

func TestFetchRoundTrip(t *testing.T) {
	req := FetchRequest{Group: "g1", Topic: "orders", Partition: 2, MaxCount: 10, MaxBytes: 4096, WaitTimeoutMs: 500}
	body, err := EncodeFetchRequest(req)
	if err != nil {
		t.Fatalf("EncodeFetchRequest: %v", err)
	}
	gotReq, err := DecodeFetchRequest(body)
	if err != nil {
		t.Fatalf("DecodeFetchRequest: %v", err)
	}
	if gotReq != req {
		t.Fatalf("req = %+v, want %+v", gotReq, req)
	}
	if _, err := DecodeFetchRequest(append(append([]byte(nil), body...), 9)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing byte err = %v, want ErrMalformed", err)
	}

	resp := FetchResponse{
		CommittedOffset: 5,
		HighWatermark:   9,
		Messages: []FetchRecord{
			{
				Offset:    5,
				Timestamp: 1700000000456,
				Attempt:   2,
				MessageID: []byte("m5"),
				Key:       []byte("k"),
				Value:     []byte("payload"),
				Headers:   []Header{{Key: "h", Value: []byte("v")}},
			},
			{Offset: 6, Timestamp: 1700000000789, MessageID: []byte{}, Key: []byte{}, Value: []byte{}, Headers: []Header{}},
		},
	}
	payload, err := EncodeFetchResponse(resp)
	if err != nil {
		t.Fatalf("EncodeFetchResponse: %v", err)
	}
	gotResp, err := DecodeFetchResponse(payload)
	if err != nil {
		t.Fatalf("DecodeFetchResponse: %v", err)
	}
	if !reflect.DeepEqual(gotResp, resp) {
		t.Fatalf("resp = %#v, want %#v", gotResp, resp)
	}
}

func TestAckRoundTrip(t *testing.T) {
	req := AckRequest{Group: "g1", Topic: "orders", Partition: 1, Offsets: []uint64{0, 1, 5}}
	body, err := EncodeAckRequest(req)
	if err != nil {
		t.Fatalf("EncodeAckRequest: %v", err)
	}
	gotReq, err := DecodeAckRequest(body)
	if err != nil {
		t.Fatalf("DecodeAckRequest: %v", err)
	}
	if !reflect.DeepEqual(gotReq, req) {
		t.Fatalf("req = %+v, want %+v", gotReq, req)
	}
	if _, err := DecodeAckRequest(append(append([]byte(nil), body...), 0)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing byte err = %v, want ErrMalformed", err)
	}

	// Zero offsets and too many offsets are malformed.
	w := NewWriter()
	w.WriteString("g")
	w.WriteString("t")
	w.WriteI32(0)
	w.WriteU32(0)
	if _, err := DecodeAckRequest(w.Bytes()); !errors.Is(err, ErrMalformed) {
		t.Fatalf("zero ack count err = %v, want ErrMalformed", err)
	}
	w = NewWriter()
	w.WriteString("g")
	w.WriteString("t")
	w.WriteI32(0)
	w.WriteU32(MaxBatchCount + 1)
	if _, err := DecodeAckRequest(w.Bytes()); !errors.Is(err, ErrMalformed) {
		t.Fatalf("large ack count err = %v, want ErrMalformed", err)
	}

	payload, err := EncodeAckResponse(AckResponse{CommittedOffset: 6})
	if err != nil {
		t.Fatalf("EncodeAckResponse: %v", err)
	}
	gotResp, err := DecodeAckResponse(payload)
	if err != nil {
		t.Fatalf("DecodeAckResponse: %v", err)
	}
	if gotResp.CommittedOffset != 6 {
		t.Fatalf("committed = %d, want 6", gotResp.CommittedOffset)
	}
}

func TestNackRoundTrip(t *testing.T) {
	req := NackRequest{Group: "g", Topic: "t", Partition: 3, Offset: 77, ErrorMessage: "boom"}
	body, err := EncodeNackRequest(req)
	if err != nil {
		t.Fatalf("EncodeNackRequest: %v", err)
	}
	gotReq, err := DecodeNackRequest(body)
	if err != nil {
		t.Fatalf("DecodeNackRequest: %v", err)
	}
	if gotReq != req {
		t.Fatalf("req = %+v, want %+v", gotReq, req)
	}
	if _, err := DecodeNackRequest(append(append([]byte(nil), body...), 1)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing byte err = %v, want ErrMalformed", err)
	}

	resp := NackResponse{Attempt: 2, MaxRetries: 3, RetryAfterMs: 2000, WillRetry: 1, DeadLettered: 0, CommittedOffset: 77}
	payload, err := EncodeNackResponse(resp)
	if err != nil {
		t.Fatalf("EncodeNackResponse: %v", err)
	}
	gotResp, err := DecodeNackResponse(payload)
	if err != nil {
		t.Fatalf("DecodeNackResponse: %v", err)
	}
	if gotResp != resp {
		t.Fatalf("resp = %+v, want %+v", gotResp, resp)
	}
}

func TestHeartbeatRoundTrip(t *testing.T) {
	payload, err := EncodeHeartbeatResponse(HeartbeatResponse{ServerTimeMs: 1700000000999})
	if err != nil {
		t.Fatalf("EncodeHeartbeatResponse: %v", err)
	}
	got, err := DecodeHeartbeatResponse(payload)
	if err != nil {
		t.Fatalf("DecodeHeartbeatResponse: %v", err)
	}
	if got.ServerTimeMs != 1700000000999 {
		t.Fatalf("ServerTimeMs = %d", got.ServerTimeMs)
	}
}

func TestCommandAndStatusStrings(t *testing.T) {
	if got := CmdError.String(); got != "ERROR" {
		t.Fatalf("CmdError.String = %q", got)
	}
	if got := Command(0x9999).String(); got != "UNKNOWN(0x9999)" {
		t.Fatalf("unknown command = %q", got)
	}
	if !CmdConnect.Known() || Command(0x9999).Known() {
		t.Fatal("Known mismatch")
	}
	if got := StatusNotImplemented.String(); got != "NOT_IMPLEMENTED" {
		t.Fatalf("StatusNotImplemented = %q", got)
	}
	if got := Status(99).String(); got != "STATUS_99" {
		t.Fatalf("unknown status = %q", got)
	}
	err := &StatusError{Status: StatusInvalidTopic, Message: "bad"}
	if got := err.Error(); got != "server returned INVALID_TOPIC: bad" {
		t.Fatalf("StatusError = %q", got)
	}
}

func TestNewResponseAndErrorFrame(t *testing.T) {
	req := &Frame{Version: Version, Type: FrameTypeRequest, Command: CmdFetch, RequestID: 11}
	resp := NewResponse(req, Envelope{Status: StatusOK, Payload: []byte{1, 2, 3}})
	if resp.Type != FrameTypeResponse || resp.Command != CmdFetch || resp.RequestID != 11 || resp.Version != Version {
		t.Fatalf("response header = %+v", resp)
	}
	env, err := DecodeEnvelope(resp.Body)
	if err != nil || env.Status != StatusOK || !bytes.Equal(env.Payload, []byte{1, 2, 3}) {
		t.Fatalf("response envelope = %+v, err = %v", env, err)
	}

	errFrame := NewErrorFrame(12, StatusNotConnected, "connect first")
	if errFrame.Command != CmdError || errFrame.RequestID != 12 || errFrame.Type != FrameTypeResponse {
		t.Fatalf("error frame = %+v", errFrame)
	}
	env, err = DecodeEnvelope(errFrame.Body)
	if err != nil || env.Status != StatusNotConnected || env.Message != "connect first" {
		t.Fatalf("error envelope = %+v, err = %v", env, err)
	}
}
