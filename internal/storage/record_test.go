package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"
)

func assertRecordsEqual(t *testing.T, got, want Record) {
	t.Helper()
	if got.Offset != want.Offset {
		t.Fatalf("offset = %d, want %d", got.Offset, want.Offset)
	}
	if got.Timestamp != want.Timestamp {
		t.Fatalf("timestamp = %d, want %d", got.Timestamp, want.Timestamp)
	}
	if !bytes.Equal(got.MessageID, want.MessageID) {
		t.Fatalf("messageID = %q, want %q", got.MessageID, want.MessageID)
	}
	if !bytes.Equal(got.Key, want.Key) {
		t.Fatalf("key = %q, want %q", got.Key, want.Key)
	}
	if !bytes.Equal(got.Value, want.Value) {
		t.Fatalf("value = %q, want %q", got.Value, want.Value)
	}
	if len(got.Headers) != len(want.Headers) {
		t.Fatalf("headers len = %d, want %d (got=%v want=%v)", len(got.Headers), len(want.Headers), got.Headers, want.Headers)
	}
	for k, wv := range want.Headers {
		gv, ok := got.Headers[k]
		if !ok {
			t.Fatalf("missing header %q", k)
		}
		if !bytes.Equal(gv, wv) {
			t.Fatalf("header %q = %q, want %q", k, gv, wv)
		}
	}
}

func TestRecordRoundTrip(t *testing.T) {
	manyHeaders := make(map[string][]byte, MaxRecordHeaders)
	for i := 0; i < MaxRecordHeaders; i++ {
		manyHeaders[fmt.Sprintf("h%02d", i)] = []byte(fmt.Sprintf("v%02d", i))
	}
	cases := []struct {
		name string
		rec  Record
		max  int64
	}{
		{
			name: "normal",
			rec: Record{
				Offset:    7,
				Timestamp: 1700000000123,
				MessageID: []byte("msg-1"),
				Key:       []byte("key-1"),
				Value:     []byte("value-1"),
				Headers:   map[string][]byte{"trace": []byte("abc"), "empty": {}},
			},
			max: 1024,
		},
		{
			name: "empty key and value",
			rec: Record{
				Offset:    0,
				Timestamp: 1,
				MessageID: []byte("m"),
				Key:       nil,
				Value:     nil,
			},
			max: 1024,
		},
		{
			name: "empty key with value and headers",
			rec: Record{
				Offset:    42,
				Timestamp: 99,
				MessageID: []byte("m"),
				Key:       []byte{},
				Value:     []byte{0, 1, 2, 255},
				Headers:   map[string][]byte{"a": []byte("1")},
			},
			max: 1024,
		},
		{
			name: "max headers",
			rec: Record{
				Offset:    1,
				Timestamp: 2,
				MessageID: []byte("m"),
				Key:       []byte("k"),
				Value:     []byte("v"),
				Headers:   manyHeaders,
			},
			max: 64 * 1024,
		},
		{
			name: "max message id",
			rec: Record{
				Offset:    3,
				Timestamp: 4,
				MessageID: bytes.Repeat([]byte("i"), MaxMessageIDLen),
				Key:       []byte("k"),
				Value:     []byte("v"),
			},
			max: 1024,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := EncodeRecord(tc.rec)
			if err != nil {
				t.Fatalf("EncodeRecord: %v", err)
			}
			size, err := RecordSize(tc.rec)
			if err != nil {
				t.Fatalf("RecordSize: %v", err)
			}
			if size != len(encoded) {
				t.Fatalf("RecordSize = %d, encoded len = %d", size, len(encoded))
			}
			if got, want := binary.BigEndian.Uint32(encoded[0:4]), RecordMagic; got != want {
				t.Fatalf("magic = 0x%08x, want 0x%08x", got, want)
			}
			if encoded[4] != RecordVersion {
				t.Fatalf("version = %d", encoded[4])
			}
			if got, want := binary.BigEndian.Uint16(encoded[5:7]), uint16(0); got != want {
				t.Fatalf("flags = %d", got)
			}
			length := binary.BigEndian.Uint32(encoded[7:11])
			payload := size - RecordOverhead
			if int(length) != int(RecordMinLength)+payload {
				t.Fatalf("length field = %d, want %d", length, int(RecordMinLength)+payload)
			}
			decoded, consumed, err := DecodeRecord(encoded, tc.max)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if consumed != len(encoded) {
				t.Fatalf("consumed = %d, want %d", consumed, len(encoded))
			}
			assertRecordsEqual(t, decoded, tc.rec)
		})
	}
}

func TestRecordMaxMessageBoundary(t *testing.T) {
	const maxMessage = 1024
	base := Record{
		Offset:    5,
		Timestamp: 6,
		MessageID: []byte("id"),
		Key:       []byte("key"),
	}
	// payload = MessageIDLen + KeyLen + ValueLen + headersBytes == maxMessage
	base.Value = bytes.Repeat([]byte("x"), maxMessage-len(base.MessageID)-len(base.Key))
	encoded, err := EncodeRecord(base)
	if err != nil {
		t.Fatalf("encode max payload: %v", err)
	}
	if len(encoded) != RecordOverhead+maxMessage {
		t.Fatalf("encoded len = %d, want %d", len(encoded), RecordOverhead+maxMessage)
	}
	decoded, consumed, err := DecodeRecord(encoded, maxMessage)
	if err != nil || consumed != len(encoded) {
		t.Fatalf("decode max payload: consumed=%d err=%v", consumed, err)
	}
	assertRecordsEqual(t, decoded, base)

	// One byte over maxMessage must be rejected by AppendRecord callers and by DecodeRecord.
	over := base
	over.Value = append(append([]byte(nil), base.Value...), 'y')
	if _, _, err := DecodeRecord(mustEncode(t, over), maxMessage); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("decode oversized payload error = %v, want ErrCorruptRecord", err)
	}
}

func mustEncode(t *testing.T, rec Record) []byte {
	t.Helper()
	b, err := EncodeRecord(rec)
	if err != nil {
		t.Fatalf("EncodeRecord: %v", err)
	}
	return b
}

func TestRecordEncodeRejectsInvalidFields(t *testing.T) {
	tooManyHeaders := make(map[string][]byte, MaxRecordHeaders+1)
	for i := 0; i <= MaxRecordHeaders; i++ {
		tooManyHeaders[fmt.Sprintf("h%02d", i)] = []byte("v")
	}
	cases := []struct {
		name string
		rec  Record
	}{
		{name: "message id too long", rec: Record{MessageID: bytes.Repeat([]byte("i"), MaxMessageIDLen+1)}},
		{name: "too many headers", rec: Record{Headers: tooManyHeaders}},
		{name: "empty header key", rec: Record{Headers: map[string][]byte{"": []byte("v")}}},
		{name: "header key too long", rec: Record{Headers: map[string][]byte{string(bytes.Repeat([]byte("k"), MaxHeaderKeyLen+1)): []byte("v")}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := EncodeRecord(tc.rec); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("EncodeRecord error = %v, want ErrInvalidRecord", err)
			}
			if _, err := RecordSize(tc.rec); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("RecordSize error = %v, want ErrInvalidRecord", err)
			}
		})
	}
}

func TestRecordDecodeDetectsCorruption(t *testing.T) {
	rec := Record{
		Offset:    1,
		Timestamp: 2,
		MessageID: []byte("m1"),
		Key:       []byte("k1"),
		Value:     []byte("payload"),
		Headers:   map[string][]byte{"t": []byte("v")},
	}
	valid := mustEncode(t, rec)

	t.Run("flipped value byte fails CRC", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[len(bad)-5] ^= 0xff
		_, _, err := DecodeRecord(bad, 1024)
		if !errors.Is(err, ErrCRCMismatch) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("error = %v, want ErrCRCMismatch and ErrCorruptRecord", err)
		}
	})
	t.Run("flipped crc byte fails CRC", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[len(bad)-1] ^= 0x01
		_, _, err := DecodeRecord(bad, 1024)
		if !errors.Is(err, ErrCRCMismatch) {
			t.Fatalf("error = %v, want ErrCRCMismatch", err)
		}
	})
	t.Run("bad magic", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		copy(bad[0:4], "XXXX")
		if _, _, err := DecodeRecord(bad, 1024); !errors.Is(err, ErrCorruptRecord) || errors.Is(err, ErrIncompleteRecord) {
			t.Fatalf("error = %v, want ErrCorruptRecord", err)
		}
	})
	t.Run("bad version", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[4] = 2
		if _, _, err := DecodeRecord(bad, 1024); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("error = %v, want ErrCorruptRecord", err)
		}
	})
	t.Run("non-zero flags", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		bad[6] = 1
		if _, _, err := DecodeRecord(bad, 1024); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("error = %v, want ErrCorruptRecord", err)
		}
	})
	t.Run("length below minimum", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		binary.BigEndian.PutUint32(bad[7:11], RecordMinLength-1)
		if _, _, err := DecodeRecord(bad, 1024); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("error = %v, want ErrCorruptRecord", err)
		}
	})
	t.Run("length above max message", func(t *testing.T) {
		bad := append([]byte(nil), valid...)
		binary.BigEndian.PutUint32(bad[7:11], RecordMinLength+1025)
		if _, _, err := DecodeRecord(bad, 1024); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("error = %v, want ErrCorruptRecord", err)
		}
	})
}

func TestRecordTruncatedEveryPrefix(t *testing.T) {
	valid := mustEncode(t, Record{
		Offset:    9,
		Timestamp: 10,
		MessageID: []byte("msg"),
		Key:       []byte("key"),
		Value:     []byte("some value bytes"),
		Headers:   map[string][]byte{"h": []byte("hv")},
	})
	for cut := 0; cut < len(valid); cut++ {
		_, _, err := DecodeRecord(valid[:cut], 1024)
		if !errors.Is(err, ErrIncompleteRecord) {
			t.Fatalf("cut %d/%d error = %v, want ErrIncompleteRecord", cut, len(valid), err)
		}
	}
}

func TestReadRecordStream(t *testing.T) {
	records := []Record{
		{Offset: 0, Timestamp: 100, MessageID: []byte("m0"), Key: []byte("k0"), Value: []byte("v0")},
		{Offset: 1, Timestamp: 101, MessageID: []byte("m1"), Key: nil, Value: []byte("v1"), Headers: map[string][]byte{"a": []byte("b")}},
		{Offset: 2, Timestamp: 102, MessageID: []byte("m2"), Key: []byte("k2"), Value: bytes.Repeat([]byte("z"), 200)},
	}
	var stream []byte
	for _, rec := range records {
		stream = append(stream, mustEncode(t, rec)...)
	}
	r := bytes.NewReader(stream)
	for i, want := range records {
		got, n, err := ReadRecord(r, 1024)
		if err != nil {
			t.Fatalf("ReadRecord %d: %v", i, err)
		}
		if n <= 0 {
			t.Fatalf("ReadRecord %d consumed %d", i, n)
		}
		assertRecordsEqual(t, got, want)
	}
	if _, _, err := ReadRecord(r, 1024); !errors.Is(err, io.EOF) {
		t.Fatalf("clean EOF error = %v, want io.EOF", err)
	}

	t.Run("truncated prefix", func(t *testing.T) {
		for cut := 1; cut < RecordPrefixSize; cut++ {
			_, _, err := ReadRecord(bytes.NewReader(stream[:cut]), 1024)
			if !errors.Is(err, ErrIncompleteRecord) {
				t.Fatalf("cut %d error = %v, want ErrIncompleteRecord", cut, err)
			}
		}
	})
	t.Run("truncated body", func(t *testing.T) {
		firstLen := len(mustEncode(t, records[0]))
		secondLen := len(mustEncode(t, records[1]))
		truncated := stream[:firstLen+secondLen-1]
		r := bytes.NewReader(truncated)
		if _, _, err := ReadRecord(r, 1024); err != nil {
			t.Fatalf("first record: %v", err)
		}
		if _, _, err := ReadRecord(r, 1024); !errors.Is(err, ErrIncompleteRecord) {
			t.Fatalf("second record error = %v, want ErrIncompleteRecord", err)
		}
	})
	t.Run("corrupt magic mid-stream", func(t *testing.T) {
		bad := append([]byte(nil), stream...)
		firstLen := len(mustEncode(t, records[0]))
		copy(bad[firstLen:firstLen+4], "NOPE")
		r := bytes.NewReader(bad)
		if _, _, err := ReadRecord(r, 1024); err != nil {
			t.Fatalf("first record: %v", err)
		}
		if _, _, err := ReadRecord(r, 1024); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("second record error = %v, want ErrCorruptRecord", err)
		}
	})
}
