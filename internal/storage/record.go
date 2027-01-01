package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
)

// Log Record v1 binary format constants (docs/storage.md section 3).
const (
	RecordMagic      uint32 = 0x474D5152 // ASCII "GMQR"
	RecordVersion    uint8  = 1
	RecordPrefixSize        = 11 // Magic(4) + Version(1) + Flags(2) + Length(4)
	RecordMinLength  uint32 = 30 // Offset..HeaderCount
	RecordOverhead          = 45 // Prefix + Length bytes + CRC
	MaxRecordHeaders        = 64
	MaxHeaderKeyLen         = 64
	MaxMessageIDLen         = 256
)

// AbsoluteMaxMessageSize is the upper bound accepted by the config validator.
const AbsoluteMaxMessageSize = 268435456

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrIncompleteRecord means the bytes ended in the middle of a record.
	// A complete-length record with bad contents is ErrCorruptRecord instead.
	ErrIncompleteRecord = errors.New("storage: incomplete record")
	// ErrCorruptRecord means a record has an invalid header, length, field
	// layout, or checksum.
	ErrCorruptRecord = errors.New("storage: corrupt record")
	// ErrCRCMismatch is wrapped together with ErrCorruptRecord on checksum failure.
	ErrCRCMismatch = errors.New("storage: crc32c mismatch")
	// ErrInvalidRecord is returned when encoding an invalid Record value.
	ErrInvalidRecord = errors.New("storage: invalid record")
)

// Record is one persisted message log record.
type Record struct {
	Offset    uint64
	Timestamp int64 // Unix milliseconds
	MessageID []byte
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
}

// RecordSize validates rec and returns the total encoded size in bytes
// (including Magic, Length and CRC32C).
func RecordSize(rec Record) (int, error) {
	headersSize, err := validateRecordFields(rec)
	if err != nil {
		return 0, err
	}
	payload := int64(headersSize) + int64(len(rec.MessageID)) + int64(len(rec.Key)) + int64(len(rec.Value))
	length := int64(RecordMinLength) + payload
	if payload > math.MaxUint32 || length > math.MaxUint32 {
		return 0, fmt.Errorf("%w: record too large", ErrInvalidRecord)
	}
	total := int64(RecordOverhead) + payload
	if total > math.MaxInt {
		return 0, fmt.Errorf("%w: record too large", ErrInvalidRecord)
	}
	return int(total), nil
}

func validateRecordFields(rec Record) (int, error) {
	if len(rec.MessageID) > MaxMessageIDLen {
		return 0, fmt.Errorf("%w: message id length %d exceeds %d", ErrInvalidRecord, len(rec.MessageID), MaxMessageIDLen)
	}
	if len(rec.Headers) > MaxRecordHeaders {
		return 0, fmt.Errorf("%w: header count %d exceeds %d", ErrInvalidRecord, len(rec.Headers), MaxRecordHeaders)
	}
	headersSize := 0
	for k, v := range rec.Headers {
		if len(k) < 1 || len(k) > MaxHeaderKeyLen {
			return 0, fmt.Errorf("%w: header key length %d out of range [1,%d]", ErrInvalidRecord, len(k), MaxHeaderKeyLen)
		}
		if int64(len(v)) > math.MaxUint32 {
			return 0, fmt.Errorf("%w: header value too large", ErrInvalidRecord)
		}
		headersSize += 6 + len(k) + len(v)
	}
	return headersSize, nil
}

// AppendRecord validates rec and appends its v1 binary encoding to dst.
func AppendRecord(dst []byte, rec Record) ([]byte, error) {
	size, err := RecordSize(rec)
	if err != nil {
		return dst, err
	}
	payloadSize := size - RecordOverhead
	length := RecordMinLength + uint32(payloadSize)
	start := len(dst)
	if cap(dst)-start < size {
		grown := make([]byte, start, start+size)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+size]
	out := dst[start:]
	binary.BigEndian.PutUint32(out[0:4], RecordMagic)
	out[4] = RecordVersion
	binary.BigEndian.PutUint16(out[5:7], 0) // Flags
	binary.BigEndian.PutUint32(out[7:11], length)

	p := 11
	binary.BigEndian.PutUint64(out[p:p+8], rec.Offset)
	p += 8
	binary.BigEndian.PutUint64(out[p:p+8], uint64(rec.Timestamp))
	p += 8
	binary.BigEndian.PutUint32(out[p:p+4], uint32(len(rec.MessageID)))
	p += 4
	binary.BigEndian.PutUint32(out[p:p+4], uint32(len(rec.Key)))
	p += 4
	binary.BigEndian.PutUint32(out[p:p+4], uint32(len(rec.Value)))
	p += 4
	binary.BigEndian.PutUint16(out[p:p+2], uint16(len(rec.Headers)))
	p += 2

	if len(rec.Headers) > 0 {
		keys := make([]string, 0, len(rec.Headers))
		for k := range rec.Headers {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := rec.Headers[k]
			binary.BigEndian.PutUint16(out[p:p+2], uint16(len(k)))
			p += 2
			binary.BigEndian.PutUint32(out[p:p+4], uint32(len(v)))
			p += 4
			copy(out[p:], k)
			p += len(k)
			copy(out[p:], v)
			p += len(v)
		}
	}
	copy(out[p:], rec.MessageID)
	p += len(rec.MessageID)
	copy(out[p:], rec.Key)
	p += len(rec.Key)
	copy(out[p:], rec.Value)
	p += len(rec.Value)
	if p != len(out)-4 {
		// Defensive: should be unreachable because size was computed above.
		return dst, fmt.Errorf("%w: internal size mismatch", ErrInvalidRecord)
	}
	sum := crc32.Checksum(out[:p], crcTable)
	binary.BigEndian.PutUint32(out[p:p+4], sum)
	return dst, nil
}

// EncodeRecord returns the v1 binary encoding of rec.
func EncodeRecord(rec Record) ([]byte, error) {
	return AppendRecord(nil, rec)
}

// DecodeRecord decodes one record from the beginning of data and returns the
// record and the number of bytes consumed. maxMessageSize bounds the payload
// size headersBytes+MessageIDLen+KeyLen+ValueLen. Returned variable-length
// fields are independent copies of data.
func DecodeRecord(data []byte, maxMessageSize int64) (Record, int, error) {
	return decodeRecord(data, maxMessageSize, true)
}

// decodeRecord decodes one record. When cloneFields is false, variable fields
// and header values alias data; ReadRecord uses this to avoid duplicating every
// payload into a second allocation because its buffer is freshly allocated and
// owned by the returned record.
func decodeRecord(data []byte, maxMessageSize int64, cloneFields bool) (Record, int, error) {
	if maxMessageSize <= 0 {
		maxMessageSize = AbsoluteMaxMessageSize
	}
	if len(data) < 4 {
		return Record{}, 0, fmt.Errorf("%w: need 4 bytes for magic, have %d", ErrIncompleteRecord, len(data))
	}
	if magic := binary.BigEndian.Uint32(data[0:4]); magic != RecordMagic {
		return Record{}, 0, fmt.Errorf("%w: invalid magic 0x%08x", ErrCorruptRecord, magic)
	}
	if len(data) < RecordPrefixSize {
		return Record{}, 0, fmt.Errorf("%w: need %d bytes for prefix, have %d", ErrIncompleteRecord, RecordPrefixSize, len(data))
	}
	version := data[4]
	flags := binary.BigEndian.Uint16(data[5:7])
	length := binary.BigEndian.Uint32(data[7:11])
	if version != RecordVersion {
		return Record{}, 0, fmt.Errorf("%w: unsupported version %d", ErrCorruptRecord, version)
	}
	if flags != 0 {
		return Record{}, 0, fmt.Errorf("%w: non-zero flags 0x%04x", ErrCorruptRecord, flags)
	}
	maxLength := int64(RecordMinLength) + maxMessageSize
	if length < RecordMinLength || int64(length) > maxLength {
		return Record{}, 0, fmt.Errorf("%w: length %d out of range [%d,%d]", ErrCorruptRecord, length, RecordMinLength, maxLength)
	}
	total64 := int64(RecordPrefixSize) + int64(length) + 4
	if total64 > int64(len(data)) {
		return Record{}, 0, fmt.Errorf("%w: need %d bytes, have %d", ErrIncompleteRecord, total64, len(data))
	}
	total := int(total64)
	body := data[RecordPrefixSize : RecordPrefixSize+int(length)]
	payloadEnd := RecordPrefixSize + int(length)
	expectedCRC := binary.BigEndian.Uint32(data[payloadEnd:total])
	actualCRC := crc32.Checksum(data[:payloadEnd], crcTable)
	if actualCRC != expectedCRC {
		return Record{}, 0, fmt.Errorf("%w: %w (got 0x%08x, want 0x%08x)", ErrCorruptRecord, ErrCRCMismatch, actualCRC, expectedCRC)
	}

	fixed := body[:30]
	offset := binary.BigEndian.Uint64(fixed[0:8])
	timestamp := int64(binary.BigEndian.Uint64(fixed[8:16]))
	msgIDLen := binary.BigEndian.Uint32(fixed[16:20])
	keyLen := binary.BigEndian.Uint32(fixed[20:24])
	valLen := binary.BigEndian.Uint32(fixed[24:28])
	headerCount := binary.BigEndian.Uint16(fixed[28:30])
	if msgIDLen > MaxMessageIDLen {
		return Record{}, 0, fmt.Errorf("%w: message id length %d exceeds %d", ErrCorruptRecord, msgIDLen, MaxMessageIDLen)
	}
	if headerCount > MaxRecordHeaders {
		return Record{}, 0, fmt.Errorf("%w: header count %d exceeds %d", ErrCorruptRecord, headerCount, MaxRecordHeaders)
	}

	rest := body[30:]
	used := 0
	var headers map[string][]byte
	if headerCount > 0 {
		headers = make(map[string][]byte, headerCount)
	}
	for i := 0; i < int(headerCount); i++ {
		if len(rest)-used < 6 {
			return Record{}, 0, fmt.Errorf("%w: truncated header entry %d", ErrCorruptRecord, i)
		}
		keyLenH := int(binary.BigEndian.Uint16(rest[used : used+2]))
		used += 2
		valLenH := int64(binary.BigEndian.Uint32(rest[used : used+4]))
		used += 4
		if keyLenH < 1 || keyLenH > MaxHeaderKeyLen {
			return Record{}, 0, fmt.Errorf("%w: header key length %d out of range [1,%d]", ErrCorruptRecord, keyLenH, MaxHeaderKeyLen)
		}
		if valLenH > int64(len(rest)-used-keyLenH) {
			return Record{}, 0, fmt.Errorf("%w: header %d value length %d exceeds remaining bytes", ErrCorruptRecord, i, valLenH)
		}
		key := string(rest[used : used+keyLenH])
		used += keyLenH
		if _, dup := headers[key]; dup {
			return Record{}, 0, fmt.Errorf("%w: duplicate header key %q", ErrCorruptRecord, key)
		}
		var val []byte
		if cloneFields {
			val = make([]byte, int(valLenH))
			copy(val, rest[used:used+int(valLenH)])
		} else {
			val = rest[used : used+int(valLenH)]
		}
		used += int(valLenH)
		headers[key] = val
	}
	remaining := len(rest) - used
	wantRemaining := int64(msgIDLen) + int64(keyLen) + int64(valLen)
	if int64(remaining) != wantRemaining {
		return Record{}, 0, fmt.Errorf("%w: variable field lengths total %d, body leaves %d", ErrCorruptRecord, wantRemaining, remaining)
	}
	field := func(b []byte) []byte {
		if len(b) == 0 {
			return nil
		}
		if !cloneFields {
			return b
		}
		out := make([]byte, len(b))
		copy(out, b)
		return out
	}
	messageID := field(rest[used : used+int(msgIDLen)])
	used += int(msgIDLen)
	key := field(rest[used : used+int(keyLen)])
	used += int(keyLen)
	value := field(rest[used : used+int(valLen)])

	return Record{
		Offset:    offset,
		Timestamp: timestamp,
		MessageID: messageID,
		Key:       key,
		Value:     value,
		Headers:   headers,
	}, total, nil
}

// ReadRecord reads exactly one record from r. At a clean record boundary at
// end of input it returns io.EOF. A record cut short returns ErrIncompleteRecord.
func ReadRecord(r io.Reader, maxMessageSize int64) (Record, int, error) {
	if maxMessageSize <= 0 {
		maxMessageSize = AbsoluteMaxMessageSize
	}
	var prefix [RecordPrefixSize]byte
	n, err := io.ReadFull(r, prefix[:])
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return Record{}, 0, io.EOF
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			// The tail may be a physically torn prefix. Validate every field that
			// is fully present so a corrupt prefix is never misclassified as a
			// repairable incomplete tail.
			if n >= 4 {
				if magic := binary.BigEndian.Uint32(prefix[0:4]); magic != RecordMagic {
					return Record{}, 0, fmt.Errorf("%w: invalid magic 0x%08x in partial prefix", ErrCorruptRecord, magic)
				}
			}
			if n >= 5 && prefix[4] != RecordVersion {
				return Record{}, 0, fmt.Errorf("%w: unsupported version %d in partial prefix", ErrCorruptRecord, prefix[4])
			}
			if n >= 7 {
				if flags := binary.BigEndian.Uint16(prefix[5:7]); flags != 0 {
					return Record{}, 0, fmt.Errorf("%w: non-zero flags 0x%04x in partial prefix", ErrCorruptRecord, flags)
				}
			}
			return Record{}, 0, fmt.Errorf("%w: truncated record prefix (%d of %d bytes)", ErrIncompleteRecord, n, RecordPrefixSize)
		}
		return Record{}, 0, err
	}
	// Validate the prefix before allocating based on the declared length.
	if magic := binary.BigEndian.Uint32(prefix[0:4]); magic != RecordMagic {
		return Record{}, 0, fmt.Errorf("%w: invalid magic 0x%08x", ErrCorruptRecord, magic)
	}
	if prefix[4] != RecordVersion {
		return Record{}, 0, fmt.Errorf("%w: unsupported version %d", ErrCorruptRecord, prefix[4])
	}
	if flags := binary.BigEndian.Uint16(prefix[5:7]); flags != 0 {
		return Record{}, 0, fmt.Errorf("%w: non-zero flags 0x%04x", ErrCorruptRecord, flags)
	}
	length := binary.BigEndian.Uint32(prefix[7:11])
	maxLength := int64(RecordMinLength) + maxMessageSize
	if length < RecordMinLength || int64(length) > maxLength {
		return Record{}, 0, fmt.Errorf("%w: length %d out of range [%d,%d]", ErrCorruptRecord, length, RecordMinLength, maxLength)
	}
	total := RecordPrefixSize + int(length) + 4
	buf := make([]byte, total)
	copy(buf, prefix[:])
	if _, err := io.ReadFull(r, buf[RecordPrefixSize:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return Record{}, 0, fmt.Errorf("%w: truncated record body (declared total %d)", ErrIncompleteRecord, total)
		}
		return Record{}, 0, err
	}
	rec, consumed, err := decodeRecord(buf, maxMessageSize, false)
	if err != nil {
		return Record{}, 0, err
	}
	return rec, consumed, nil
}
