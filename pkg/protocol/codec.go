package protocol

import (
	"encoding/binary"
	"math"
)

// Header is one message header (ordered list form used on the wire).
type Header struct {
	Key   string
	Value []byte
}

// Writer appends big-endian protocol primitives into a byte buffer.
type Writer struct {
	buf []byte
	err error
}

// NewWriter returns an empty Writer.
func NewWriter() *Writer { return &Writer{} }

func (w *Writer) fail(err error) {
	if w.err == nil {
		w.err = err
	}
}

// Err returns the first encoding error.
func (w *Writer) Err() error { return w.err }

// Bytes returns the encoded bytes. Any error should be checked via Err first.
func (w *Writer) Bytes() []byte { return w.buf }

// WriteU8 appends a uint8.
func (w *Writer) WriteU8(v uint8) { w.buf = append(w.buf, v) }

// WriteU16 appends a big-endian uint16.
func (w *Writer) WriteU16(v uint16) {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	w.buf = append(w.buf, b[:]...)
}

// WriteU32 appends a big-endian uint32.
func (w *Writer) WriteU32(v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	w.buf = append(w.buf, b[:]...)
}

// WriteU64 appends a big-endian uint64.
func (w *Writer) WriteU64(v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	w.buf = append(w.buf, b[:]...)
}

// WriteI32 appends a big-endian int32.
func (w *Writer) WriteI32(v int32) { w.WriteU32(uint32(v)) }

// WriteI64 appends a big-endian int64.
func (w *Writer) WriteI64(v int64) { w.WriteU64(uint64(v)) }

// WriteString appends a u16-length-prefixed UTF-8 string.
func (w *Writer) WriteString(s string) {
	if len(s) > math.MaxUint16 {
		w.fail(ErrMalformed)
		return
	}
	w.WriteU16(uint16(len(s)))
	w.buf = append(w.buf, s...)
}

// WriteBytes appends a u32-length-prefixed byte slice.
func (w *Writer) WriteBytes(b []byte) {
	if uint64(len(b)) > math.MaxUint32 {
		w.fail(ErrMalformed)
		return
	}
	w.WriteU32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

// WriteHeaders appends a HeaderList (u16 count + entries).
func (w *Writer) WriteHeaders(hs []Header) {
	if len(hs) > MaxRecordHeaders {
		w.fail(ErrMalformed)
		return
	}
	w.WriteU16(uint16(len(hs)))
	for _, h := range hs {
		w.WriteString(h.Key)
		w.WriteBytes(h.Value)
	}
}

// Reader decodes big-endian protocol primitives from a byte slice.
type Reader struct {
	data []byte
	off  int
	err  error
}

// NewReader returns a Reader over data.
func NewReader(data []byte) *Reader { return &Reader{data: data} }

func (r *Reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *Reader) need(n int) bool {
	if r.err != nil {
		return false
	}
	if n < 0 || n > len(r.data)-r.off {
		r.fail(ErrMalformed)
		return false
	}
	return true
}

// U8 reads a uint8.
func (r *Reader) U8() uint8 {
	if !r.need(1) {
		return 0
	}
	v := r.data[r.off]
	r.off++
	return v
}

// U16 reads a big-endian uint16.
func (r *Reader) U16() uint16 {
	if !r.need(2) {
		return 0
	}
	v := binary.BigEndian.Uint16(r.data[r.off : r.off+2])
	r.off += 2
	return v
}

// U32 reads a big-endian uint32.
func (r *Reader) U32() uint32 {
	if !r.need(4) {
		return 0
	}
	v := binary.BigEndian.Uint32(r.data[r.off : r.off+4])
	r.off += 4
	return v
}

// U64 reads a big-endian uint64.
func (r *Reader) U64() uint64 {
	if !r.need(8) {
		return 0
	}
	v := binary.BigEndian.Uint64(r.data[r.off : r.off+8])
	r.off += 8
	return v
}

// I32 reads a big-endian int32.
func (r *Reader) I32() int32 { return int32(r.U32()) }

// I64 reads a big-endian int64.
func (r *Reader) I64() int64 { return int64(r.U64()) }

// String reads a u16-length-prefixed UTF-8 string.
func (r *Reader) String() string {
	n := int(r.U16())
	if !r.need(n) {
		return ""
	}
	s := string(r.data[r.off : r.off+n])
	r.off += n
	return s
}

// Bytes reads a u32-length-prefixed byte slice. The returned slice aliases the
// input buffer and must be treated as read-only.
func (r *Reader) Bytes() []byte {
	n := r.U32()
	if r.err != nil {
		return nil
	}
	if uint64(n) > uint64(len(r.data)-r.off) {
		r.fail(ErrMalformed)
		return nil
	}
	b := r.data[r.off : r.off+int(n)]
	r.off += int(n)
	return b
}

// Headers reads a HeaderList, enforcing key length, uniqueness, and count limits.
func (r *Reader) Headers() []Header {
	count := int(r.U16())
	if r.err != nil {
		return nil
	}
	if count > MaxRecordHeaders {
		r.fail(ErrMalformed)
		return nil
	}
	out := make([]Header, 0, count)
	seen := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		key := r.String()
		if r.err != nil {
			return nil
		}
		if len(key) < 1 || len(key) > MaxHeaderKeyLen {
			r.fail(ErrMalformed)
			return nil
		}
		if _, dup := seen[key]; dup {
			r.fail(ErrMalformed)
			return nil
		}
		seen[key] = struct{}{}
		val := r.Bytes()
		if r.err != nil {
			return nil
		}
		out = append(out, Header{Key: key, Value: val})
	}
	return out
}

// Remaining returns the number of unread bytes.
func (r *Reader) Remaining() int { return len(r.data) - r.off }

// Rest returns the unread suffix. The slice aliases the input buffer.
func (r *Reader) Rest() []byte { return r.data[r.off:] }

// Err returns the first decoding error.
func (r *Reader) Err() error { return r.err }

// RequireDone returns the decoding error, or ErrMalformed if trailing bytes remain.
func (r *Reader) RequireDone() error {
	if r.err != nil {
		return r.err
	}
	if r.Remaining() != 0 {
		return ErrMalformed
	}
	return nil
}
