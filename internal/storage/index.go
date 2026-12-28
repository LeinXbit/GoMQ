package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Sparse index file format (docs/storage.md section 5).
const (
	IndexMagic      = "GMQI"
	IndexVersion    = uint8(1)
	IndexHeaderSize = 8
	IndexEntrySize  = 16
)

// ErrCorruptIndex indicates an invalid or inconsistent sparse index file.
var ErrCorruptIndex = errors.New("storage: corrupt index")

// IndexEntry maps a record Offset to its byte Position in the .log file.
type IndexEntry struct {
	Offset   uint64
	Position uint64
}

// File I/O hooks, overridable in package tests to inject write/sync failures.
var (
	fileWriteHook = func(f *os.File, p []byte) (int, error) { return f.Write(p) }
	fileSyncHook  = func(f *os.File) error { return f.Sync() }
)

func encodeIndexFile(entries []IndexEntry) []byte {
	buf := make([]byte, IndexHeaderSize+len(entries)*IndexEntrySize)
	copy(buf[0:4], IndexMagic)
	buf[4] = IndexVersion
	// buf[5:8] reserved = 0
	for i, e := range entries {
		off := IndexHeaderSize + i*IndexEntrySize
		binary.BigEndian.PutUint64(buf[off:off+8], e.Offset)
		binary.BigEndian.PutUint64(buf[off+8:off+16], e.Position)
	}
	return buf
}

func decodeIndexHeader(data []byte) error {
	if len(data) < IndexHeaderSize {
		return fmt.Errorf("%w: header too short (%d bytes)", ErrCorruptIndex, len(data))
	}
	if string(data[0:4]) != IndexMagic {
		return fmt.Errorf("%w: invalid magic %q", ErrCorruptIndex, data[0:4])
	}
	if data[4] != IndexVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrCorruptIndex, data[4])
	}
	if data[5] != 0 || data[6] != 0 || data[7] != 0 {
		return fmt.Errorf("%w: non-zero reserved bytes", ErrCorruptIndex)
	}
	return nil
}

// parseIndexFile strictly parses an index file: header, exact entry alignment,
// and monotonically increasing offsets and positions.
func parseIndexFile(data []byte) ([]IndexEntry, error) {
	if err := decodeIndexHeader(data); err != nil {
		return nil, err
	}
	body := data[IndexHeaderSize:]
	if len(body)%IndexEntrySize != 0 {
		return nil, fmt.Errorf("%w: entry bytes %d not a multiple of %d", ErrCorruptIndex, len(body), IndexEntrySize)
	}
	count := len(body) / IndexEntrySize
	entries := make([]IndexEntry, 0, count)
	var prevOffset, prevPos uint64
	for i := 0; i < count; i++ {
		off := i * IndexEntrySize
		e := IndexEntry{
			Offset:   binary.BigEndian.Uint64(body[off : off+8]),
			Position: binary.BigEndian.Uint64(body[off+8 : off+16]),
		}
		if i > 0 {
			if e.Offset <= prevOffset {
				return nil, fmt.Errorf("%w: entry %d offset %d not greater than previous %d", ErrCorruptIndex, i, e.Offset, prevOffset)
			}
			if e.Position <= prevPos {
				return nil, fmt.Errorf("%w: entry %d position %d not greater than previous %d", ErrCorruptIndex, i, e.Position, prevPos)
			}
		}
		entries = append(entries, e)
		prevOffset, prevPos = e.Offset, e.Position
	}
	return entries, nil
}

// parseIndexForRead tolerantly parses the valid committed prefix of an index
// while it may be concurrently appended by a writer or have a torn tail.
func parseIndexForRead(data []byte, maxSize int64) []IndexEntry {
	if err := decodeIndexHeader(data); err != nil {
		return nil
	}
	body := data[IndexHeaderSize:]
	count := len(body) / IndexEntrySize
	entries := make([]IndexEntry, 0, count)
	var prevOffset, prevPos uint64
	for i := 0; i < count; i++ {
		off := i * IndexEntrySize
		e := IndexEntry{
			Offset:   binary.BigEndian.Uint64(body[off : off+8]),
			Position: binary.BigEndian.Uint64(body[off+8 : off+16]),
		}
		if i > 0 {
			if e.Offset <= prevOffset || e.Position <= prevPos {
				break
			}
		}
		if maxSize < 0 || e.Position >= uint64(maxSize) {
			break
		}
		entries = append(entries, e)
		prevOffset, prevPos = e.Offset, e.Position
	}
	return entries
}

func writeIndexAtomic(path string, entries []IndexEntry) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create index directory %q: %w", dir, err)
	}
	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create temp index %q: %w", tmpPath, err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	data := encodeIndexFile(entries)
	if _, err := fileWriteHook(f, data); err != nil {
		cleanup()
		return fmt.Errorf("write temp index %q: %w", tmpPath, err)
	}
	if err := fileSyncHook(f); err != nil {
		cleanup()
		return fmt.Errorf("sync temp index %q: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp index %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace index %q: %w", path, err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("sync index directory %q: %w", dir, err)
	}
	return nil
}

func lastIndexPosition(entries []IndexEntry) int64 {
	if len(entries) == 0 {
		return -1
	}
	pos := entries[len(entries)-1].Position
	if pos > uint64(1<<62) {
		return -1
	}
	return int64(pos)
}
