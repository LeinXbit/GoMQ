package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Segment file naming and errors.
const (
	SegmentLogSuffix   = ".log"
	SegmentIndexSuffix = ".idx"
)

var (
	// ErrCorruptStorage indicates a corrupted segment/log/index that must not
	// be silently ignored.
	ErrCorruptStorage = errors.New("storage: corrupt segment")
)

// SegmentInfo describes one immutable or active segment on disk.
type SegmentInfo struct {
	ID          uint64
	BaseOffset  uint64
	LastOffset  uint64
	RecordCount uint64
	Size        int64
}

func segmentLogPath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d%s", id, SegmentLogSuffix))
}

func segmentIndexPath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d%s", id, SegmentIndexSuffix))
}

func parseSegmentID(name string) (uint64, bool) {
	if !strings.HasSuffix(name, SegmentLogSuffix) {
		return 0, false
	}
	base := strings.TrimSuffix(name, SegmentLogSuffix)
	if base == "" {
		return 0, false
	}
	for _, r := range base {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	id, err := strconv.ParseUint(base, 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	if fmt.Sprintf("%06d", id) != base {
		return 0, false
	}
	return id, true
}

func listSegmentIDs(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read partition directory %q: %w", dir, err)
	}
	ids := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, SegmentLogSuffix) {
			continue
		}
		id, ok := parseSegmentID(name)
		if !ok {
			return nil, fmt.Errorf("%w: invalid segment file name %q", ErrCorruptStorage, name)
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for i, id := range ids {
		want := uint64(i + 1)
		if id != want {
			return nil, fmt.Errorf("%w: segment numbering gap: got %06d, want %06d", ErrCorruptStorage, id, want)
		}
	}
	return ids, nil
}

type segmentScanResult struct {
	Info           SegmentInfo
	Index          []IndexEntry
	TruncatedBytes int64
}

// scanSegmentFile reads and verifies every record of a segment. For the last
// segment, a physically incomplete record tail (including a torn prefix) is
// truncated back to the last complete record boundary and fsynced. Any
// corruption, or an incomplete record in a non-last segment, fails fast.
// It returns the segment metadata, the canonical sparse index entries that
// would be generated for indexInterval from position 0, and recovery details.
func scanSegmentFile(logPath string, id uint64, isLast bool, maxMessageSize, indexInterval int64, expectedStart uint64) (segmentScanResult, error) {
	f, err := os.OpenFile(logPath, os.O_RDWR, 0)
	if err != nil {
		return segmentScanResult{}, fmt.Errorf("open segment %q: %w", filepath.Base(logPath), err)
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return segmentScanResult{}, fmt.Errorf("stat segment %q: %w", filepath.Base(logPath), err)
	}
	if stat.Size() == 0 {
		return segmentScanResult{Info: SegmentInfo{
			ID:         id,
			BaseOffset: expectedStart,
			LastOffset: expectedStart,
			Size:       0,
		}}, nil
	}

	br := bufio.NewReaderSize(f, 64*1024)
	var (
		pos            int64
		expected       = expectedStart
		count          uint64
		base, last     uint64
		entries        []IndexEntry
		lastIndexPos   int64 = -1
		truncatedBytes int64
	)
	for {
		rec, n, err := ReadRecord(br, maxMessageSize)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if isLast && errors.Is(err, ErrIncompleteRecord) && !errors.Is(err, ErrCorruptRecord) {
				// Legal incomplete tail: only physically incomplete bytes at the
				// absolute end of the last segment are repaired.
				if err := f.Truncate(pos); err != nil {
					return segmentScanResult{}, fmt.Errorf("truncate incomplete tail of segment %s at byte %d: %w", filepath.Base(logPath), pos, err)
				}
				if err := fileSyncHook(f); err != nil {
					return segmentScanResult{}, fmt.Errorf("sync truncated segment %s at byte %d: %w", filepath.Base(logPath), pos, err)
				}
				truncatedBytes = stat.Size() - pos
				break
			}
			if errors.Is(err, ErrIncompleteRecord) && !isLast {
				return segmentScanResult{}, fmt.Errorf("%w: %w: segment %s at byte %d: incomplete record in non-last segment: %w",
					ErrCorruptStorage, ErrCorruptRecord, filepath.Base(logPath), pos, err)
			}
			return segmentScanResult{}, fmt.Errorf("%w: segment %s at byte %d: %w", ErrCorruptStorage, filepath.Base(logPath), pos, err)
		}
		if rec.Offset != expected {
			return segmentScanResult{}, fmt.Errorf("%w: segment %s at byte %d: offset %d, want %d", ErrCorruptStorage, filepath.Base(logPath), pos, rec.Offset, expected)
		}
		if count == 0 {
			base = rec.Offset
		}
		if lastIndexPos < 0 || pos >= lastIndexPos+indexInterval {
			entries = append(entries, IndexEntry{Offset: rec.Offset, Position: uint64(pos)})
			lastIndexPos = pos
		}
		last = rec.Offset
		count++
		pos += int64(n)
		if expected == ^uint64(0) {
			return segmentScanResult{}, fmt.Errorf("%w: segment %s offset overflow", ErrCorruptStorage, filepath.Base(logPath))
		}
		expected++
	}
	if truncatedBytes == 0 {
		if pos != stat.Size() {
			return segmentScanResult{}, fmt.Errorf("%w: segment %s scanned %d bytes, file size %d", ErrCorruptStorage, filepath.Base(logPath), pos, stat.Size())
		}
	}
	if count == 0 {
		return segmentScanResult{
			Info: SegmentInfo{
				ID:         id,
				BaseOffset: expectedStart,
				LastOffset: expectedStart,
				Size:       0,
			},
			TruncatedBytes: truncatedBytes,
		}, nil
	}
	return segmentScanResult{
		Info: SegmentInfo{
			ID:          id,
			BaseOffset:  base,
			LastOffset:  last,
			RecordCount: count,
			Size:        pos,
		},
		Index:          entries,
		TruncatedBytes: truncatedBytes,
	}, nil
}

// peekRecordOffset validates the fixed record prefix at pos and returns the
// record's Offset. It is used to verify sparse index positions cheaply.
func peekRecordOffset(f *os.File, pos int64, maxMessageSize int64) (uint64, error) {
	if pos < 0 {
		return 0, fmt.Errorf("%w: negative record position %d", ErrCorruptIndex, pos)
	}
	var hdr [RecordPrefixSize + 30]byte
	n, err := f.ReadAt(hdr[:], pos)
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, fmt.Errorf("read record header at position %d: %w", pos, err)
	}
	if n != len(hdr) {
		return 0, fmt.Errorf("%w: record header at position %d truncated (%d bytes)", ErrCorruptIndex, pos, n)
	}
	if magic := binary.BigEndian.Uint32(hdr[0:4]); magic != RecordMagic {
		return 0, fmt.Errorf("%w: invalid record magic 0x%08x at position %d", ErrCorruptIndex, magic, pos)
	}
	if hdr[4] != RecordVersion {
		return 0, fmt.Errorf("%w: unsupported record version %d at position %d", ErrCorruptIndex, hdr[4], pos)
	}
	if flags := binary.BigEndian.Uint16(hdr[5:7]); flags != 0 {
		return 0, fmt.Errorf("%w: non-zero record flags 0x%04x at position %d", ErrCorruptIndex, flags, pos)
	}
	length := binary.BigEndian.Uint32(hdr[7:11])
	if maxMessageSize <= 0 {
		maxMessageSize = AbsoluteMaxMessageSize
	}
	if length < RecordMinLength || int64(length) > int64(RecordMinLength)+maxMessageSize {
		return 0, fmt.Errorf("%w: record length %d out of range at position %d", ErrCorruptIndex, length, pos)
	}
	return binary.BigEndian.Uint64(hdr[11:19]), nil
}

func validateIndexEntries(logPath string, info SegmentInfo, entries []IndexEntry, maxMessageSize int64) error {
	if info.RecordCount == 0 {
		if len(entries) != 0 {
			return fmt.Errorf("%w: empty segment has %d index entries", ErrCorruptIndex, len(entries))
		}
		return nil
	}
	if len(entries) == 0 {
		return fmt.Errorf("%w: non-empty segment has no index entries", ErrCorruptIndex)
	}
	if entries[0].Offset != info.BaseOffset || entries[0].Position != 0 {
		return fmt.Errorf("%w: first entry %+v must point to base offset %d at position 0", ErrCorruptIndex, entries[0], info.BaseOffset)
	}
	f, err := os.Open(logPath)
	if err != nil {
		return fmt.Errorf("open segment for index validation: %w", err)
	}
	defer f.Close()
	for i, e := range entries {
		if e.Offset < info.BaseOffset || e.Offset > info.LastOffset {
			return fmt.Errorf("%w: entry %d offset %d outside [%d,%d]", ErrCorruptIndex, i, e.Offset, info.BaseOffset, info.LastOffset)
		}
		if info.Size <= 0 || e.Position >= uint64(info.Size) {
			return fmt.Errorf("%w: entry %d position %d outside segment size %d", ErrCorruptIndex, i, e.Position, info.Size)
		}
		offset, err := peekRecordOffset(f, int64(e.Position), maxMessageSize)
		if err != nil {
			return err
		}
		if offset != e.Offset {
			return fmt.Errorf("%w: entry %d offset %d does not match record offset %d at position %d", ErrCorruptIndex, i, e.Offset, offset, e.Position)
		}
	}
	return nil
}

// ensureSegmentIndex validates the existing index and atomically rebuilds it
// from canonical entries when missing, corrupt, or inconsistent.
// It returns the position of the last index entry (or -1 for an empty index)
// and whether a rebuild was performed.
func ensureSegmentIndex(dir string, info SegmentInfo, canonical []IndexEntry, maxMessageSize int64) (int64, bool, error) {
	idxPath := segmentIndexPath(dir, info.ID)
	logPath := segmentLogPath(dir, info.ID)
	if data, err := os.ReadFile(idxPath); err == nil {
		if entries, parseErr := parseIndexFile(data); parseErr == nil {
			if validateErr := validateIndexEntries(logPath, info, entries, maxMessageSize); validateErr == nil {
				return lastIndexPosition(entries), false, nil
			}
		}
	}
	if info.RecordCount > 0 && len(canonical) == 0 {
		return -1, false, fmt.Errorf("%w: cannot rebuild index for segment %06d without entries", ErrCorruptStorage, info.ID)
	}
	if err := writeIndexAtomic(idxPath, canonical); err != nil {
		return -1, false, err
	}
	return lastIndexPosition(canonical), true, nil
}

// lookupIndexPosition returns the byte position of the latest sparse index
// entry with Offset <= target. The returned range is within maxSize bytes.
// A missing/corrupt index returns ok=false; callers then scan from position 0.
func lookupIndexPosition(idxPath string, target uint64, maxSize int64) (int64, bool) {
	f, err := os.Open(idxPath)
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()

	var header [IndexHeaderSize]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return 0, false
	}
	if err := decodeIndexHeader(header[:]); err != nil {
		return 0, false
	}
	return lookupIndexPositionInFile(f, target, maxSize)
}

// lookupIndexPositionInFile performs the sparse-index binary search on an
// already-open, header-validated index file. Using ReadAt keeps the file
// offset-free so cached read handles can be shared by concurrent readers.
func lookupIndexPositionInFile(f *os.File, target uint64, maxSize int64) (int64, bool) {
	info, err := f.Stat()
	if err != nil || info.Size() < IndexHeaderSize {
		return 0, false
	}
	count := int((info.Size() - IndexHeaderSize) / IndexEntrySize)
	if count == 0 {
		return 0, false
	}

	// Entries are strictly increasing in both Offset and Position, and the
	// accepted range is a prefix bounded by Offset <= target and Position <
	// maxSize. Binary search touches O(log n) fixed-size entries instead of
	// reading and allocating the entire index on every FETCH.
	var raw [IndexEntrySize]byte
	readEntry := func(i int) (uint64, uint64, bool) {
		off := int64(IndexHeaderSize + i*IndexEntrySize)
		if _, err := f.ReadAt(raw[:], off); err != nil {
			return 0, 0, false
		}
		return binary.BigEndian.Uint64(raw[0:8]), binary.BigEndian.Uint64(raw[8:16]), true
	}
	lo, hi := 0, count
	for lo < hi {
		mid := lo + (hi-lo)/2
		offset, pos, ok := readEntry(mid)
		if !ok {
			return 0, false
		}
		inRange := offset <= target && (maxSize < 0 || pos < uint64(maxSize))
		if inRange {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0, false
	}
	_, pos, ok := readEntry(lo - 1)
	if !ok {
		return 0, false
	}
	return int64(pos), true
}
