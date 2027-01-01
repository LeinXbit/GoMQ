package storage

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

const (
	defaultOffsetsCompactionMinBytes = int64(4 << 20) // 4 MiB append log before rewrite is considered
	defaultOffsetsCompactionMinWaste = int64(1024)    // require at least this many superseded records
)

// OffsetsLogOptions tunes automatic offsets.log snapshot compaction. Zero
// values select defaults; negative values disable compaction.
type OffsetsLogOptions struct {
	CompactionMinBytes        int64
	CompactionMinWasteRecords int64
}

func (o OffsetsLogOptions) normalized() (minBytes, minWaste int64) {
	minBytes = o.CompactionMinBytes
	if minBytes == 0 {
		minBytes = defaultOffsetsCompactionMinBytes
	}
	minWaste = o.CompactionMinWasteRecords
	if minWaste == 0 {
		minWaste = defaultOffsetsCompactionMinWaste
	}
	return minBytes, minWaste
}

// Consumer offsets log v1 format constants (docs/storage.md section 8).
const (
	OffsetsMagic         uint32 = 0x474D514F // ASCII "GMQO"
	OffsetsVersion       uint8  = 1
	OffsetsHeaderSize           = 12 // Magic(4) + Version(1) + Reserved(3) + Length(4)
	OffsetsFixedBodySize        = 24 // GroupLen + TopicLen + Partition + Offset + Timestamp
	OffsetsCRCSize              = 4
	OffsetsMinLength            = OffsetsFixedBodySize
	OffsetsMaxLength            = OffsetsFixedBodySize + model.MaxGroupNameLen + model.MaxTopicNameLen
)

var (
	// ErrOffsetsLogOpen indicates the offsets log could not be opened.
	ErrOffsetsLogOpen = errors.New("storage: cannot open offsets log")
)

// OffsetEntry is one persisted Consumer committed-offset record.
type OffsetEntry struct {
	Group     string
	Topic     string
	Partition int32
	Offset    uint64 // next offset to consume (continuous committed watermark)
	Timestamp int64  // Unix milliseconds
}

// OffsetKey identifies a Consumer Group's committed offset on one partition.
type OffsetKey struct {
	Group     string
	Topic     string
	Partition int32
}

// OffsetsLogPath returns <data_dir>/consumer_offsets/offsets.log.
func OffsetsLogPath(dataDir string) string {
	return filepath.Join(dataDir, "consumer_offsets", "offsets.log")
}

// OffsetRecordSize returns the encoded size of an offset record, validating fields.
func OffsetRecordSize(entry OffsetEntry) (int, error) {
	if err := validateOffsetEntry(entry); err != nil {
		return 0, err
	}
	return OffsetsHeaderSize + OffsetsFixedBodySize + len(entry.Group) + len(entry.Topic) + OffsetsCRCSize, nil
}

func validateOffsetEntry(entry OffsetEntry) error {
	if err := model.ValidateGroupName(entry.Group); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if err := model.ValidateTopicName(entry.Topic); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if entry.Partition < 0 || entry.Partition >= model.MaxPartitionsPerTopic {
		return fmt.Errorf("%w: partition %d out of range [0,%d)", ErrInvalidRecord, entry.Partition, model.MaxPartitionsPerTopic)
	}
	return nil
}

// EncodeOffsetRecord encodes one offsets log record (including CRC32C).
func EncodeOffsetRecord(entry OffsetEntry) ([]byte, error) {
	if err := validateOffsetEntry(entry); err != nil {
		return nil, err
	}
	length := OffsetsFixedBodySize + len(entry.Group) + len(entry.Topic)
	buf := make([]byte, OffsetsHeaderSize+length+OffsetsCRCSize)
	binary.BigEndian.PutUint32(buf[0:4], OffsetsMagic)
	buf[4] = OffsetsVersion
	// buf[5:8] reserved, zero.
	binary.BigEndian.PutUint32(buf[8:12], uint32(length))

	body := buf[OffsetsHeaderSize : OffsetsHeaderSize+length]
	binary.BigEndian.PutUint16(body[0:2], uint16(len(entry.Group)))
	binary.BigEndian.PutUint16(body[2:4], uint16(len(entry.Topic)))
	binary.BigEndian.PutUint32(body[4:8], uint32(entry.Partition))
	binary.BigEndian.PutUint64(body[8:16], entry.Offset)
	binary.BigEndian.PutUint64(body[16:24], uint64(entry.Timestamp))
	copy(body[24:], entry.Group)
	copy(body[24+len(entry.Group):], entry.Topic)

	crc := crc32.Checksum(buf[:OffsetsHeaderSize+length], crcTable)
	binary.BigEndian.PutUint32(buf[OffsetsHeaderSize+length:], crc)
	return buf, nil
}

func validateOffsetsPartialHeader(prefix []byte) error {
	n := len(prefix)
	if n >= 4 {
		if magic := binary.BigEndian.Uint32(prefix[0:4]); magic != OffsetsMagic {
			return fmt.Errorf("%w: invalid offsets record magic 0x%08x", ErrCorruptRecord, magic)
		}
	}
	if n >= 5 && prefix[4] != OffsetsVersion {
		return fmt.Errorf("%w: unsupported offsets record version %d", ErrCorruptRecord, prefix[4])
	}
	if n >= 8 && (prefix[5] != 0 || prefix[6] != 0 || prefix[7] != 0) {
		return fmt.Errorf("%w: non-zero reserved bytes in offsets record", ErrCorruptRecord)
	}
	return nil
}

func validateOffsetsHeader(header []byte) (uint32, error) {
	if err := validateOffsetsPartialHeader(header); err != nil {
		return 0, err
	}
	length := binary.BigEndian.Uint32(header[8:12])
	if length < OffsetsMinLength || length > OffsetsMaxLength {
		return 0, fmt.Errorf("%w: invalid offsets record length %d (want [%d,%d])", ErrCorruptRecord, length, OffsetsMinLength, OffsetsMaxLength)
	}
	return length, nil
}

// DecodeOffsetRecord strictly decodes one complete offsets log record.
// Truncated inputs return ErrIncompleteRecord; malformed fields/CRC return
// ErrCorruptRecord (CRC failures also match ErrCRCMismatch).
func DecodeOffsetRecord(data []byte) (OffsetEntry, error) {
	if len(data) < OffsetsHeaderSize {
		if err := validateOffsetsPartialHeader(data); err != nil {
			return OffsetEntry{}, err
		}
		return OffsetEntry{}, fmt.Errorf("%w: truncated offsets header (%d bytes)", ErrIncompleteRecord, len(data))
	}
	length, err := validateOffsetsHeader(data[:OffsetsHeaderSize])
	if err != nil {
		return OffsetEntry{}, err
	}
	total := OffsetsHeaderSize + int(length) + OffsetsCRCSize
	if len(data) < total {
		return OffsetEntry{}, fmt.Errorf("%w: truncated offsets record (%d of %d bytes)", ErrIncompleteRecord, len(data), total)
	}
	if len(data) > total {
		return OffsetEntry{}, fmt.Errorf("%w: offsets record has %d trailing bytes", ErrCorruptRecord, len(data)-total)
	}
	wantCRC := binary.BigEndian.Uint32(data[OffsetsHeaderSize+int(length):])
	gotCRC := crc32.Checksum(data[:OffsetsHeaderSize+int(length)], crcTable)
	if gotCRC != wantCRC {
		return OffsetEntry{}, fmt.Errorf("%w: %w: offsets record crc 0x%08x, want 0x%08x", ErrCorruptRecord, ErrCRCMismatch, gotCRC, wantCRC)
	}

	body := data[OffsetsHeaderSize : OffsetsHeaderSize+int(length)]
	groupLen := int(binary.BigEndian.Uint16(body[0:2]))
	topicLen := int(binary.BigEndian.Uint16(body[2:4]))
	if groupLen+topicLen+OffsetsFixedBodySize != int(length) {
		return OffsetEntry{}, fmt.Errorf("%w: offsets record length %d does not match group/topic lengths %d+%d", ErrCorruptRecord, length, groupLen, topicLen)
	}
	if groupLen < 1 || groupLen > model.MaxGroupNameLen {
		return OffsetEntry{}, fmt.Errorf("%w: invalid group length %d", ErrCorruptRecord, groupLen)
	}
	if topicLen < 1 || topicLen > model.MaxTopicNameLen {
		return OffsetEntry{}, fmt.Errorf("%w: invalid topic length %d", ErrCorruptRecord, topicLen)
	}
	entry := OffsetEntry{
		Group:     string(body[24 : 24+groupLen]),
		Topic:     string(body[24+groupLen : 24+groupLen+topicLen]),
		Partition: int32(binary.BigEndian.Uint32(body[4:8])),
		Offset:    binary.BigEndian.Uint64(body[8:16]),
		Timestamp: int64(binary.BigEndian.Uint64(body[16:24])),
	}
	if err := model.ValidateGroupName(entry.Group); err != nil {
		return OffsetEntry{}, fmt.Errorf("%w: %v", ErrCorruptRecord, err)
	}
	if err := model.ValidateTopicName(entry.Topic); err != nil {
		return OffsetEntry{}, fmt.Errorf("%w: %v", ErrCorruptRecord, err)
	}
	if entry.Partition < 0 || entry.Partition >= model.MaxPartitionsPerTopic {
		return OffsetEntry{}, fmt.Errorf("%w: partition %d out of range", ErrCorruptRecord, entry.Partition)
	}
	return entry, nil
}

// ReadOffsetRecord reads one offsets log record from r. Clean EOF at a record
// boundary returns io.EOF; a physically truncated tail returns ErrIncompleteRecord;
// invalid header fields or CRC return ErrCorruptRecord (and ErrCRCMismatch).
func ReadOffsetRecord(r io.Reader) (OffsetEntry, int, error) {
	var header [OffsetsHeaderSize]byte
	n, err := io.ReadFull(r, header[:])
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return OffsetEntry{}, 0, io.EOF
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			if perr := validateOffsetsPartialHeader(header[:n]); perr != nil {
				return OffsetEntry{}, 0, perr
			}
			return OffsetEntry{}, 0, fmt.Errorf("%w: truncated offsets header (%d bytes)", ErrIncompleteRecord, n)
		}
		return OffsetEntry{}, 0, err
	}
	length, err := validateOffsetsHeader(header[:])
	if err != nil {
		return OffsetEntry{}, 0, err
	}
	rest := make([]byte, int(length)+OffsetsCRCSize)
	n, err = io.ReadFull(r, rest)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return OffsetEntry{}, 0, fmt.Errorf("%w: truncated offsets record body (%d bytes)", ErrIncompleteRecord, n)
		}
		return OffsetEntry{}, 0, err
	}
	buf := make([]byte, 0, OffsetsHeaderSize+len(rest))
	buf = append(buf, header[:]...)
	buf = append(buf, rest...)
	entry, err := DecodeOffsetRecord(buf)
	if err != nil {
		return OffsetEntry{}, 0, err
	}
	return entry, len(buf), nil
}

// OffsetsLog is the append-only consumer offsets log. Appends fsync before
// returning; the in-memory latest committed offset map is updated only after
// the fsync succeeds. A writer goroutine coalesces concurrent appends into one
// write+fsync (group commit) while preserving per-caller durability semantics.
// When the log accumulates significant superseded records it is atomically
// rewritten as a compact snapshot of the latest offset per key.
type OffsetsLog struct {
	path string

	mu        sync.RWMutex
	entries   map[OffsetKey]uint64
	failedErr error // writer goroutine only

	// Writer-goroutine-only compaction state.
	timestamps      map[OffsetKey]int64
	recordCount     int64
	fileSize        int64
	nextCompactAt   int64
	compactMinBytes int64
	compactMinWaste int64

	queueMu  sync.RWMutex
	closing  bool
	closed   bool
	file     *os.File // writer goroutine only after Open returns
	appendCh chan *offsetAppendRequest
	done     chan struct{}
	closeErr error
}

type offsetAppendRequest struct {
	ctx   context.Context
	data  []byte
	entry OffsetEntry
	resp  chan error
}

const (
	offsetsAppendQueueSize = 256
	maxOffsetsAppendBatch  = 256
)

// OpenOffsetsLog opens or creates <data_dir>/consumer_offsets/offsets.log,
// recovers existing records, truncates a legal incomplete tail, and rejects
// corruption or committed-offset regression.
func OpenOffsetsLog(dataDir string) (*OffsetsLog, error) {
	return OpenOffsetsLogWithOptions(dataDir, OffsetsLogOptions{})
}

// OpenOffsetsLogWithOptions is OpenOffsetsLog with explicit compaction tuning.
func OpenOffsetsLogWithOptions(dataDir string, opts OffsetsLogOptions) (*OffsetsLog, error) {
	dir := filepath.Join(dataDir, "consumer_offsets")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("%w: create directory %q: %w", ErrOffsetsLogOpen, dir, err)
	}
	path := OffsetsLogPath(dataDir)
	_, statErr := os.Stat(path)
	existed := statErr == nil
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("%w: open %q: %w", ErrOffsetsLogOpen, path, err)
	}
	if !existed {
		if err := syncDir(dir); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("%w: sync created offsets log %q: %w", ErrOffsetsLogOpen, path, err)
		}
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("%w: stat %q: %w", ErrOffsetsLogOpen, path, err)
	}

	entries := make(map[OffsetKey]uint64)
	timestamps := make(map[OffsetKey]int64)
	recordCount, fileSize := int64(0), int64(0)
	if stat.Size() > 0 {
		rf, err := os.Open(path)
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("%w: open %q for scan: %w", ErrOffsetsLogOpen, path, err)
		}
		br := bufio.NewReaderSize(rf, 64*1024)
		var pos int64
		truncated := false
		var scanErr error
		for {
			entry, n, err := ReadOffsetRecord(br)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				if errors.Is(err, ErrIncompleteRecord) && !errors.Is(err, ErrCorruptRecord) {
					if terr := file.Truncate(pos); terr != nil {
						scanErr = fmt.Errorf("%w: truncate incomplete tail of %s at byte %d: %w", ErrCorruptStorage, filepath.Base(path), pos, terr)
					} else if serr := fileSyncHook(file); serr != nil {
						scanErr = fmt.Errorf("%w: sync truncated %s at byte %d: %w", ErrCorruptStorage, filepath.Base(path), pos, serr)
					} else {
						truncated = true
					}
					break
				}
				scanErr = fmt.Errorf("%w: %s at byte %d: %w", ErrCorruptStorage, filepath.Base(path), pos, err)
				break
			}
			key := OffsetKey{Group: entry.Group, Topic: entry.Topic, Partition: entry.Partition}
			if prev, ok := entries[key]; ok && entry.Offset < prev {
				scanErr = fmt.Errorf("%w: %s at byte %d: committed offset %d regresses from %d for group %q topic %q partition %d",
					ErrCorruptStorage, filepath.Base(path), pos, entry.Offset, prev, entry.Group, entry.Topic, entry.Partition)
				break
			}
			entries[key] = entry.Offset
			timestamps[key] = entry.Timestamp
			recordCount++
			pos += int64(n)
		}
		_ = rf.Close()
		if scanErr != nil {
			_ = file.Close()
			return nil, scanErr
		}
		if !truncated && pos != stat.Size() {
			_ = file.Close()
			return nil, fmt.Errorf("%w: %s scanned %d bytes, file size %d", ErrCorruptStorage, filepath.Base(path), pos, stat.Size())
		}
		fileSize = pos
	}

	minBytes, minWaste := opts.normalized()
	l := &OffsetsLog{
		path:            path,
		file:            file,
		entries:         entries,
		timestamps:      timestamps,
		recordCount:     recordCount,
		fileSize:        fileSize,
		compactMinBytes: minBytes,
		compactMinWaste: minWaste,
		appendCh:        make(chan *offsetAppendRequest, offsetsAppendQueueSize),
		done:            make(chan struct{}),
	}
	go l.run()
	return l, nil
}

// Entries returns a snapshot of the latest committed offset per key.
func (l *OffsetsLog) Entries() map[OffsetKey]uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make(map[OffsetKey]uint64, len(l.entries))
	for k, v := range l.entries {
		out[k] = v
	}
	return out
}

// Lookup returns the latest committed offset for a group/topic/partition, or 0.
func (l *OffsetsLog) Lookup(group, topic string, partition int32) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.entries[OffsetKey{Group: group, Topic: topic, Partition: partition}]
}

func (l *OffsetsLog) fail(cause error) error {
	l.failedErr = cause
	return fmt.Errorf("%w: %w", ErrStorageFailed, cause)
}

func (l *OffsetsLog) rollback(size int64) {
	_ = l.file.Truncate(size)
	_ = fileSyncHook(l.file)
}

func respondAppendBatch(batch []*offsetAppendRequest, err error) {
	for _, req := range batch {
		req.resp <- err
	}
}

// Append persists one committed offset record and fsyncs before returning.
// Write/fsync failures leave the in-memory committed map unchanged, attempt
// to roll the file back, and make subsequent appends fail sticky.
func (l *OffsetsLog) Append(ctx context.Context, entry OffsetEntry) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if entry.Timestamp == 0 {
		entry.Timestamp = time.Now().UnixMilli()
	}
	data, err := EncodeOffsetRecord(entry)
	if err != nil {
		return err
	}
	req := &offsetAppendRequest{
		ctx:   ctx,
		data:  data,
		entry: entry,
		resp:  make(chan error, 1),
	}
	l.queueMu.RLock()
	if l.closing {
		l.queueMu.RUnlock()
		return ErrClosed
	}
	select {
	case l.appendCh <- req:
		l.queueMu.RUnlock()
	case <-ctx.Done():
		l.queueMu.RUnlock()
		return ctx.Err()
	}
	select {
	case err := <-req.resp:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *OffsetsLog) run() {
	defer close(l.done)
	for first := range l.appendCh {
		batch := []*offsetAppendRequest{first}
	drain:
		for len(batch) < maxOffsetsAppendBatch {
			select {
			case req, ok := <-l.appendCh:
				if !ok {
					break drain
				}
				batch = append(batch, req)
			default:
				break drain
			}
		}
		l.processAppendBatch(batch)
	}
	if l.file != nil {
		l.closeErr = l.file.Close()
	}
}

func (l *OffsetsLog) processAppendBatch(batch []*offsetAppendRequest) {
	active := make([]*offsetAppendRequest, 0, len(batch))
	for _, req := range batch {
		if err := req.ctx.Err(); err != nil {
			req.resp <- err
			continue
		}
		active = append(active, req)
	}
	if len(active) == 0 {
		return
	}
	if l.failedErr != nil {
		respondAppendBatch(active, fmt.Errorf("%w: %v", ErrStorageFailed, l.failedErr))
		return
	}
	total := 0
	for _, req := range active {
		total += len(req.data)
	}
	buf := make([]byte, 0, total)
	for _, req := range active {
		buf = append(buf, req.data...)
	}
	stat, err := l.file.Stat()
	if err != nil {
		respondAppendBatch(active, l.fail(fmt.Errorf("stat offsets log: %w", err)))
		return
	}
	startSize := stat.Size()
	if _, err := l.file.Seek(startSize, io.SeekStart); err != nil {
		respondAppendBatch(active, l.fail(fmt.Errorf("seek offsets log: %w", err)))
		return
	}
	n, err := fileWriteHook(l.file, buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		l.rollback(startSize)
		respondAppendBatch(active, l.fail(fmt.Errorf("write offsets record: %w", err)))
		return
	}
	if err := fileSyncHook(l.file); err != nil {
		l.rollback(startSize)
		respondAppendBatch(active, l.fail(fmt.Errorf("sync offsets log: %w", err)))
		return
	}
	l.mu.Lock()
	for _, req := range active {
		key := OffsetKey{Group: req.entry.Group, Topic: req.entry.Topic, Partition: req.entry.Partition}
		l.entries[key] = req.entry.Offset
		l.timestamps[key] = req.entry.Timestamp
	}
	l.mu.Unlock()
	l.recordCount += int64(len(active))
	l.fileSize += int64(len(buf))
	respondAppendBatch(active, nil)
	l.maybeCompact()
}

// maybeCompact rewrites the append-only log as a latest-per-key snapshot once
// it has grown past the configured byte threshold and accumulated enough
// superseded records. Compaction failure after the durable append response is
// best-effort: the old log remains usable when replacement has not happened.
func (l *OffsetsLog) maybeCompact() {
	if l.compactMinBytes < 0 || l.compactMinWaste < 0 {
		return
	}
	if l.fileSize < l.compactMinBytes || l.recordCount < l.nextCompactAt {
		return
	}
	if l.recordCount-int64(len(l.entries)) < l.compactMinWaste {
		return
	}
	if err := l.compact(); err != nil && l.failedErr == nil {
		// Back off before retrying a best-effort rewrite that did not replace
		// the log, avoiding repeated temp writes on every append.
		backoff := l.compactMinWaste
		if backoff < 1024 {
			backoff = 1024
		}
		l.nextCompactAt = l.recordCount + backoff
	}
}

func (l *OffsetsLog) compact() error {
	l.mu.RLock()
	entries := make([]OffsetEntry, 0, len(l.entries))
	for key, offset := range l.entries {
		entries = append(entries, OffsetEntry{
			Group:     key.Group,
			Topic:     key.Topic,
			Partition: key.Partition,
			Offset:    offset,
			Timestamp: l.timestamps[key],
		})
	}
	l.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Group != entries[j].Group {
			return entries[i].Group < entries[j].Group
		}
		if entries[i].Topic != entries[j].Topic {
			return entries[i].Topic < entries[j].Topic
		}
		return entries[i].Partition < entries[j].Partition
	})

	var buf []byte
	for _, entry := range entries {
		enc, err := EncodeOffsetRecord(entry)
		if err != nil {
			return fmt.Errorf("encode offsets compaction snapshot: %w", err)
		}
		buf = append(buf, enc...)
	}

	tmpPath := l.path + ".compact.tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create offsets compaction temp: %w", err)
	}
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if len(buf) > 0 {
		n, werr := fileWriteHook(tmp, buf)
		if werr == nil && n != len(buf) {
			werr = io.ErrShortWrite
		}
		if werr != nil {
			cleanupTmp()
			return fmt.Errorf("write offsets compaction snapshot: %w", werr)
		}
	}
	if err := fileSyncHook(tmp); err != nil {
		cleanupTmp()
		return fmt.Errorf("sync offsets compaction snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close offsets compaction snapshot: %w", err)
	}

	if err := os.Rename(tmpPath, l.path); err != nil {
		// Windows cannot always replace a file that is still open. Close the
		// old writer handle and retry; the old file is still intact on disk.
		old := l.file
		oldClosed := false
		if old != nil {
			if cerr := old.Close(); cerr != nil {
				_ = os.Remove(tmpPath)
				return fmt.Errorf("close old offsets log before compaction replace: %w", cerr)
			}
			oldClosed = true
			l.file = nil
		}
		if rerr := os.Rename(tmpPath, l.path); rerr != nil {
			_ = os.Remove(tmpPath)
			if oldClosed {
				reopened, oerr := os.OpenFile(l.path, os.O_RDWR, 0o644)
				if oerr != nil {
					l.failedErr = fmt.Errorf("reopen offsets log after failed compaction: %w", oerr)
					return l.failedErr
				}
				l.file = reopened
			}
			return fmt.Errorf("replace offsets log with compaction snapshot: %w", rerr)
		}
	} else if l.file != nil {
		_ = l.file.Close()
		l.file = nil
	}

	if err := syncDir(filepath.Dir(l.path)); err != nil {
		l.failedErr = fmt.Errorf("sync offsets log directory after compaction: %w", err)
		return l.failedErr
	}
	newFile, err := os.OpenFile(l.path, os.O_RDWR, 0o644)
	if err != nil {
		l.failedErr = fmt.Errorf("open compacted offsets log: %w", err)
		return l.failedErr
	}
	l.file = newFile
	l.recordCount = int64(len(entries))
	l.fileSize = int64(len(buf))
	l.nextCompactAt = 0
	return nil
}

// Close closes the offsets log. It is idempotent.
func (l *OffsetsLog) Close() error {
	l.queueMu.Lock()
	if l.closed {
		l.queueMu.Unlock()
		return nil
	}
	if l.closing {
		l.queueMu.Unlock()
		<-l.done
		return nil
	}
	l.closing = true
	close(l.appendCh)
	l.queueMu.Unlock()
	<-l.done
	l.queueMu.Lock()
	l.closed = true
	l.queueMu.Unlock()
	return l.closeErr
}
