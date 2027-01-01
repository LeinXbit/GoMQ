package storage

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	SyncPolicySync  = "sync"
	SyncPolicyBatch = "batch"
)

var (
	// ErrClosed is returned when appending to a closed partition log.
	ErrClosed = errors.New("storage: partition log closed")
	// ErrStorageFailed marks a partition log whose write/fsync failed. The
	// error is sticky: subsequent appends fail without touching the log.
	ErrStorageFailed = errors.New("storage: partition log failed")
	// ErrOffsetOutOfRange is returned when reading beyond the high watermark.
	ErrOffsetOutOfRange = errors.New("storage: offset out of range")
	// ErrRecordTooLarge is returned when a record payload exceeds max_message_size.
	ErrRecordTooLarge = errors.New("storage: record exceeds max message size")
	// ErrInvalidOptions is returned for invalid LogOptions values.
	ErrInvalidOptions = errors.New("storage: invalid log options")
)

// readBufPool reuses 64 KiB buffered readers across partition log reads.
var readBufPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, 64*1024) },
}

// LogOptions configures one partition's WAL.
type LogOptions struct {
	Dir            string
	MaxMessageSize int64
	SegmentSize    int64
	IndexInterval  int64
	SyncPolicy     string
	FlushInterval  time.Duration
	BatchSize      int
	// Optional observability context used by recovery logging.
	Logger    *slog.Logger
	Topic     string
	Partition int32
}

// AppendResult is the persisted identification of an appended record.
type AppendResult struct {
	Offset    uint64
	Timestamp int64
}

type appendRequest struct {
	ctx  context.Context
	recs []Record
	resp chan appendResponse
}

type appendResponse struct {
	results []AppendResult
	err     error
}

// activeSegment is the only segment currently accepting appends. It is owned
// by the writer goroutine.
type activeSegment struct {
	meta         SegmentInfo
	logFile      *os.File
	idxFile      *os.File
	lastIndexPos int64
}

// PartitionLog is a single-partition WAL with one writer goroutine and
// lock-protected committed metadata for concurrent readers.
type PartitionLog struct {
	opts LogOptions
	dir  string

	appendCh chan *appendRequest
	done     chan struct{}

	queueMu sync.RWMutex
	closing bool

	closeErr error

	// mu protects committed read-visible state.
	mu         sync.RWMutex
	segments   []SegmentInfo
	nextOffset uint64
	highWater  uint64
	totalSize  atomic.Int64

	// Read-handle cache for segment .log/.idx files; see readcache.go.
	readMu      sync.Mutex
	readHandles map[uint64]*readHandle
	readClock   uint64
	readClosed  bool

	// Writer-goroutine-only state.
	writerSegments []SegmentInfo
	active         *activeSegment
	writerNext     uint64
	writerTotal    int64
	lastSegmentID  uint64
	failedErr      error
}

// OpenPartitionLog opens or creates a partition WAL directory, scans and
// validates existing segments, repairs a legal incomplete tail in the last
// segment, validates/rebuilds sparse indexes, logs recovery statistics, and
// starts the partition writer goroutine.
func OpenPartitionLog(opts LogOptions) (_ *PartitionLog, err error) {
	recoveryStart := time.Now()
	opts = normalizeLogOptions(opts)
	if opts.Logger != nil {
		defer func() {
			if err != nil {
				opts.Logger.Error("partition log recovery failed",
					"topic", opts.Topic,
					"partition", opts.Partition,
					"error", err,
					"recovery_duration", time.Since(recoveryStart),
				)
			}
		}()
	}
	if err := validateLogOptions(opts); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("create partition directory %q: %w", opts.Dir, err)
	}
	ids, err := listSegmentIDs(opts.Dir)
	if err != nil {
		return nil, err
	}
	var (
		nextOffset         uint64
		totalRecords       uint64
		truncatedBytes     int64
		indexesRebuilt     int
		segments                 = make([]SegmentInfo, 0, len(ids))
		activeLastIndexPos int64 = -1
	)
	for i, id := range ids {
		logPath := segmentLogPath(opts.Dir, id)
		isLast := i == len(ids)-1
		scan, err := scanSegmentFile(logPath, id, isLast, opts.MaxMessageSize, opts.IndexInterval, nextOffset)
		if err != nil {
			return nil, fmt.Errorf("open partition log %q: %w", opts.Dir, err)
		}
		info := scan.Info
		if scan.TruncatedBytes > 0 {
			truncatedBytes += scan.TruncatedBytes
		}
		if info.RecordCount == 0 && !isLast {
			return nil, fmt.Errorf("%w: empty non-last segment %06d", ErrCorruptStorage, id)
		}
		lastPos, rebuilt, err := ensureSegmentIndex(opts.Dir, info, scan.Index, opts.MaxMessageSize)
		if err != nil {
			return nil, fmt.Errorf("open partition log %q: segment %06d index: %w", opts.Dir, id, err)
		}
		if rebuilt {
			indexesRebuilt++
		}
		segments = append(segments, info)
		totalRecords += info.RecordCount
		if info.RecordCount > 0 {
			nextOffset = info.LastOffset + 1
		}
		if isLast {
			activeLastIndexPos = lastPos
		}
	}

	var initialTotal int64
	for _, seg := range segments {
		initialTotal += seg.Size
	}
	l := &PartitionLog{
		opts:           opts,
		dir:            opts.Dir,
		appendCh:       make(chan *appendRequest, 1024),
		done:           make(chan struct{}),
		segments:       append([]SegmentInfo(nil), segments...),
		nextOffset:     nextOffset,
		highWater:      nextOffset,
		writerSegments: append([]SegmentInfo(nil), segments...),
		writerNext:     nextOffset,
		writerTotal:    initialTotal,
		readHandles:    make(map[uint64]*readHandle),
	}
	l.totalSize.Store(initialTotal)
	if len(segments) > 0 {
		last := segments[len(segments)-1]
		l.lastSegmentID = last.ID
		sw, err := openActiveSegment(opts.Dir, last, activeLastIndexPos)
		if err != nil {
			return nil, fmt.Errorf("open partition log %q: active segment %06d: %w", opts.Dir, last.ID, err)
		}
		l.active = sw
	}
	if len(ids) > 0 && opts.Logger != nil {
		opts.Logger.Info("partition log recovered",
			"topic", opts.Topic,
			"partition", opts.Partition,
			"segments", len(segments),
			"records", totalRecords,
			"next_offset", nextOffset,
			"truncated_bytes", truncatedBytes,
			"indexes_rebuilt", indexesRebuilt,
			"recovery_duration", time.Since(recoveryStart),
		)
	}
	go l.run()
	return l, nil
}

func normalizeLogOptions(opts LogOptions) LogOptions {
	if opts.BatchSize <= 0 {
		opts.BatchSize = 100
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = 2 * time.Millisecond
	}
	return opts
}

func validateLogOptions(opts LogOptions) error {
	if opts.Dir == "" {
		return fmt.Errorf("%w: empty directory", ErrInvalidOptions)
	}
	if opts.MaxMessageSize <= 0 || opts.MaxMessageSize > AbsoluteMaxMessageSize {
		return fmt.Errorf("%w: max message size %d out of range", ErrInvalidOptions, opts.MaxMessageSize)
	}
	if opts.SegmentSize <= 0 {
		return fmt.Errorf("%w: segment size must be positive", ErrInvalidOptions)
	}
	if opts.IndexInterval <= 0 {
		return fmt.Errorf("%w: index interval must be positive", ErrInvalidOptions)
	}
	if opts.SyncPolicy != SyncPolicySync && opts.SyncPolicy != SyncPolicyBatch {
		return fmt.Errorf("%w: unsupported sync policy %q", ErrInvalidOptions, opts.SyncPolicy)
	}
	return nil
}

// Segments returns a copy of committed segment metadata.
func (l *PartitionLog) Segments() []SegmentInfo {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]SegmentInfo(nil), l.segments...)
}

// HighWatermark returns the next offset that will be assigned (one past the
// last committed record).
func (l *PartitionLog) HighWatermark() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.highWater
}

// TotalSize returns the sum of committed segment log sizes in bytes. It is
// maintained as an atomic counter on the write path and avoids taking the
// partition lock or walking all segments on every publish.
func (l *PartitionLog) TotalSize() int64 {
	return l.totalSize.Load()
}

// NextOffset is an alias of HighWatermark in S3 (consumer offsets are S5).
func (l *PartitionLog) NextOffset() uint64 {
	return l.HighWatermark()
}

// Append persists one record and returns its assigned offset and timestamp.
func (l *PartitionLog) Append(ctx context.Context, rec Record) (AppendResult, error) {
	results, err := l.AppendBatch(ctx, []Record{rec})
	if err != nil {
		return AppendResult{}, err
	}
	if len(results) != 1 {
		return AppendResult{}, fmt.Errorf("storage: unexpected append result count %d", len(results))
	}
	return results[0], nil
}

// AppendBatch persists recs in order within one writer request. In sync mode
// the request is fsynced once before success is returned.
func (l *PartitionLog) AppendBatch(ctx context.Context, recs []Record) ([]AppendResult, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	maxPayload := l.opts.MaxMessageSize
	cloned := make([]Record, len(recs))
	for i, rec := range recs {
		size, err := RecordSize(rec)
		if err != nil {
			return nil, err
		}
		payload := int64(size - RecordOverhead)
		if payload > maxPayload {
			return nil, fmt.Errorf("%w: payload %d exceeds max_message_size %d", ErrRecordTooLarge, payload, maxPayload)
		}
		cloned[i] = cloneRecord(rec)
	}
	req := &appendRequest{
		ctx:  ctx,
		recs: cloned,
		resp: make(chan appendResponse, 1),
	}
	l.queueMu.RLock()
	if l.closing {
		l.queueMu.RUnlock()
		return nil, ErrClosed
	}
	select {
	case l.appendCh <- req:
		l.queueMu.RUnlock()
	case <-ctx.Done():
		l.queueMu.RUnlock()
		return nil, ctx.Err()
	}
	select {
	case resp := <-req.resp:
		if resp.err != nil {
			return nil, resp.err
		}
		return resp.results, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func cloneRecord(rec Record) Record {
	out := Record{Timestamp: rec.Timestamp}
	if rec.MessageID != nil {
		out.MessageID = append([]byte(nil), rec.MessageID...)
	}
	if rec.Key != nil {
		out.Key = append([]byte(nil), rec.Key...)
	}
	if rec.Value != nil {
		out.Value = append([]byte(nil), rec.Value...)
	}
	if rec.Headers != nil {
		out.Headers = make(map[string][]byte, len(rec.Headers))
		for k, v := range rec.Headers {
			if v == nil {
				out.Headers[k] = nil
				continue
			}
			out.Headers[k] = append([]byte(nil), v...)
		}
	}
	return out
}

// Close stops accepting appends, drains already accepted requests, syncs the
// active segment and closes files. It is safe to call more than once.
func (l *PartitionLog) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	l.queueMu.Lock()
	if !l.closing {
		l.closing = true
		close(l.appendCh)
	}
	l.queueMu.Unlock()
	select {
	case <-l.done:
		l.closeReadCache()
		return l.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *PartitionLog) run() {
	defer close(l.done)
	defer l.cleanupOnExit()
	for {
		first, ok := <-l.appendCh
		if !ok {
			return
		}
		batch := []*appendRequest{first}
		if l.opts.SyncPolicy == SyncPolicyBatch && l.opts.BatchSize > 1 {
			batch = l.gatherBatch(batch)
		}
		l.processBatch(batch)
	}
}

func (l *PartitionLog) gatherBatch(batch []*appendRequest) []*appendRequest {
	// First drain any requests that are already queued so concurrent writers
	// coalesce without paying an extra wait for each one.
drain:
	for len(batch) < l.opts.BatchSize {
		select {
		case req, ok := <-l.appendCh:
			if !ok {
				return batch
			}
			batch = append(batch, req)
		default:
			break drain
		}
	}
	if len(batch) >= l.opts.BatchSize {
		return batch
	}
	timer := time.NewTimer(l.opts.FlushInterval)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	for len(batch) < l.opts.BatchSize {
		select {
		case req, ok := <-l.appendCh:
			if !ok {
				return batch
			}
			batch = append(batch, req)
		case <-timer.C:
			return batch
		}
	}
	return batch
}

type pendingWrite struct {
	reqIdx  int
	rec     Record
	encoded []byte
}

func (l *PartitionLog) processBatch(batch []*appendRequest) {
	if l.failedErr != nil {
		l.respondError(batch, l.failedErr)
		return
	}
	now := time.Now().UnixMilli()
	resultsByReq := make([][]AppendResult, len(batch))
	pending := make([]pendingWrite, 0, len(batch))
	next := l.writerNext
	for reqIdx, req := range batch {
		for _, rec := range req.recs {
			if rec.Timestamp == 0 {
				rec.Timestamp = now
			}
			rec.Offset = next
			encoded, err := EncodeRecord(rec)
			if err != nil {
				failed := l.failStorage(fmt.Errorf("encode record: %w", err))
				l.respondError(batch, failed)
				return
			}
			pending = append(pending, pendingWrite{reqIdx: reqIdx, rec: rec, encoded: encoded})
			next++
		}
	}
	if len(pending) == 0 {
		for _, req := range batch {
			req.resp <- appendResponse{results: nil}
		}
		return
	}

	var batchBytes int64
	for _, p := range pending {
		if l.active != nil && l.active.meta.Size > 0 && l.active.meta.Size+int64(len(p.encoded)) > l.opts.SegmentSize {
			if err := l.rotateActive(); err != nil {
				failed := l.failStorage(err)
				l.respondError(batch, failed)
				return
			}
		}
		if l.active == nil {
			if err := l.createActiveSegment(p.rec.Offset); err != nil {
				failed := l.failStorage(err)
				l.respondError(batch, failed)
				return
			}
		}
		if err := l.appendEncoded(p.rec, p.encoded); err != nil {
			failed := l.failStorage(err)
			l.respondError(batch, failed)
			return
		}
		batchBytes += int64(len(p.encoded))
		resultsByReq[p.reqIdx] = append(resultsByReq[p.reqIdx], AppendResult{
			Offset:    p.rec.Offset,
			Timestamp: p.rec.Timestamp,
		})
	}
	if l.active == nil {
		failed := l.failStorage(fmt.Errorf("no active segment after writing"))
		l.respondError(batch, failed)
		return
	}
	if err := fileSyncHook(l.active.logFile); err != nil {
		failed := l.failStorage(fmt.Errorf("sync segment %06d: %w", l.active.meta.ID, err))
		l.respondError(batch, failed)
		return
	}
	l.writerNext = next
	l.writerTotal += batchBytes
	l.mu.Lock()
	l.segments = append([]SegmentInfo(nil), l.writerSegments...)
	l.nextOffset = next
	l.highWater = next
	l.mu.Unlock()
	l.totalSize.Store(l.writerTotal)
	for i, req := range batch {
		req.resp <- appendResponse{results: resultsByReq[i]}
	}
}

func (l *PartitionLog) respondError(batch []*appendRequest, err error) {
	for _, req := range batch {
		req.resp <- appendResponse{err: err}
	}
}

func (l *PartitionLog) failStorage(cause error) error {
	if l.failedErr == nil {
		l.failedErr = fmt.Errorf("%w: %w", ErrStorageFailed, cause)
	}
	return l.failedErr
}

func (l *PartitionLog) appendEncoded(rec Record, encoded []byte) error {
	sw := l.active
	if sw == nil {
		return fmt.Errorf("storage: no active segment")
	}
	first := sw.meta.RecordCount == 0
	pos := sw.meta.Size
	n, err := fileWriteHook(sw.logFile, encoded)
	if err != nil {
		return fmt.Errorf("write segment %06d at byte %d: %w", sw.meta.ID, pos, err)
	}
	if n != len(encoded) {
		return fmt.Errorf("write segment %06d at byte %d: %w", sw.meta.ID, pos, io.ErrShortWrite)
	}
	if sw.lastIndexPos < 0 || pos >= sw.lastIndexPos+l.opts.IndexInterval {
		var entry [IndexEntrySize]byte
		binary.BigEndian.PutUint64(entry[0:8], rec.Offset)
		binary.BigEndian.PutUint64(entry[8:16], uint64(pos))
		wn, werr := fileWriteHook(sw.idxFile, entry[:])
		if werr != nil {
			return fmt.Errorf("write index segment %06d: %w", sw.meta.ID, werr)
		}
		if wn != len(entry) {
			return fmt.Errorf("write index segment %06d: %w", sw.meta.ID, io.ErrShortWrite)
		}
		sw.lastIndexPos = pos
	}
	sw.meta.Size = pos + int64(len(encoded))
	sw.meta.RecordCount++
	if first {
		sw.meta.BaseOffset = rec.Offset
	}
	sw.meta.LastOffset = rec.Offset
	if n := len(l.writerSegments); n > 0 && l.writerSegments[n-1].ID == sw.meta.ID {
		l.writerSegments[n-1] = sw.meta
	} else {
		l.writerSegments = append(l.writerSegments, sw.meta)
	}
	return nil
}

func (l *PartitionLog) rotateActive() error {
	sw := l.active
	if sw == nil {
		return nil
	}
	if err := fileSyncHook(sw.logFile); err != nil {
		return fmt.Errorf("sync segment %06d before roll: %w", sw.meta.ID, err)
	}
	if err := fileSyncHook(sw.idxFile); err != nil {
		return fmt.Errorf("sync index segment %06d before roll: %w", sw.meta.ID, err)
	}
	if err := sw.logFile.Close(); err != nil {
		return fmt.Errorf("close segment %06d: %w", sw.meta.ID, err)
	}
	if err := sw.idxFile.Close(); err != nil {
		return fmt.Errorf("close index segment %06d: %w", sw.meta.ID, err)
	}
	l.active = nil
	return nil
}

func (l *PartitionLog) createActiveSegment(firstOffset uint64) error {
	id := l.lastSegmentID + 1
	sw, err := createSegmentWriter(l.dir, id, l.opts, firstOffset)
	if err != nil {
		return err
	}
	l.lastSegmentID = id
	l.active = sw
	l.writerSegments = append(l.writerSegments, sw.meta)
	return nil
}

func openActiveSegment(dir string, meta SegmentInfo, lastIndexPos int64) (*activeSegment, error) {
	logPath := segmentLogPath(dir, meta.ID)
	idxPath := segmentIndexPath(dir, meta.ID)
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}
	idxFile, err := os.OpenFile(idxPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("open index file: %w", err)
	}
	return &activeSegment{
		meta:         meta,
		logFile:      logFile,
		idxFile:      idxFile,
		lastIndexPos: lastIndexPos,
	}, nil
}

func createSegmentWriter(dir string, id uint64, opts LogOptions, firstOffset uint64) (*activeSegment, error) {
	logPath := segmentLogPath(dir, id)
	idxPath := segmentIndexPath(dir, id)
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create segment %06d log: %w", id, err)
	}
	cleanup := func() {
		_ = logFile.Close()
		_ = os.Remove(logPath)
	}
	idxFile, err := os.OpenFile(idxPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("create segment %06d index: %w", id, err)
	}
	cleanupBoth := func() {
		_ = idxFile.Close()
		_ = os.Remove(idxPath)
		cleanup()
	}
	if _, err := fileWriteHook(idxFile, encodeIndexFile(nil)); err != nil {
		cleanupBoth()
		return nil, fmt.Errorf("write segment %06d index header: %w", id, err)
	}
	if err := fileSyncHook(idxFile); err != nil {
		cleanupBoth()
		return nil, fmt.Errorf("sync segment %06d index header: %w", id, err)
	}
	if err := syncDir(dir); err != nil {
		cleanupBoth()
		return nil, fmt.Errorf("sync partition directory after creating segment %06d: %w", id, err)
	}
	return &activeSegment{
		meta: SegmentInfo{
			ID:          id,
			BaseOffset:  firstOffset,
			LastOffset:  firstOffset,
			RecordCount: 0,
			Size:        0,
		},
		logFile:      logFile,
		idxFile:      idxFile,
		lastIndexPos: -1,
	}, nil
}

func (l *PartitionLog) cleanupOnExit() {
	if l.active == nil {
		return
	}
	sw := l.active
	l.active = nil
	if l.failedErr == nil {
		if err := fileSyncHook(sw.logFile); err != nil && l.closeErr == nil {
			l.closeErr = fmt.Errorf("sync segment %06d on close: %w", sw.meta.ID, err)
		}
		if err := fileSyncHook(sw.idxFile); err != nil && l.closeErr == nil {
			l.closeErr = fmt.Errorf("sync index segment %06d on close: %w", sw.meta.ID, err)
		}
	}
	if err := sw.logFile.Close(); err != nil && l.closeErr == nil {
		l.closeErr = fmt.Errorf("close segment %06d: %w", sw.meta.ID, err)
	}
	if err := sw.idxFile.Close(); err != nil && l.closeErr == nil {
		l.closeErr = fmt.Errorf("close index segment %06d: %w", sw.meta.ID, err)
	}
}

// Read reads up to maxCount committed records starting at offset, stopping
// before exceeding maxBytes when maxBytes > 0 (at least one record is returned
// when available). It uses the sparse index of the starting segment to seek
// close to offset and then scans sequentially, verifying every record.
func (l *PartitionLog) Read(offset uint64, maxCount int, maxBytes int64) ([]Record, error) {
	if maxCount <= 0 {
		return nil, nil
	}
	l.mu.RLock()
	hw := l.highWater
	// l.segments is replaced (never mutated) under l.mu, so reading its slice
	// header is safe after releasing the lock.
	segs := l.segments
	l.mu.RUnlock()
	if offset > hw {
		return nil, fmt.Errorf("%w: offset %d, high watermark %d", ErrOffsetOutOfRange, offset, hw)
	}
	if offset == hw {
		return nil, nil
	}
	// Segments are sorted and cover a contiguous range below highWater. An
	// active segment may be empty (RecordCount == 0) after rolling but before
	// its first append; its LastOffset equals the next offset to assign, so
	// LastOffset is monotonic across all segments. Binary search the first
	// segment whose LastOffset reaches offset, then skip an empty active tail
	// only if it cannot contain committed records (offset < hw).
	startIdx := sort.Search(len(segs), func(i int) bool {
		return segs[i].LastOffset >= offset
	})
	for startIdx < len(segs) && segs[startIdx].RecordCount == 0 {
		startIdx++
	}
	if startIdx >= len(segs) {
		return nil, fmt.Errorf("%w: offset %d not covered by segments", ErrCorruptStorage, offset)
	}
	first := segs[startIdx]
	if offset < first.BaseOffset || offset > first.LastOffset {
		return nil, fmt.Errorf("%w: offset %d not covered by segments", ErrCorruptStorage, offset)
	}

	var (
		out        []Record
		totalBytes int64
		want       = offset
		stopped    bool
	)
	initialCap := maxCount
	if avail := hw - offset; avail < uint64(initialCap) {
		initialCap = int(avail)
	}
	if initialCap > 0 {
		out = make([]Record, 0, initialCap)
	}
	for idx := startIdx; idx < len(segs) && !stopped; idx++ {
		s := segs[idx]
		if s.RecordCount == 0 {
			continue
		}
		if want < s.BaseOffset || want > s.LastOffset {
			return nil, fmt.Errorf("%w: offset %d not in segment %06d range [%d,%d]", ErrCorruptStorage, want, s.ID, s.BaseOffset, s.LastOffset)
		}
		lease, err := l.acquireSegmentReadLease(s.ID)
		if err != nil {
			return nil, fmt.Errorf("%w: open segment %06d: %w", ErrCorruptStorage, s.ID, err)
		}
		startPos := int64(0)
		if want > s.BaseOffset && lease.h.idxUsable {
			if pos, ok := lookupIndexPositionInFile(lease.h.idxFile, want, s.Size); ok {
				startPos = pos
			}
		}
		remaining := s.Size - startPos
		if remaining < 0 {
			remaining = 0
		}
		section := io.NewSectionReader(lease.h.logFile, startPos, remaining)
		br := readBufPool.Get().(*bufio.Reader)
		br.Reset(section)
		pos := startPos
		for {
			rec, n, err := ReadRecord(br, l.opts.MaxMessageSize)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				br.Reset(nil)
				readBufPool.Put(br)
				l.releaseSegmentReadLease(lease)
				return nil, fmt.Errorf("%w: segment %06d at byte %d: %w", ErrCorruptStorage, s.ID, pos, err)
			}
			recPos := pos
			pos += int64(n)
			if rec.Offset < want {
				continue
			}
			if rec.Offset > want {
				br.Reset(nil)
				readBufPool.Put(br)
				l.releaseSegmentReadLease(lease)
				return nil, fmt.Errorf("%w: segment %06d at byte %d: offset %d, want %d", ErrCorruptStorage, s.ID, recPos, rec.Offset, want)
			}
			recSize, err := RecordSize(rec)
			if err != nil {
				br.Reset(nil)
				readBufPool.Put(br)
				l.releaseSegmentReadLease(lease)
				return nil, fmt.Errorf("%w: segment %06d at byte %d: %w", ErrCorruptStorage, s.ID, recPos, err)
			}
			if len(out) > 0 && maxBytes > 0 && totalBytes+int64(recSize) > maxBytes {
				stopped = true
				break
			}
			out = append(out, rec)
			totalBytes += int64(recSize)
			want++
			if len(out) >= maxCount || want >= hw {
				stopped = true
				break
			}
		}
		br.Reset(nil)
		readBufPool.Put(br)
		l.releaseSegmentReadLease(lease)
	}
	if !stopped && len(out) < maxCount && want < hw {
		return nil, fmt.Errorf("%w: missing offsets after %d up to high watermark %d", ErrCorruptStorage, want, hw)
	}
	return out, nil
}
