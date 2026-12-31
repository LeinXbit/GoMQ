package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testLogOptions(t *testing.T) LogOptions {
	t.Helper()
	return LogOptions{
		Dir:            t.TempDir(),
		MaxMessageSize: 1024,
		SegmentSize:    400,
		IndexInterval:  256,
		SyncPolicy:     SyncPolicySync,
		FlushInterval:  5 * time.Millisecond,
		BatchSize:      10,
	}
}

// fixedRecord builds a record whose encoded size is exactly 100 bytes:
// 45 overhead + 4 message ID + 1 key + 50 value.
func fixedRecord(i int) Record {
	return Record{
		Timestamp: int64(1700000000000 + i),
		MessageID: []byte(fmt.Sprintf("m%03d", i)),
		Key:       []byte("k"),
		Value:     []byte(fmt.Sprintf("value-%03d-%s", i, strings.Repeat("x", 40))),
	}
}

func TestSegmentRollingSparseIndexAndRestart(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}

	const total = 30
	records := make([]Record, total)
	for i := range records {
		records[i] = fixedRecord(i)
	}
	results, err := log.AppendBatch(ctx, records)
	if err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	if len(results) != total {
		t.Fatalf("results len = %d, want %d", len(results), total)
	}
	for i, res := range results {
		if res.Offset != uint64(i) || res.Timestamp != records[i].Timestamp {
			t.Fatalf("result %d = %+v, want offset %d timestamp %d", i, res, i, records[i].Timestamp)
		}
	}

	segs := log.Segments()
	if len(segs) != 8 {
		t.Fatalf("segment count = %d, want 8 (%+v)", len(segs), segs)
	}
	var totalRecords uint64
	expectedOffset := uint64(0)
	for i, s := range segs {
		if s.ID != uint64(i+1) {
			t.Fatalf("segment %d ID = %d, want %d", i, s.ID, i+1)
		}
		if s.RecordCount == 0 {
			t.Fatalf("segment %06d unexpectedly empty", s.ID)
		}
		if s.Size > opts.SegmentSize {
			t.Fatalf("segment %06d size %d exceeds %d", s.ID, s.Size, opts.SegmentSize)
		}
		if s.BaseOffset != expectedOffset {
			t.Fatalf("segment %06d base = %d, want %d", s.ID, s.BaseOffset, expectedOffset)
		}
		if s.LastOffset != s.BaseOffset+s.RecordCount-1 {
			t.Fatalf("segment %06d last = %d, base=%d count=%d", s.ID, s.LastOffset, s.BaseOffset, s.RecordCount)
		}
		expectedOffset = s.LastOffset + 1
		totalRecords += s.RecordCount
		logPath := segmentLogPath(opts.Dir, s.ID)
		idxPath := segmentIndexPath(opts.Dir, s.ID)
		st, err := os.Stat(logPath)
		if err != nil {
			t.Fatalf("stat %s: %v", logPath, err)
		}
		if st.Size() != s.Size {
			t.Fatalf("segment %06d on-disk size %d, metadata %d", s.ID, st.Size(), s.Size)
		}
		data, err := os.ReadFile(idxPath)
		if err != nil {
			t.Fatalf("read index %s: %v", idxPath, err)
		}
		entries, err := parseIndexFile(data)
		if err != nil {
			t.Fatalf("parse index %s: %v", idxPath, err)
		}
		if len(entries) == 0 {
			t.Fatalf("segment %06d index empty", s.ID)
		}
		if entries[0].Offset != s.BaseOffset || entries[0].Position != 0 {
			t.Fatalf("segment %06d first index entry = %+v", s.ID, entries[0])
		}
		if uint64(len(entries)) >= s.RecordCount {
			t.Fatalf("segment %06d index is not sparse: entries=%d records=%d", s.ID, len(entries), s.RecordCount)
		}
	}
	if totalRecords != total || expectedOffset != total {
		t.Fatalf("totalRecords=%d expectedOffset=%d", totalRecords, expectedOffset)
	}
	if hw := log.HighWatermark(); hw != total {
		t.Fatalf("HighWatermark = %d, want %d", hw, total)
	}

	// Full read across all segments.
	all, err := log.Read(0, 1000, 0)
	if err != nil {
		t.Fatalf("Read all: %v", err)
	}
	if len(all) != total {
		t.Fatalf("Read all len = %d, want %d", len(all), total)
	}
	for i, rec := range all {
		want := records[i]
		want.Offset = uint64(i)
		assertRecordsEqual(t, rec, want)
	}

	// Reads that exercise sparse-index seeking and cross-segment continuation.
	for _, tc := range []struct {
		start, count int
	}{
		{start: 19, count: 5}, // last record of a segment then next segment
		{start: 27, count: 10},
		{start: 29, count: 10},
	} {
		got, err := log.Read(uint64(tc.start), tc.count, 0)
		if err != nil {
			t.Fatalf("Read(%d,%d): %v", tc.start, tc.count, err)
		}
		wantLen := total - tc.start
		if wantLen > tc.count {
			wantLen = tc.count
		}
		if len(got) != wantLen {
			t.Fatalf("Read(%d,%d) len = %d, want %d", tc.start, tc.count, len(got), wantLen)
		}
		for i, rec := range got {
			idx := tc.start + i
			want := records[idx]
			want.Offset = uint64(idx)
			assertRecordsEqual(t, rec, want)
		}
	}

	// maxBytes is a soft limit and always returns at least one record when available.
	budgeted, err := log.Read(0, 10, 250)
	if err != nil {
		t.Fatalf("Read budgeted: %v", err)
	}
	if len(budgeted) != 2 {
		t.Fatalf("Read with maxBytes=250 returned %d records, want 2", len(budgeted))
	}
	one, err := log.Read(0, 10, 10)
	if err != nil || len(one) != 1 || one[0].Offset != 0 {
		t.Fatalf("Read with tiny maxBytes = %v, %v", one, err)
	}
	if empty, err := log.Read(total, 10, 0); err != nil || len(empty) != 0 {
		t.Fatalf("Read at high watermark = %v, %v", empty, err)
	}
	if _, err := log.Read(total+1, 10, 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read beyond high watermark error = %v, want ErrOffsetOutOfRange", err)
	}

	closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := log.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk and verify metadata, historical reads, and further appends.
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen PartitionLog: %v", err)
	}
	if got := reopened.Segments(); !reflect.DeepEqual(got, segs) {
		t.Fatalf("reopened segments = %+v, want %+v", got, segs)
	}
	replayed, err := reopened.Read(0, 1000, 0)
	if err != nil {
		t.Fatalf("reopened Read all: %v", err)
	}
	if len(replayed) != total {
		t.Fatalf("reopened Read all len = %d, want %d", len(replayed), total)
	}
	for i, rec := range replayed {
		want := records[i]
		want.Offset = uint64(i)
		assertRecordsEqual(t, rec, want)
	}
	next := fixedRecord(total)
	nextRes, err := reopened.Append(ctx, next)
	if err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if nextRes.Offset != total {
		t.Fatalf("append after reopen offset = %d, want %d", nextRes.Offset, total)
	}
	last, err := reopened.Read(total, 5, 0)
	if err != nil || len(last) != 1 || !bytes.Equal(last[0].Value, next.Value) {
		t.Fatalf("read appended record = %v, %v", last, err)
	}
	if err := reopened.Close(closeCtx); err != nil {
		t.Fatalf("close reopened: %v", err)
	}
}

func TestSparseIndexRebuildOnOpen(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	opts.SegmentSize = 300
	opts.IndexInterval = 128
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	const total = 10
	recs := make([]Record, total)
	for i := range recs {
		recs[i] = fixedRecord(i)
	}
	if _, err := log.AppendBatch(ctx, recs); err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	segs := log.Segments()
	if len(segs) != 4 {
		t.Fatalf("segments = %d, want 4", len(segs))
	}
	if err := log.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt indexes in multiple ways: missing, garbage, inconsistent entry, torn tail.
	if err := os.Remove(segmentIndexPath(opts.Dir, 1)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(segmentIndexPath(opts.Dir, 2), []byte("not an index"), 0o644); err != nil {
		t.Fatal(err)
	}
	badEntries := []IndexEntry{
		{Offset: segs[2].BaseOffset, Position: 0},
		{Offset: segs[2].BaseOffset + 2, Position: 100}, // actual record at pos 100 is BaseOffset+1
	}
	if err := os.WriteFile(segmentIndexPath(opts.Dir, 3), encodeIndexFile(badEntries), 0o644); err != nil {
		t.Fatal(err)
	}
	seg4Data, err := os.ReadFile(segmentIndexPath(opts.Dir, 4))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(segmentIndexPath(opts.Dir, 4), append(seg4Data, 0xde, 0xad), 0o644); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen with corrupted indexes: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()

	got, err := reopened.Read(0, 100, 0)
	if err != nil || len(got) != total {
		t.Fatalf("read after index rebuild: len=%d err=%v", len(got), err)
	}
	for i, rec := range got {
		want := recs[i]
		want.Offset = uint64(i)
		assertRecordsEqual(t, rec, want)
	}
	// Every segment index must now be valid and match the canonical sparse index.
	var expectedStart uint64
	for _, s := range reopened.Segments() {
		logPath := segmentLogPath(opts.Dir, s.ID)
		scan, err := scanSegmentFile(logPath, s.ID, s.ID == reopened.Segments()[len(reopened.Segments())-1].ID, opts.MaxMessageSize, opts.IndexInterval, expectedStart)
		if err != nil {
			t.Fatalf("scan segment %06d: %v", s.ID, err)
		}
		canonical := scan.Index
		data, err := os.ReadFile(segmentIndexPath(opts.Dir, s.ID))
		if err != nil {
			t.Fatalf("read rebuilt index %06d: %v", s.ID, err)
		}
		entries, err := parseIndexFile(data)
		if err != nil {
			t.Fatalf("parse rebuilt index %06d: %v", s.ID, err)
		}
		if !reflect.DeepEqual(entries, canonical) || !bytes.Equal(data, encodeIndexFile(canonical)) {
			t.Fatalf("segment %06d rebuilt index = %+v, canonical = %+v", s.ID, entries, canonical)
		}
		expectedStart = scan.Info.LastOffset + 1
	}
}

func createClosedLog(t *testing.T, opts LogOptions, records []Record) {
	t.Helper()
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	if len(records) > 0 {
		if _, err := log.AppendBatch(context.Background(), records); err != nil {
			t.Fatalf("AppendBatch: %v", err)
		}
	}
	if err := log.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestOpenFailsOnCorruptedStorage(t *testing.T) {
	t.Run("crc mismatch in segment", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1)})
		logPath := segmentLogPath(opts.Dir, 1)
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		data[150] ^= 0xff // inside second record's value
		if err := os.WriteFile(logPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCRCMismatch) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want ErrCorruptStorage + ErrCRCMismatch + ErrCorruptRecord", err)
		}
		if !strings.Contains(err.Error(), "000001.log") || !strings.Contains(err.Error(), "byte 100") {
			t.Fatalf("Open error lacks segment/position context: %v", err)
		}
	})
	t.Run("bad record magic", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		copy(data[0:4], "BAD!")
		if err := os.WriteFile(logPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want ErrCorruptStorage + ErrCorruptRecord", err)
		}
	})
	t.Run("invalid length at tail", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1)})
		logPath := segmentLogPath(opts.Dir, 1)
		st, err := os.Stat(logPath)
		if err != nil {
			t.Fatal(err)
		}
		// Corrupt the Length field of the trailing record while keeping the
		// prefix complete; this must be rejected rather than truncated.
		f, err := os.OpenFile(logPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte{0, 0, 0, 1}, st.Size()-100+7); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want ErrCorruptStorage + ErrCorruptRecord", err)
		}
		if !strings.Contains(err.Error(), "000001.log") || !strings.Contains(err.Error(), "byte 100") {
			t.Fatalf("Open error lacks segment/position: %v", err)
		}
	})
	t.Run("offset discontinuity", func(t *testing.T) {
		opts := testLogOptions(t)
		rec0 := fixedRecord(0)
		rec0.Offset = 0
		rec2 := fixedRecord(2)
		rec2.Offset = 2
		var raw []byte
		raw = append(raw, mustEncode(t, rec0)...)
		raw = append(raw, mustEncode(t, rec2)...)
		logPath := segmentLogPath(opts.Dir, 1)
		if err := os.WriteFile(logPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(segmentIndexPath(opts.Dir, 1), encodeIndexFile(nil), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !strings.Contains(err.Error(), "offset 2, want 1") {
			t.Fatalf("Open error = %v, want offset discontinuity", err)
		}
	})
	t.Run("segment numbering gap", func(t *testing.T) {
		opts := testLogOptions(t)
		recs := make([]Record, 10)
		for i := range recs {
			recs[i] = fixedRecord(i)
		}
		createClosedLog(t, opts, recs)
		if err := os.Remove(segmentLogPath(opts.Dir, 2)); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(segmentIndexPath(opts.Dir, 2))
		_, err := OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !strings.Contains(err.Error(), "gap") {
			t.Fatalf("Open error = %v, want segment numbering gap", err)
		}
	})
	t.Run("invalid segment filename", func(t *testing.T) {
		opts := testLogOptions(t)
		if err := os.WriteFile(filepath.Join(opts.Dir, "weird.log"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenPartitionLog(opts); !errors.Is(err, ErrCorruptStorage) {
			t.Fatalf("Open error = %v, want ErrCorruptStorage", err)
		}
	})
}

func TestWALWriteFailureIsSticky(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	if _, err := log.Append(ctx, fixedRecord(0)); err != nil {
		t.Fatalf("warmup append: %v", err)
	}
	if hw := log.HighWatermark(); hw != 1 {
		t.Fatalf("hw = %d, want 1", hw)
	}

	origWrite := fileWriteHook
	origSync := fileSyncHook
	defer func() {
		fileWriteHook = origWrite
		fileSyncHook = origSync
	}()
	injected := errors.New("injected log write failure")
	hookCalls := 0
	fileWriteHook = func(f *os.File, p []byte) (int, error) {
		if strings.HasSuffix(f.Name(), ".log") {
			hookCalls++
			return 0, injected
		}
		return f.Write(p)
	}

	_, err = log.Append(ctx, fixedRecord(1))
	if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
		t.Fatalf("append error = %v, want ErrStorageFailed wrapping injected", err)
	}
	if hw := log.HighWatermark(); hw != 1 {
		t.Fatalf("hw after failed append = %d, want 1 (failed write must not be visible)", hw)
	}
	if hookCalls != 1 {
		t.Fatalf("write hook calls = %d, want 1", hookCalls)
	}
	// Subsequent appends must fail without touching the log again.
	_, err = log.Append(ctx, fixedRecord(2))
	if !errors.Is(err, ErrStorageFailed) {
		t.Fatalf("second append error = %v, want sticky ErrStorageFailed", err)
	}
	if hookCalls != 1 {
		t.Fatalf("write hook called for sticky rejection: calls=%d", hookCalls)
	}

	fileWriteHook = origWrite
	fileSyncHook = origSync
	if err := log.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen after failed write: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()
	if hw := reopened.HighWatermark(); hw != 1 {
		t.Fatalf("reopened hw = %d, want 1", hw)
	}
	recs, err := reopened.Read(0, 10, 0)
	if err != nil || len(recs) != 1 || recs[0].Offset != 0 {
		t.Fatalf("reopened read = %v, %v", recs, err)
	}
}

func TestSyncFailureDoesNotAckAppend(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	if _, err := log.Append(ctx, fixedRecord(0)); err != nil {
		t.Fatalf("warmup append: %v", err)
	}
	origWrite := fileWriteHook
	origSync := fileSyncHook
	defer func() {
		fileWriteHook = origWrite
		fileSyncHook = origSync
	}()
	injected := errors.New("injected fsync failure")
	var syncCalls atomic.Int32
	fileSyncHook = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), ".log") {
			syncCalls.Add(1)
			return injected
		}
		return f.Sync()
	}
	_, err = log.Append(ctx, fixedRecord(1))
	if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
		t.Fatalf("append error = %v, want ErrStorageFailed wrapping injected sync error", err)
	}
	if syncCalls.Load() != 1 {
		t.Fatalf("sync calls = %d, want 1", syncCalls.Load())
	}
	if hw := log.HighWatermark(); hw != 1 {
		t.Fatalf("hw after failed sync = %d, want 1", hw)
	}
	_, err = log.Append(ctx, fixedRecord(2))
	if !errors.Is(err, ErrStorageFailed) {
		t.Fatalf("second append error = %v, want sticky ErrStorageFailed", err)
	}
	if syncCalls.Load() != 1 {
		t.Fatalf("sticky rejection attempted sync: calls=%d", syncCalls.Load())
	}
	fileWriteHook = origWrite
	fileSyncHook = origSync
	if err := log.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestSegmentCreationSyncFailureCleansUpFiles(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	origSync := fileSyncHook
	defer func() { fileSyncHook = origSync }()
	injected := errors.New("injected segment header sync failure")
	fileSyncHook = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), ".idx") {
			return injected
		}
		return f.Sync()
	}
	_, err = log.Append(ctx, fixedRecord(0))
	if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
		t.Fatalf("append error = %v, want ErrStorageFailed wrapping injected", err)
	}
	if hw := log.HighWatermark(); hw != 0 {
		t.Fatalf("hw = %d, want 0", hw)
	}
	fileSyncHook = origSync
	if err := log.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Failed segment creation must not leave a .log file behind.
	entries, err := os.ReadDir(opts.Dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			t.Fatalf("leftover segment file after failed creation: %s", e.Name())
		}
	}
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()
	if hw := reopened.HighWatermark(); hw != 0 {
		t.Fatalf("reopened hw = %d, want 0", hw)
	}
	res, err := reopened.Append(ctx, fixedRecord(0))
	if err != nil || res.Offset != 0 {
		t.Fatalf("append after reopen = %+v, %v", res, err)
	}
}

func TestIndexWriteFailureIsSticky(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	opts.IndexInterval = 64 // index every record
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	if _, err := log.Append(ctx, fixedRecord(0)); err != nil {
		t.Fatalf("warmup append: %v", err)
	}
	origWrite := fileWriteHook
	origSync := fileSyncHook
	defer func() {
		fileWriteHook = origWrite
		fileSyncHook = origSync
	}()
	injected := errors.New("injected index write failure")
	fileWriteHook = func(f *os.File, p []byte) (int, error) {
		if strings.HasSuffix(f.Name(), ".idx") {
			return 0, injected
		}
		return f.Write(p)
	}
	_, err = log.Append(ctx, fixedRecord(1))
	if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
		t.Fatalf("append error = %v, want ErrStorageFailed wrapping injected index error", err)
	}
	if hw := log.HighWatermark(); hw != 1 {
		t.Fatalf("hw = %d, want 1", hw)
	}
	fileWriteHook = origWrite
	fileSyncHook = origSync
	_ = log.Close(context.Background())
}

func TestSyncAndBatchGroupCommitPolicies(t *testing.T) {
	const n = 4

	t.Run("sync policy fsyncs each request", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.SyncPolicy = SyncPolicySync
		opts.BatchSize = 8
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		origSync := fileSyncHook
		defer func() { fileSyncHook = origSync }()
		var logSyncs atomic.Int32
		fileSyncHook = func(f *os.File) error {
			if strings.HasSuffix(f.Name(), ".log") {
				logSyncs.Add(1)
			}
			return f.Sync()
		}
		results := appendConcurrent(t, log, n)
		if logSyncs.Load() != n {
			t.Fatalf("log fsync count = %d, want %d (one per request)", logSyncs.Load(), n)
		}
		assertOffsetsContiguous(t, results, 0, n)
	})

	t.Run("batch policy groups concurrent requests", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.SyncPolicy = SyncPolicyBatch
		opts.BatchSize = n
		opts.FlushInterval = 200 * time.Millisecond
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		origSync := fileSyncHook
		defer func() { fileSyncHook = origSync }()
		var logSyncs atomic.Int32
		fileSyncHook = func(f *os.File) error {
			if strings.HasSuffix(f.Name(), ".log") {
				logSyncs.Add(1)
			}
			return f.Sync()
		}
		results := appendConcurrent(t, log, n)
		if got := logSyncs.Load(); got != 1 {
			t.Fatalf("log fsync count = %d, want 1 for a full group commit", got)
		}
		assertOffsetsContiguous(t, results, 0, n)
	})

	t.Run("batch policy flushes on flush_interval", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.SyncPolicy = SyncPolicyBatch
		opts.BatchSize = 8
		opts.FlushInterval = 30 * time.Millisecond
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		start := time.Now()
		res, err := log.Append(context.Background(), fixedRecord(0))
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if res.Offset != 0 || res.Timestamp == 0 {
			t.Fatalf("result = %+v", res)
		}
		if elapsed < 15*time.Millisecond {
			t.Fatalf("Append returned in %v; batch mode should wait up to flush_interval before flushing alone", elapsed)
		}
	})
}

func TestAppendBatchWritesAndSyncsOnce(t *testing.T) {
	opts := testLogOptions(t)
	opts.SyncPolicy = SyncPolicySync
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	defer func() { _ = log.Close(context.Background()) }()
	origSync := fileSyncHook
	defer func() { fileSyncHook = origSync }()
	var logSyncs atomic.Int32
	fileSyncHook = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), ".log") {
			logSyncs.Add(1)
		}
		return f.Sync()
	}
	recs := []Record{fixedRecord(0), fixedRecord(1), fixedRecord(2)}
	for i := range recs {
		recs[i].Timestamp = 0
	}
	results, err := log.AppendBatch(context.Background(), recs)
	if err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	if len(results) != len(recs) {
		t.Fatalf("results = %d, want %d", len(results), len(recs))
	}
	for i, res := range results {
		if res.Offset != uint64(i) || res.Timestamp == 0 {
			t.Fatalf("result[%d] = %+v, want offset %d and non-zero timestamp", i, res, i)
		}
	}
	if got := logSyncs.Load(); got != 1 {
		t.Fatalf("log fsync count = %d, want 1 for one AppendBatch", got)
	}
	readBack, err := log.Read(0, 10, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(readBack) != len(recs) {
		t.Fatalf("read back %d records, want %d", len(readBack), len(recs))
	}
	for i, rec := range readBack {
		if rec.Offset != uint64(i) || !bytes.Equal(rec.Value, recs[i].Value) {
			t.Fatalf("record[%d] = offset %d value %q, want offset %d value %q", i, rec.Offset, rec.Value, i, recs[i].Value)
		}
	}
}

func appendConcurrent(t *testing.T, log *PartitionLog, n int) []AppendResult {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]AppendResult, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			rec := fixedRecord(i)
			rec.Timestamp = 0 // storage must fill a non-zero timestamp
			results[i], errs[i] = log.Append(context.Background(), rec)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent append %d: %v", i, err)
		}
		if results[i].Timestamp == 0 {
			t.Fatalf("concurrent append %d got zero timestamp", i)
		}
	}
	return results
}

func assertOffsetsContiguous(t *testing.T, results []AppendResult, start uint64, n int) {
	t.Helper()
	seen := make(map[uint64]bool, len(results))
	for _, res := range results {
		if res.Offset < start || res.Offset >= start+uint64(n) {
			t.Fatalf("offset %d outside [%d,%d)", res.Offset, start, start+uint64(n))
		}
		if seen[res.Offset] {
			t.Fatalf("duplicate offset %d", res.Offset)
		}
		seen[res.Offset] = true
	}
	if len(seen) != n {
		t.Fatalf("unique offsets = %d, want %d", len(seen), n)
	}
}

func TestConcurrentAppendAndRead(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	opts.SyncPolicy = SyncPolicyBatch
	opts.FlushInterval = 2 * time.Millisecond
	opts.BatchSize = 10
	opts.SegmentSize = 2000
	opts.IndexInterval = 128
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = log.Close(ctx) }()

	const writers = 4
	const perWriter = 25
	const total = writers * perWriter
	expectedValues := make(map[string]bool, total)
	var mu sync.Mutex
	writerErr := make(chan error, writers)
	offsetSeen := make([]bool, total)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				val := fmt.Sprintf("w%d-v%02d", w, i)
				mu.Lock()
				expectedValues[val] = true
				mu.Unlock()
				res, err := log.Append(ctx, Record{
					MessageID: []byte(fmt.Sprintf("w%d-%d", w, i)),
					Key:       []byte("k"),
					Value:     []byte(val),
				})
				if err != nil {
					writerErr <- fmt.Errorf("writer %d append %d: %w", w, i, err)
					return
				}
				mu.Lock()
				badOffset := res.Offset >= total || offsetSeen[res.Offset]
				if !badOffset {
					offsetSeen[res.Offset] = true
				}
				mu.Unlock()
				if badOffset {
					writerErr <- fmt.Errorf("writer %d got invalid or duplicate offset %d", w, res.Offset)
					return
				}
			}
		}(w)
	}

	stopReader := make(chan struct{})
	readerErr := make(chan error, 1)
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReader:
				return
			default:
			}
			recs, err := log.Read(0, 17, 0)
			if err != nil {
				readerErr <- fmt.Errorf("concurrent read: %w", err)
				return
			}
			for i, rec := range recs {
				if rec.Offset != uint64(i) {
					readerErr <- fmt.Errorf("read returned offset %d at index %d", rec.Offset, i)
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()

	wg.Wait()
	close(writerErr)
	for err := range writerErr {
		t.Fatal(err)
	}
	close(stopReader)
	readerWG.Wait()
	select {
	case err := <-readerErr:
		t.Fatal(err)
	default:
	}
	for off, seen := range offsetSeen {
		if !seen {
			t.Fatalf("offset %d never assigned", off)
		}
	}
	all, err := log.Read(0, total+10, 0)
	if err != nil {
		t.Fatalf("final read: %v", err)
	}
	if len(all) != total {
		t.Fatalf("final read len = %d, want %d", len(all), total)
	}
	gotValues := make(map[string]bool, total)
	for i, rec := range all {
		if rec.Offset != uint64(i) {
			t.Fatalf("final read record %d offset = %d", i, rec.Offset)
		}
		gotValues[string(rec.Value)] = true
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(gotValues, expectedValues) {
		t.Fatalf("final values mismatch: got %d want %d", len(gotValues), len(expectedValues))
	}
}

func TestEmptyLastSegmentOpensAndAcceptsFirstRecord(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	// Simulate a valid empty active segment on disk (header-only index).
	if err := os.WriteFile(segmentLogPath(opts.Dir, 1), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(segmentIndexPath(opts.Dir, 1), encodeIndexFile(nil), 0o644); err != nil {
		t.Fatal(err)
	}
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	segs := log.Segments()
	if len(segs) != 1 || segs[0].RecordCount != 0 || segs[0].ID != 1 {
		t.Fatalf("segments = %+v", segs)
	}
	res, err := log.Append(ctx, fixedRecord(0))
	if err != nil || res.Offset != 0 {
		t.Fatalf("append into empty segment = %+v, %v", res, err)
	}
	if hw := log.HighWatermark(); hw != 1 {
		t.Fatalf("hw = %d, want 1", hw)
	}
	if err := log.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close(ctx) }()
	recs, err := reopened.Read(0, 10, 0)
	if err != nil || len(recs) != 1 || recs[0].Offset != 0 {
		t.Fatalf("read = %v, %v", recs, err)
	}
}
