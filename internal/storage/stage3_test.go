package storage

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestPartitionLogReadCacheAndAtomicTotalSize(t *testing.T) {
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
	if _, err := log.AppendBatch(ctx, records); err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	segs := log.Segments()
	var wantTotal int64
	for _, seg := range segs {
		wantTotal += seg.Size
	}
	if got := log.TotalSize(); got != wantTotal {
		t.Fatalf("TotalSize = %d, want %d", got, wantTotal)
	}

	// Read repeatedly across segments so cached handles are opened, reused,
	// and exercised concurrently with other readers.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 20; round++ {
				for start := 0; start < total; start += 7 {
					got, err := log.Read(uint64(start), 7, 0)
					if err != nil {
						errCh <- err
						return
					}
					wantN := 7
					if start+wantN > total {
						wantN = total - start
					}
					if len(got) != wantN {
						errCh <- context.DeadlineExceeded
						return
					}
					for i, rec := range got {
						want := records[start+i]
						if rec.Offset != uint64(start+i) || !bytes.Equal(rec.Value, want.Value) || !bytes.Equal(rec.MessageID, want.MessageID) || !bytes.Equal(rec.Key, want.Key) {
							errCh <- os.ErrInvalid
							return
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Read failed: %v", err)
	}

	if err := log.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	log.readMu.Lock()
	if len(log.readHandles) != 0 {
		t.Fatalf("read handles not cleared on Close: %d", len(log.readHandles))
	}
	log.readMu.Unlock()
}

func TestReadWithEmptyTrailingSegmentAfterRecovery(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog: %v", err)
	}
	records := []Record{fixedRecord(0), fixedRecord(1), fixedRecord(2), fixedRecord(3)}
	if _, err := log.AppendBatch(ctx, records); err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	if err := log.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Simulate a crash after rolling to a new active segment file but before
	// its first record was written.
	emptyPath := filepath.Join(opts.Dir, "000002.log")
	if err := os.WriteFile(emptyPath, nil, 0o644); err != nil {
		t.Fatalf("create empty trailing segment: %v", err)
	}
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen with empty trailing segment: %v", err)
	}
	defer func() { _ = reopened.Close(ctx) }()
	segs := reopened.Segments()
	if len(segs) != 2 || segs[1].RecordCount != 0 {
		t.Fatalf("segments = %+v, want non-empty segment 1 and empty segment 2", segs)
	}
	got, err := reopened.Read(0, 10, 0)
	if err != nil {
		t.Fatalf("Read with empty trailing segment: %v", err)
	}
	if len(got) != len(records) {
		t.Fatalf("read %d records, want %d", len(got), len(records))
	}
	if _, err := reopened.Append(ctx, fixedRecord(4)); err != nil {
		t.Fatalf("Append into recovered empty active segment: %v", err)
	}
	got, err = reopened.Read(0, 10, 0)
	if err != nil || len(got) != 5 {
		t.Fatalf("Read after append = %d records, %v; want 5", len(got), err)
	}
}

func TestOffsetsLogCompactionPreservesLatestAndAllowsAppend(t *testing.T) {
	dataDir := t.TempDir()
	opts := OffsetsLogOptions{CompactionMinBytes: 1, CompactionMinWasteRecords: 3}
	log, err := OpenOffsetsLogWithOptions(dataDir, opts)
	if err != nil {
		t.Fatalf("OpenOffsetsLogWithOptions: %v", err)
	}
	ctx := context.Background()
	var encodedTotal int
	for off := uint64(1); off <= 20; off++ {
		entry := testOffsetEntry("g1", "orders", 0, off)
		raw, _ := EncodeOffsetRecord(entry)
		encodedTotal += len(raw)
		if err := log.Append(ctx, entry); err != nil {
			t.Fatalf("Append %d: %v", off, err)
		}
	}
	other := testOffsetEntry("g2", "orders", 1, 5)
	if err := log.Append(ctx, other); err != nil {
		t.Fatalf("Append g2: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stat, err := os.Stat(OffsetsLogPath(dataDir))
	if err != nil {
		t.Fatalf("stat offsets.log: %v", err)
	}
	if stat.Size() >= int64(encodedTotal) {
		t.Fatalf("compaction did not shrink log: size=%d full append bytes=%d", stat.Size(), encodedTotal)
	}

	reopened, err := OpenOffsetsLogWithOptions(dataDir, opts)
	if err != nil {
		t.Fatalf("reopen compacted log: %v", err)
	}
	entries := reopened.Entries()
	if len(entries) != 2 {
		t.Fatalf("entries after compaction = %v, want 2 keys", entries)
	}
	if got := entries[OffsetKey{Group: "g1", Topic: "orders", Partition: 0}]; got != 20 {
		t.Fatalf("g1 committed = %d, want 20", got)
	}
	if got := entries[OffsetKey{Group: "g2", Topic: "orders", Partition: 1}]; got != 5 {
		t.Fatalf("g2 committed = %d, want 5", got)
	}
	if err := reopened.Append(ctx, testOffsetEntry("g1", "orders", 0, 21)); err != nil {
		t.Fatalf("append after compaction: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}
	final, err := OpenOffsetsLog(dataDir)
	if err != nil {
		t.Fatalf("final reopen: %v", err)
	}
	defer final.Close()
	if got := final.Lookup("g1", "orders", 0); got != 21 {
		t.Fatalf("g1 committed after append = %d, want 21", got)
	}
	if _, err := os.Stat(OffsetsLogPath(dataDir) + ".compact.tmp"); !os.IsNotExist(err) {
		t.Fatalf("compaction temp file left behind: err=%v", err)
	}
	if _, err := os.Stat(filepath.Dir(OffsetsLogPath(dataDir))); err != nil {
		t.Fatalf("offsets dir missing: %v", err)
	}
}
