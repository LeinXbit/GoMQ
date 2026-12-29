package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func encodeRecordForTest(t *testing.T, i int) []byte {
	t.Helper()
	data, err := EncodeRecord(fixedRecord(i))
	if err != nil {
		t.Fatalf("EncodeRecord: %v", err)
	}
	return data
}

func appendFileBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open %s for append: %v", path, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("append %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return st.Size()
}

func TestRecoveryTruncatesIncompleteLastTailAndRebuildsIndex(t *testing.T) {
	ctx := context.Background()
	opts := testLogOptions(t)
	opts.IndexInterval = 64 // index every fixed-size record
	opts.Topic = "orders"
	opts.Partition = 0
	var logs bytes.Buffer
	opts.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1), fixedRecord(2)})
	logPath := segmentLogPath(opts.Dir, 1)
	if got := fileSize(t, logPath); got != 300 {
		t.Fatalf("seed segment size = %d, want 300", got)
	}
	// Tear the last record (offset 2 starts at byte 200): keep 83 of 100 bytes.
	if err := os.Truncate(logPath, 283); err != nil {
		t.Fatal(err)
	}

	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("OpenPartitionLog with torn tail: %v", err)
	}
	defer func() { _ = log.Close(ctx) }()

	if got := fileSize(t, logPath); got != 200 {
		t.Fatalf("repaired segment size = %d, want 200", got)
	}
	if hw := log.HighWatermark(); hw != 2 {
		t.Fatalf("high watermark = %d, want 2", hw)
	}
	if next := log.NextOffset(); next != 2 {
		t.Fatalf("next offset = %d, want 2", next)
	}
	segments := log.Segments()
	if len(segments) != 1 {
		t.Fatalf("segments = %+v, want 1 segment", segments)
	}
	s := segments[0]
	if s.BaseOffset != 0 || s.LastOffset != 1 || s.RecordCount != 2 || s.Size != 200 {
		t.Fatalf("recovered segment metadata = %+v", s)
	}
	recs, err := log.Read(0, 10, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("recovered records = %d, want 2", len(recs))
	}
	for i, rec := range recs {
		if rec.Offset != uint64(i) || string(rec.MessageID) != fmt.Sprintf("m%03d", i) {
			t.Fatalf("record %d = %+v", i, rec)
		}
	}
	if atHW, err := log.Read(2, 1, 0); err != nil || len(atHW) != 0 {
		t.Fatalf("Read(2) at high watermark = %v, %v; want empty, nil", atHW, err)
	}
	if _, err := log.Read(3, 1, 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read(3) error = %v, want ErrOffsetOutOfRange", err)
	}
	indexData, err := os.ReadFile(segmentIndexPath(opts.Dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := parseIndexFile(indexData)
	if err != nil {
		t.Fatalf("parse rebuilt index: %v", err)
	}
	if len(entries) != 2 || entries[0] != (IndexEntry{Offset: 0, Position: 0}) || entries[1] != (IndexEntry{Offset: 1, Position: 100}) {
		t.Fatalf("rebuilt index entries = %+v, want offsets 0,1 at positions 0,100", entries)
	}

	// Recovery must emit structured timing and repair statistics.
	logText := logs.String()
	for _, want := range []string{
		"partition log recovered",
		"topic=orders",
		"partition=0",
		"segments=1",
		"records=2",
		"next_offset=2",
		"truncated_bytes=83", // bytes physically removed from the end of the segment
		"indexes_rebuilt=1",
		"recovery_duration=",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("recovery log missing %q:\n%s", want, logText)
		}
	}

	// The repaired last segment accepts the next offset without a gap.
	res, err := log.Append(ctx, fixedRecord(99))
	if err != nil {
		t.Fatalf("Append after repair: %v", err)
	}
	if res.Offset != 2 {
		t.Fatalf("append offset = %d, want 2", res.Offset)
	}
	if err := log.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("reopen after repair: %v", err)
	}
	defer func() { _ = reopened.Close(ctx) }()
	if hw := reopened.HighWatermark(); hw != 3 {
		t.Fatalf("reopened high watermark = %d, want 3", hw)
	}
	got, err := reopened.Read(0, 10, 0)
	if err != nil || len(got) != 3 {
		t.Fatalf("reopened Read len=%d err=%v", len(got), err)
	}
}

func TestRecoveryHandlesTornPrefixesAndEmptyLastSegment(t *testing.T) {
	t.Run("partial prefix with valid fields", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.Topic = "orders"
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		appendFileBytes(t, logPath, encodeRecordForTest(t, 1)[:5])

		var logs bytes.Buffer
		opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open with torn prefix: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		if got := fileSize(t, logPath); got != 100 {
			t.Fatalf("repaired size = %d, want 100", got)
		}
		if hw := log.HighWatermark(); hw != 1 {
			t.Fatalf("hw = %d, want 1", hw)
		}
		if !strings.Contains(logs.String(), "truncated_bytes=5") {
			t.Fatalf("recovery log missing truncated_bytes=5:\n%s", logs.String())
		}
	})

	t.Run("prefix shorter than four bytes", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		appendFileBytes(t, logPath, []byte{'G', 'M'})
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open with 2-byte tail: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		if got := fileSize(t, logPath); got != 100 {
			t.Fatalf("repaired size = %d, want 100", got)
		}
	})

	t.Run("only a torn record truncates to empty segment", func(t *testing.T) {
		opts := testLogOptions(t)
		logPath := segmentLogPath(opts.Dir, 1)
		if err := os.WriteFile(logPath, encodeRecordForTest(t, 0)[:9], 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(segmentIndexPath(opts.Dir, 1), encodeIndexFile(nil), 0o644); err != nil {
			t.Fatal(err)
		}
		log, err := OpenPartitionLog(opts)
		if err != nil {
			t.Fatalf("Open with only torn record: %v", err)
		}
		defer func() { _ = log.Close(context.Background()) }()
		if got := fileSize(t, logPath); got != 0 {
			t.Fatalf("repaired size = %d, want 0", got)
		}
		if hw := log.HighWatermark(); hw != 0 {
			t.Fatalf("hw = %d, want 0", hw)
		}
		if segs := log.Segments(); len(segs) != 1 || segs[0].RecordCount != 0 || segs[0].Size != 0 {
			t.Fatalf("segments = %+v, want one empty segment", segs)
		}
		res, err := log.Append(context.Background(), fixedRecord(7))
		if err != nil {
			t.Fatalf("append after truncate to empty: %v", err)
		}
		if res.Offset != 0 {
			t.Fatalf("first append offset = %d, want 0", res.Offset)
		}
	})
}

func TestRecoveryFailsFastOnCorruptionAtTailOrMiddle(t *testing.T) {
	assertLogsFailure := func(t *testing.T, logs *bytes.Buffer, err error, wantPos string) {
		t.Helper()
		text := logs.String()
		for _, want := range []string{"partition log recovery failed", wantPos, "recovery_duration="} {
			if !strings.Contains(text, want) {
				t.Fatalf("failure log missing %q:\n%s", want, text)
			}
		}
		if !strings.Contains(err.Error(), "000001.log") || !strings.Contains(err.Error(), wantPos) {
			t.Fatalf("error lacks segment/position %s: %v", wantPos, err)
		}
	}

	t.Run("corrupt magic in torn prefix", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.Topic = "orders"
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		appendFileBytes(t, logPath, []byte("BAD!"))
		var logs bytes.Buffer
		opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		_, err := OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want corrupt", err)
		}
		if got := fileSize(t, logPath); got != 104 {
			t.Fatalf("corrupt tail was modified: size=%d want 104", got)
		}
		assertLogsFailure(t, &logs, err, "byte 100")
	})

	t.Run("bad version in partial prefix", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		prefix := encodeRecordForTest(t, 1)[:5]
		prefix[4] = 9
		appendFileBytes(t, logPath, prefix)
		if _, err := OpenPartitionLog(opts); !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want corrupt", err)
		}
		if got := fileSize(t, logPath); got != 105 {
			t.Fatalf("corrupt prefix was modified: size=%d want 105", got)
		}
	})

	t.Run("complete last record with CRC mismatch is not truncated", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1)})
		logPath := segmentLogPath(opts.Dir, 1)
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		data[150] ^= 0xff
		if err := os.WriteFile(logPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCRCMismatch) {
			t.Fatalf("Open error = %v, want CRC mismatch", err)
		}
		if got := fileSize(t, logPath); got != 200 {
			t.Fatalf("CRC-corrupt tail was truncated: size=%d want 200", got)
		}
	})

	t.Run("middle corruption with trailing bytes fails fast", func(t *testing.T) {
		opts := testLogOptions(t)
		opts.Topic = "orders"
		createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1), fixedRecord(2)})
		logPath := segmentLogPath(opts.Dir, 1)
		data, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		data[150] ^= 0xff // middle record, followed by a complete record
		if err := os.WriteFile(logPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		var logs bytes.Buffer
		opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCRCMismatch) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want CRC mismatch", err)
		}
		if got := fileSize(t, logPath); got != 300 {
			t.Fatalf("middle corruption was modified: size=%d want 300", got)
		}
		assertLogsFailure(t, &logs, err, "byte 100")
	})

	t.Run("length above maximum at tail", func(t *testing.T) {
		opts := testLogOptions(t)
		createClosedLog(t, opts, []Record{fixedRecord(0)})
		logPath := segmentLogPath(opts.Dir, 1)
		prefix := encodeRecordForTest(t, 1)[:RecordPrefixSize]
		badLen := uint32(30 + opts.MaxMessageSize + 1)
		prefix[7], prefix[8], prefix[9], prefix[10] = byte(badLen>>24), byte(badLen>>16), byte(badLen>>8), byte(badLen)
		appendFileBytes(t, logPath, prefix)
		_, err := OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want corrupt length", err)
		}
		if got := fileSize(t, logPath); got != 100+RecordPrefixSize {
			t.Fatalf("invalid-length tail was modified: size=%d want %d", got, 100+RecordPrefixSize)
		}
	})

	t.Run("incomplete record in non-last segment is corruption", func(t *testing.T) {
		opts := testLogOptions(t)
		recs := make([]Record, 10)
		for i := range recs {
			recs[i] = fixedRecord(i)
		}
		createClosedLog(t, opts, recs)
		logPath1 := segmentLogPath(opts.Dir, 1)
		st, err := os.Stat(logPath1)
		if err != nil {
			t.Fatal(err)
		}
		if st.Size() != 400 {
			t.Fatalf("segment 1 size = %d, want 400 (four records)", st.Size())
		}
		if err := os.Truncate(logPath1, 397); err != nil {
			t.Fatal(err)
		}
		_, err = OpenPartitionLog(opts)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) || !errors.Is(err, ErrIncompleteRecord) {
			t.Fatalf("Open error = %v, want corrupt + incomplete", err)
		}
		if !strings.Contains(err.Error(), "000001.log") || !strings.Contains(err.Error(), "non-last") || !strings.Contains(err.Error(), "byte 300") {
			t.Fatalf("error lacks non-last segment context: %v", err)
		}
		if got := fileSize(t, logPath1); got != 397 {
			t.Fatalf("non-last segment was modified during failed open: size=%d want 397", got)
		}
	})
}

func TestRecoveryCleansTemporaryIndexFiles(t *testing.T) {
	// Sanity check: truncation repair and index rebuild leave no temp files.
	opts := testLogOptions(t)
	opts.IndexInterval = 64
	createClosedLog(t, opts, []Record{fixedRecord(0), fixedRecord(1)})
	logPath := segmentLogPath(opts.Dir, 1)
	if err := os.Truncate(logPath, 150); err != nil {
		t.Fatal(err)
	}
	log, err := OpenPartitionLog(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = log.Close(context.Background()) }()
	entries, err := os.ReadDir(opts.Dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") || filepath.Ext(e.Name()) == ".tmp" {
			t.Fatalf("leftover temp file after recovery: %s", e.Name())
		}
	}
}
