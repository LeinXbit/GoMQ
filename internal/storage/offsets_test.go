package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testOffsetEntry(group, topic string, partition int32, offset uint64) OffsetEntry {
	return OffsetEntry{
		Group:     group,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Timestamp: int64(1700000000000 + offset),
	}
}

func TestOffsetRecordRoundTripAndValidation(t *testing.T) {
	maxGroup := strings.Repeat("g", 128)
	maxTopic := strings.Repeat("t", 128)
	entries := []OffsetEntry{
		{Group: "g1", Topic: "orders", Partition: 0, Offset: 1234567890123, Timestamp: 1700000000123},
		{Group: maxGroup, Topic: maxTopic, Partition: 63, Offset: ^uint64(0), Timestamp: 42},
		{Group: "group.With-Chars_1", Topic: "__dlq.orders", Partition: 2, Offset: 0, Timestamp: 0},
	}
	for _, want := range entries {
		raw, err := EncodeOffsetRecord(want)
		if err != nil {
			t.Fatalf("EncodeOffsetRecord(%+v): %v", want, err)
		}
		size, err := OffsetRecordSize(want)
		if err != nil || size != len(raw) {
			t.Fatalf("OffsetRecordSize = %d, %v; encoded len %d", size, err, len(raw))
		}
		if len(want.Group) == 1 && len(want.Topic) <= 128 {
			// Normal record fixed overhead + names.
			if got, wantSize := len(raw), 40+len(want.Group)+len(want.Topic); got != wantSize {
				t.Fatalf("encoded size = %d, want %d", got, wantSize)
			}
		}
		got, err := DecodeOffsetRecord(raw)
		if err != nil {
			t.Fatalf("DecodeOffsetRecord: %v", err)
		}
		if got != want {
			t.Fatalf("roundtrip = %+v, want %+v", got, want)
		}
		// Every proper prefix must be classified as incomplete, never corrupt.
		for cut := 0; cut < len(raw); cut++ {
			if _, err := DecodeOffsetRecord(raw[:cut]); !errors.Is(err, ErrIncompleteRecord) {
				t.Fatalf("cut %d/%d error = %v, want ErrIncompleteRecord", cut, len(raw), err)
			}
		}
		if _, err := DecodeOffsetRecord(append(append([]byte(nil), raw...), 0)); !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("trailing byte error = %v, want ErrCorruptRecord", err)
		}
	}

	invalid := []OffsetEntry{
		{Group: "", Topic: "orders"},
		{Group: "bad group", Topic: "orders"},
		{Group: "g", Topic: ""},
		{Group: "g", Topic: "bad topic"},
		{Group: "g", Topic: "orders", Partition: -1},
		{Group: "g", Topic: "orders", Partition: 64},
	}
	for _, entry := range invalid {
		if _, err := EncodeOffsetRecord(entry); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("EncodeOffsetRecord(%+v) err = %v, want ErrInvalidRecord", entry, err)
		}
	}

	valid, err := EncodeOffsetRecord(testOffsetEntry("g1", "orders", 0, 7))
	if err != nil {
		t.Fatal(err)
	}
	corruptCases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"bad magic", func(b []byte) { copy(b[0:4], "NOPE") }},
		{"bad version", func(b []byte) { b[4] = 2 }},
		{"non-zero reserved", func(b []byte) { b[5] = 1 }},
		{"length too small", func(b []byte) { binary.BigEndian.PutUint32(b[8:12], OffsetsMinLength-1) }},
		{"length too large", func(b []byte) { binary.BigEndian.PutUint32(b[8:12], OffsetsMaxLength+1) }},
		{"crc mismatch", func(b []byte) { b[len(b)-1] ^= 0xff }},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), valid...)
			tc.mutate(bad)
			if _, err := DecodeOffsetRecord(bad); !errors.Is(err, ErrCorruptRecord) {
				t.Fatalf("Decode error = %v, want ErrCorruptRecord", err)
			}
		})
	}
	// A valid CRC over a body whose group+topic lengths disagree with Length
	// is still a corrupt record.
	length := binary.BigEndian.Uint32(valid[8:12])
	bodyEnd := OffsetsHeaderSize + int(length)
	mismatch := make([]byte, 0, len(valid)+1)
	mismatch = append(mismatch, valid[:bodyEnd]...)
	mismatch = append(mismatch, 0)
	binary.BigEndian.PutUint32(mismatch[8:12], length+1)
	mismatch = append(mismatch, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(mismatch[len(mismatch)-4:], crc32.Checksum(mismatch[:bodyEnd+1], crcTable))
	if _, err := DecodeOffsetRecord(mismatch); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("group length mismatch Decode error = %v, want ErrCorruptRecord", err)
	}
	if _, err := DecodeOffsetRecord([]byte("BAD!")); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("partial bad magic error = %v, want ErrCorruptRecord", err)
	}
}

func TestOffsetsLogAppendReopenAndLatest(t *testing.T) {
	dataDir := t.TempDir()
	log, err := OpenOffsetsLog(dataDir)
	if err != nil {
		t.Fatalf("OpenOffsetsLog: %v", err)
	}
	if entries := log.Entries(); len(entries) != 0 {
		t.Fatalf("entries on new log = %v", entries)
	}
	writes := []OffsetEntry{
		testOffsetEntry("g1", "orders", 0, 3),
		testOffsetEntry("g2", "orders", 0, 5),
		testOffsetEntry("g1", "orders", 0, 7), // advance
		testOffsetEntry("g1", "other", 1, 1),
		testOffsetEntry("g2", "orders", 0, 5), // same offset is not a regression
	}
	for _, entry := range writes {
		if err := log.Append(context.Background(), entry); err != nil {
			t.Fatalf("Append(%+v): %v", entry, err)
		}
	}
	if got := log.Lookup("g1", "orders", 0); got != 7 {
		t.Fatalf("Lookup g1/orders/0 = %d, want 7", got)
	}
	if got := log.Lookup("missing", "orders", 0); got != 0 {
		t.Fatalf("Lookup missing = %d, want 0", got)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 8)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close error = %v, want ErrClosed", err)
	}

	reopened, err := OpenOffsetsLog(dataDir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	entries := reopened.Entries()
	want := map[OffsetKey]uint64{
		{Group: "g1", Topic: "orders", Partition: 0}: 7,
		{Group: "g2", Topic: "orders", Partition: 0}: 5,
		{Group: "g1", Topic: "other", Partition: 1}:  1,
	}
	if len(entries) != len(want) {
		t.Fatalf("recovered entries = %v, want %v", entries, want)
	}
	for k, v := range want {
		if entries[k] != v {
			t.Fatalf("entry %+v = %d, want %d", k, entries[k], v)
		}
	}
	if err := reopened.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 9)); err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if got := reopened.Lookup("g1", "orders", 0); got != 9 {
		t.Fatalf("Lookup after append = %d, want 9", got)
	}
}

func TestOffsetsLogRecoveryClassification(t *testing.T) {
	t.Run("truncates incomplete tail", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		e1 := testOffsetEntry("g1", "orders", 0, 2)
		e2 := testOffsetEntry("g2", "orders", 0, 4)
		if err := log.Append(context.Background(), e1); err != nil {
			t.Fatal(err)
		}
		if err := log.Append(context.Background(), e2); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		path := OffsetsLogPath(dataDir)
		validSize := fileSize(t, path)
		third, err := EncodeOffsetRecord(testOffsetEntry("g3", "orders", 0, 6))
		if err != nil {
			t.Fatal(err)
		}
		appendFileBytes(t, path, third[:len(third)-5])
		tornSize := fileSize(t, path)

		recovered, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatalf("OpenOffsetsLog torn tail: %v", err)
		}
		if got := fileSize(t, path); got != validSize {
			t.Fatalf("repaired size = %d, want %d (torn was %d)", got, validSize, tornSize)
		}
		if got := recovered.Lookup("g1", "orders", 0); got != 2 {
			t.Fatalf("g1 offset = %d, want 2", got)
		}
		if got := recovered.Lookup("g2", "orders", 0); got != 4 {
			t.Fatalf("g2 offset = %d, want 4", got)
		}
		if got := recovered.Lookup("g3", "orders", 0); got != 0 {
			t.Fatalf("torn g3 offset = %d, want 0", got)
		}
		if err := recovered.Append(context.Background(), testOffsetEntry("g3", "orders", 0, 8)); err != nil {
			t.Fatalf("append after repair: %v", err)
		}
		if err := recovered.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Close() }()
		if got := reopened.Lookup("g3", "orders", 0); got != 8 {
			t.Fatalf("g3 after reopen = %d, want 8", got)
		}
	})

	t.Run("corrupt partial header fails without modification", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 2)); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		path := OffsetsLogPath(dataDir)
		before := fileSize(t, path)
		appendFileBytes(t, path, []byte("BAD!"))
		_, err = OpenOffsetsLog(dataDir)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want corrupt", err)
		}
		if got := fileSize(t, path); got != before+4 {
			t.Fatalf("corrupt tail modified: size=%d want %d", got, before+4)
		}
	})

	t.Run("complete record CRC mismatch fails without truncation", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 2)); err != nil {
			t.Fatal(err)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		path := OffsetsLogPath(dataDir)
		raw, err := EncodeOffsetRecord(testOffsetEntry("g2", "orders", 0, 4))
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		appendFileBytes(t, path, raw)
		sizeBefore := fileSize(t, path)
		_, err = OpenOffsetsLog(dataDir)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCRCMismatch) {
			t.Fatalf("Open error = %v, want CRC mismatch", err)
		}
		if got := fileSize(t, path); got != sizeBefore {
			t.Fatalf("CRC-corrupt log was truncated: size=%d want %d", got, sizeBefore)
		}
	})

	t.Run("offset regression fails fast with position", func(t *testing.T) {
		dataDir := t.TempDir()
		path := OffsetsLogPath(dataDir)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		first, err := EncodeOffsetRecord(testOffsetEntry("g1", "orders", 0, 5))
		if err != nil {
			t.Fatal(err)
		}
		second, err := EncodeOffsetRecord(testOffsetEntry("g1", "orders", 0, 4))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(first, second...), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = OpenOffsetsLog(dataDir)
		if !errors.Is(err, ErrCorruptStorage) || !strings.Contains(err.Error(), "regresses") {
			t.Fatalf("Open error = %v, want regression corruption", err)
		}
		if !strings.Contains(err.Error(), fmt.Sprintf("byte %d", len(first))) {
			t.Fatalf("Open error lacks byte position: %v", err)
		}
	})

	t.Run("malformed length fails fast", func(t *testing.T) {
		dataDir := t.TempDir()
		path := OffsetsLogPath(dataDir)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		raw, err := EncodeOffsetRecord(testOffsetEntry("g1", "orders", 0, 2))
		if err != nil {
			t.Fatal(err)
		}
		binary.BigEndian.PutUint32(raw[8:12], 1)
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = OpenOffsetsLog(dataDir)
		if !errors.Is(err, ErrCorruptStorage) || !errors.Is(err, ErrCorruptRecord) {
			t.Fatalf("Open error = %v, want corrupt", err)
		}
	})

	t.Run("empty file opens cleanly", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if entries := log.Entries(); len(entries) != 0 {
			t.Fatalf("entries = %v, want empty", entries)
		}
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOffsetsLogAppendFailureIsStickyAndTransactional(t *testing.T) {
	t.Run("write failure", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 5)); err != nil {
			t.Fatal(err)
		}
		path := OffsetsLogPath(dataDir)
		before := fileSize(t, path)

		origWrite := fileWriteHook
		origSync := fileSyncHook
		defer func() {
			fileWriteHook = origWrite
			fileSyncHook = origSync
		}()
		injected := errors.New("injected offsets write failure")
		calls := 0
		fileWriteHook = func(f *os.File, p []byte) (int, error) {
			if strings.HasSuffix(f.Name(), "offsets.log") {
				calls++
				return 0, injected
			}
			return f.Write(p)
		}
		err = log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 8))
		if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
			t.Fatalf("Append error = %v, want ErrStorageFailed wrapping injected", err)
		}
		if got := log.Lookup("g1", "orders", 0); got != 5 {
			t.Fatalf("Lookup after failed append = %d, want 5", got)
		}
		if got := fileSize(t, path); got != before {
			t.Fatalf("file size after failed append = %d, want %d", got, before)
		}
		if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 9)); !errors.Is(err, ErrStorageFailed) {
			t.Fatalf("second Append error = %v, want sticky ErrStorageFailed", err)
		}
		if calls != 1 {
			t.Fatalf("write hook calls = %d, want 1", calls)
		}
		fileWriteHook = origWrite
		fileSyncHook = origSync
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatalf("reopen after failed append: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		if got := reopened.Lookup("g1", "orders", 0); got != 5 {
			t.Fatalf("recovered offset = %d, want 5", got)
		}
	})

	t.Run("sync failure", func(t *testing.T) {
		dataDir := t.TempDir()
		log, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 2)); err != nil {
			t.Fatal(err)
		}
		path := OffsetsLogPath(dataDir)
		before := fileSize(t, path)

		origWrite := fileWriteHook
		origSync := fileSyncHook
		defer func() {
			fileWriteHook = origWrite
			fileSyncHook = origSync
		}()
		injected := errors.New("injected offsets sync failure")
		failSync := true
		fileSyncHook = func(f *os.File) error {
			if strings.HasSuffix(f.Name(), "offsets.log") && failSync {
				failSync = false
				return injected
			}
			return f.Sync()
		}
		err = log.Append(context.Background(), testOffsetEntry("g1", "orders", 0, 4))
		if !errors.Is(err, ErrStorageFailed) || !errors.Is(err, injected) {
			t.Fatalf("Append error = %v, want ErrStorageFailed wrapping injected", err)
		}
		if got := log.Lookup("g1", "orders", 0); got != 2 {
			t.Fatalf("Lookup after failed sync = %d, want 2", got)
		}
		if got := fileSize(t, path); got != before {
			t.Fatalf("file size after failed sync = %d, want %d", got, before)
		}
		fileWriteHook = origWrite
		fileSyncHook = origSync
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenOffsetsLog(dataDir)
		if err != nil {
			t.Fatalf("reopen after failed sync: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		if got := reopened.Lookup("g1", "orders", 0); got != 2 {
			t.Fatalf("recovered offset = %d, want 2", got)
		}
	})
}

func TestOffsetsLogConcurrentAppendsCoalesce(t *testing.T) {
	log, err := OpenOffsetsLog(t.TempDir())
	if err != nil {
		t.Fatalf("OpenOffsetsLog: %v", err)
	}
	origSync := fileSyncHook
	defer func() { fileSyncHook = origSync }()
	var syncs atomic.Int32
	fileSyncHook = func(f *os.File) error {
		if strings.HasSuffix(f.Name(), "offsets.log") {
			syncs.Add(1)
			time.Sleep(10 * time.Millisecond)
		}
		return f.Sync()
	}

	const workers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			group := fmt.Sprintf("g%d", i)
			for off := uint64(1); off <= 3; off++ {
				if err := log.Append(context.Background(), testOffsetEntry(group, "orders", 0, off)); err != nil {
					errs <- err
					return
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Append: %v", err)
	}
	if got := syncs.Load(); got >= workers {
		t.Fatalf("offsets fsync count = %d, want fewer than %d requests via group commit", got, workers)
	}
	for i := 0; i < workers; i++ {
		group := fmt.Sprintf("g%d", i)
		if got := log.Lookup(group, "orders", 0); got != 3 {
			t.Fatalf("Lookup(%s) = %d, want 3", group, got)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	fileSyncHook = origSync
}

func TestOffsetsLogReadHelpers(t *testing.T) {
	entries := []OffsetEntry{
		testOffsetEntry("g1", "orders", 0, 1),
		testOffsetEntry("g2", "orders", 1, 9),
	}
	var stream bytes.Buffer
	for _, entry := range entries {
		raw, err := EncodeOffsetRecord(entry)
		if err != nil {
			t.Fatal(err)
		}
		stream.Write(raw)
	}
	r := bytes.NewReader(stream.Bytes())
	for _, want := range entries {
		got, n, err := ReadOffsetRecord(r)
		if err != nil {
			t.Fatalf("ReadOffsetRecord: %v", err)
		}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
		wantSize, _ := OffsetRecordSize(want)
		if n != wantSize {
			t.Fatalf("read size = %d, want %d", n, wantSize)
		}
	}
	if _, _, err := ReadOffsetRecord(r); !errors.Is(err, io.EOF) {
		t.Fatalf("end of stream error = %v, want io.EOF", err)
	}

	raw, err := EncodeOffsetRecord(entries[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadOffsetRecord(bytes.NewReader(raw[:len(raw)-3])); !errors.Is(err, ErrIncompleteRecord) {
		t.Fatalf("truncated read error = %v, want ErrIncompleteRecord", err)
	}
	bad := append([]byte(nil), raw...)
	bad[0] = 'X'
	if _, _, err := ReadOffsetRecord(bytes.NewReader(bad)); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("bad magic read error = %v, want ErrCorruptRecord", err)
	}
}
