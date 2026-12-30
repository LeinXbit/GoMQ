package storage

import (
	"bytes"
	"context"
	"testing"
	"time"
)

// BenchmarkPartitionLogReadSequential measures repeated indexed reads of small
// batches, matching the broker consumer FETCH path.
func BenchmarkPartitionLogReadSequential(b *testing.B) {
	opts := LogOptions{
		Dir:            b.TempDir(),
		MaxMessageSize: 1024,
		SegmentSize:    1 << 20,
		IndexInterval:  64,
		SyncPolicy:     SyncPolicyBatch,
		FlushInterval:  time.Millisecond,
		BatchSize:      1000,
	}
	log, err := OpenPartitionLog(opts)
	if err != nil {
		b.Fatalf("OpenPartitionLog: %v", err)
	}
	defer func() { _ = log.Close(context.Background()) }()

	const total = 4096
	records := make([]Record, total)
	for i := range records {
		records[i] = Record{
			Timestamp: int64(1700000000000 + i),
			MessageID: []byte("bench-msg"),
			Value:     bytes.Repeat([]byte("v"), 64),
		}
	}
	if _, err := log.AppendBatch(context.Background(), records); err != nil {
		b.Fatalf("AppendBatch: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		offset := uint64((i * 100) % (total - 100))
		out, err := log.Read(offset, 100, 0)
		if err != nil {
			b.Fatalf("Read at %d: %v", offset, err)
		}
		if len(out) != 100 {
			b.Fatalf("Read at %d returned %d records, want 100", offset, len(out))
		}
	}
}
