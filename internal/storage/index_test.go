package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestIndexFileEncodeParse(t *testing.T) {
	entries := []IndexEntry{
		{Offset: 0, Position: 0},
		{Offset: 4, Position: 420},
		{Offset: 9, Position: 1000},
	}
	data := encodeIndexFile(entries)
	if len(data) != IndexHeaderSize+len(entries)*IndexEntrySize {
		t.Fatalf("encoded len = %d", len(data))
	}
	if !bytes.Equal(data[:4], []byte(IndexMagic)) || data[4] != IndexVersion || data[5] != 0 || data[6] != 0 || data[7] != 0 {
		t.Fatalf("bad index header: %x", data[:8])
	}
	parsed, err := parseIndexFile(data)
	if err != nil {
		t.Fatalf("parseIndexFile: %v", err)
	}
	if !reflect.DeepEqual(parsed, entries) {
		t.Fatalf("parsed = %+v, want %+v", parsed, entries)
	}
	empty := encodeIndexFile(nil)
	parsedEmpty, err := parseIndexFile(empty)
	if err != nil || len(parsedEmpty) != 0 {
		t.Fatalf("empty index parsed=%v err=%v", parsedEmpty, err)
	}
}

func TestIndexFileRejectsCorruption(t *testing.T) {
	base := encodeIndexFile([]IndexEntry{{0, 0}, {4, 100}})
	cases := []struct {
		name string
		data []byte
	}{
		{name: "short header", data: base[:IndexHeaderSize-1]},
		{name: "bad magic", data: func() []byte { b := append([]byte(nil), base...); copy(b[:4], "BAD!"); return b }()},
		{name: "bad version", data: func() []byte { b := append([]byte(nil), base...); b[4] = 9; return b }()},
		{name: "reserved non-zero", data: func() []byte { b := append([]byte(nil), base...); b[7] = 1; return b }()},
		{name: "misaligned entries", data: append(append([]byte(nil), base...), 1, 2, 3)},
		{name: "non-increasing offset", data: encodeIndexFile([]IndexEntry{{Offset: 5, Position: 0}, {Offset: 5, Position: 100}})},
		{name: "non-increasing position", data: encodeIndexFile([]IndexEntry{{Offset: 0, Position: 100}, {Offset: 1, Position: 100}})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseIndexFile(tc.data); !errors.Is(err, ErrCorruptIndex) {
				t.Fatalf("error = %v, want ErrCorruptIndex", err)
			}
		})
	}
}

func TestParseIndexForReadToleratesTornTail(t *testing.T) {
	data := encodeIndexFile([]IndexEntry{{0, 0}, {4, 100}})
	// Append a torn entry tail and set maxSize high enough for both entries.
	torn := append(append([]byte(nil), data...), 0x00, 0x01, 0x02)
	got := parseIndexForRead(torn, 1000)
	if len(got) != 2 || got[1].Offset != 4 {
		t.Fatalf("tolerant parse = %+v, want 2 valid entries", got)
	}
	// Entries whose positions are not below the committed segment size are ignored.
	got = parseIndexForRead(data, 100)
	if len(got) != 1 || got[0].Offset != 0 {
		t.Fatalf("size-limited parse = %+v, want only first entry", got)
	}
	if got := parseIndexForRead([]byte("bad"), 100); got != nil {
		t.Fatalf("bad header parse = %+v, want nil", got)
	}
}

func TestLookupIndexPosition(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.idx")
	entries := []IndexEntry{
		{Offset: 0, Position: 0},
		{Offset: 4, Position: 400},
		{Offset: 8, Position: 900},
	}
	if err := os.WriteFile(path, encodeIndexFile(entries), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	cases := []struct {
		target  uint64
		maxSize int64
		wantPos int64
		wantOK  bool
	}{
		{target: 0, maxSize: 1000, wantPos: 0, wantOK: true},
		{target: 3, maxSize: 1000, wantPos: 0, wantOK: true},
		{target: 4, maxSize: 1000, wantPos: 400, wantOK: true},
		{target: 7, maxSize: 1000, wantPos: 400, wantOK: true},
		{target: 8, maxSize: 1000, wantPos: 900, wantOK: true},
		{target: 99, maxSize: 1000, wantPos: 900, wantOK: true},
		{target: 9, maxSize: 500, wantPos: 400, wantOK: true}, // last entry beyond committed size 500
		{target: 1, maxSize: 1, wantPos: 0, wantOK: true},
		{target: 8, maxSize: 10, wantPos: 0, wantOK: true},
	}
	for _, tc := range cases {
		pos, ok := lookupIndexPosition(path, tc.target, tc.maxSize)
		if ok != tc.wantOK || (ok && pos != tc.wantPos) {
			t.Errorf("lookup(target=%d, maxSize=%d) = (%d,%v), want (%d,%v)", tc.target, tc.maxSize, pos, ok, tc.wantPos, tc.wantOK)
		}
	}
	if _, ok := lookupIndexPosition(filepath.Join(dir, "missing.idx"), 0, 100); ok {
		t.Fatal("missing index should not resolve")
	}
	corrupt := filepath.Join(dir, "bad.idx")
	if err := os.WriteFile(corrupt, []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok := lookupIndexPosition(corrupt, 0, 100); ok {
		t.Fatal("corrupt index should not resolve")
	}
}

func TestWriteIndexAtomicReplacesExisting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "000001.idx")
	old := []IndexEntry{{Offset: 0, Position: 0}}
	updated := []IndexEntry{{Offset: 0, Position: 0}, {Offset: 5, Position: 250}}
	if err := writeIndexAtomic(path, old); err != nil {
		t.Fatalf("write old: %v", err)
	}
	if err := writeIndexAtomic(path, updated); err != nil {
		t.Fatalf("replace: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	got, err := parseIndexFile(data)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !reflect.DeepEqual(got, updated) {
		t.Fatalf("index = %+v, want %+v", got, updated)
	}
}
