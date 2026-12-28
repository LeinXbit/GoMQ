package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LeinXbit/GoMQ/internal/model"
)

func sampleTopics() []model.Topic {
	created := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	return []model.Topic{
		{Name: "order.created", PartitionCount: 3, CreatedAt: created},
		{Name: "user.registered", PartitionCount: 1, CreatedAt: created},
	}
}

func TestLoadTopicsMissingFileReturnsEmpty(t *testing.T) {
	dir := t.TempDir()
	topics, err := LoadTopics(dir)
	if err != nil {
		t.Fatalf("LoadTopics: %v", err)
	}
	if len(topics) != 0 {
		t.Fatalf("expected empty topics, got %v", topics)
	}
}

func TestSaveAndLoadTopicsRoundTrip(t *testing.T) {
	dir := t.TempDir()
	input := []model.Topic{
		{Name: "user.registered", PartitionCount: 1, CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
		{Name: "order.created", PartitionCount: 3, CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	if err := SaveTopics(dir, input); err != nil {
		t.Fatalf("SaveTopics: %v", err)
	}

	raw, err := os.ReadFile(TopicsPath(dir))
	if err != nil {
		t.Fatalf("read topics file: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"format_version": 1`) {
		t.Errorf("metadata missing format_version: %s", text)
	}
	if strings.Index(text, "order.created") > strings.Index(text, "user.registered") {
		t.Errorf("topics should be sorted by name: %s", text)
	}
	if _, err := os.Stat(filepath.Join(dir, "meta", "topics.json.tmp")); !os.IsNotExist(err) {
		t.Errorf("temp file should not remain after atomic save, stat err=%v", err)
	}

	loaded, err := LoadTopics(dir)
	if err != nil {
		t.Fatalf("LoadTopics: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("expected 2 topics, got %d", len(loaded))
	}
	if loaded[0].Name != "order.created" || loaded[0].PartitionCount != 3 {
		t.Errorf("unexpected first topic: %+v", loaded[0])
	}
	if loaded[1].Name != "user.registered" || loaded[1].PartitionCount != 1 {
		t.Errorf("unexpected second topic: %+v", loaded[1])
	}
	if !loaded[0].CreatedAt.Equal(input[1].CreatedAt) {
		t.Errorf("created_at not preserved: got %s want %s", loaded[0].CreatedAt, input[1].CreatedAt)
	}
}

func TestSaveTopicsOverwritesAtomically(t *testing.T) {
	dir := t.TempDir()
	if err := SaveTopics(dir, sampleTopics()[:1]); err != nil {
		t.Fatalf("first save: %v", err)
	}
	if err := SaveTopics(dir, sampleTopics()); err != nil {
		t.Fatalf("second save: %v", err)
	}
	loaded, err := LoadTopics(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("expected 2 topics after overwrite, got %d", len(loaded))
	}
}

func TestSaveEmptyTopicsWritesArrayNotNull(t *testing.T) {
	dir := t.TempDir()
	if err := SaveTopics(dir, nil); err != nil {
		t.Fatalf("save nil topics: %v", err)
	}
	raw, _ := os.ReadFile(TopicsPath(dir))
	if strings.Contains(string(raw), "null") {
		t.Fatalf("empty topics should serialize as [], got: %s", raw)
	}
	loaded, err := LoadTopics(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(loaded) != 0 {
		t.Fatalf("expected 0 topics, got %d", len(loaded))
	}
}

func TestSaveTopicsRejectsDuplicatesAndInvalid(t *testing.T) {
	dir := t.TempDir()
	dup := []model.Topic{
		{Name: "orders", PartitionCount: 1},
		{Name: "orders", PartitionCount: 2},
	}
	if err := SaveTopics(dir, dup); err == nil {
		t.Fatal("expected duplicate topic error")
	}
	bad := []model.Topic{{Name: "../escape", PartitionCount: 1}}
	if err := SaveTopics(dir, bad); err == nil {
		t.Fatal("expected invalid topic name error")
	}
	if _, err := os.Stat(TopicsPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("invalid save must not create metadata file, stat err=%v", err)
	}
}

func TestLoadTopicsRejectsCorruption(t *testing.T) {
	cases := []struct {
		name    string
		content string
		wantSub string
	}{
		{"invalid json", "{not json", "decode topic metadata"},
		{"wrong version", `{"format_version": 2, "topics": []}`, "unsupported format_version"},
		{"missing version", `{"topics": []}`, "unsupported format_version"},
		{"unknown field", `{"format_version": 1, "topics": [], "extra": true}`, "unknown field"},
		{"invalid topic name", `{"format_version": 1, "topics": [{"name": "../x", "partitions": 1, "created_at": "2026-01-01T00:00:00Z"}]}`, "invalid topic name"},
		{"invalid partitions", `{"format_version": 1, "topics": [{"name": "orders", "partitions": 0, "created_at": "2026-01-01T00:00:00Z"}]}`, "invalid partition count"},
		{"duplicate topic", `{"format_version": 1, "topics": [
			{"name": "orders", "partitions": 1, "created_at": "2026-01-01T00:00:00Z"},
			{"name": "orders", "partitions": 1, "created_at": "2026-01-01T00:00:00Z"}
		]}`, "duplicate topic"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "meta"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(TopicsPath(dir), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := LoadTopics(dir)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error should contain %q, got: %v", tc.wantSub, err)
			}
		})
	}
}

func TestLoadTopicsIgnoresLeftoverTempFile(t *testing.T) {
	dir := t.TempDir()
	if err := SaveTopics(dir, sampleTopics()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta", "topics.json.tmp"), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	topics, err := LoadTopics(dir)
	if err != nil {
		t.Fatalf("leftover temp file must not affect load: %v", err)
	}
	if len(topics) != 2 {
		t.Fatalf("expected 2 topics, got %d", len(topics))
	}
}

func TestEnsureBaseDirs(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "data")
	if err := EnsureBaseDirs(dir); err != nil {
		t.Fatalf("EnsureBaseDirs: %v", err)
	}
	for _, sub := range []string{"", "meta", "consumer_offsets"} {
		info, err := os.Stat(filepath.Join(dir, sub))
		if err != nil || !info.IsDir() {
			t.Errorf("expected directory %q to exist, err=%v", filepath.Join(dir, sub), err)
		}
	}
}

func TestEnsureTopicDirs(t *testing.T) {
	dir := t.TempDir()
	if err := EnsureTopicDirs(dir, "order.created", 3); err != nil {
		t.Fatalf("EnsureTopicDirs: %v", err)
	}
	for id := 0; id < 3; id++ {
		info, err := os.Stat(PartitionDir(dir, "order.created", int32(id)))
		if err != nil || !info.IsDir() {
			t.Errorf("partition dir %d missing: %v", id, err)
		}
	}
	if _, err := os.Stat(PartitionDir(dir, "order.created", 3)); !os.IsNotExist(err) {
		t.Errorf("partition-3 should not exist, stat err=%v", err)
	}
	if err := EnsureTopicDirs(dir, "../escape", 1); err == nil {
		t.Error("expected invalid topic error")
	}
	if err := EnsureTopicDirs(dir, "orders", 65); err == nil {
		t.Error("expected invalid partition count error")
	}
}
