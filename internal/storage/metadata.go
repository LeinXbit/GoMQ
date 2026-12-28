// Package storage implements GoMQ persistence: topic metadata, the partition
// WAL with segments and sparse indexes (S3), and (in later stages) recovery
// and the consumer offsets log.
package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"

	"github.com/LeinXbit/GoMQ/internal/model"
)

// MetadataFormatVersion is the supported schema version of meta/topics.json.
const MetadataFormatVersion = 1

// TopicsFile is the on-disk schema of meta/topics.json.
type TopicsFile struct {
	FormatVersion int           `json:"format_version"`
	Topics        []model.Topic `json:"topics"`
}

// TopicsPath returns the path of the topic metadata file.
func TopicsPath(dataDir string) string {
	return filepath.Join(dataDir, "meta", "topics.json")
}

// EnsureBaseDirs creates the base data directory layout that always exists.
func EnsureBaseDirs(dataDir string) error {
	dirs := []string{
		dataDir,
		filepath.Join(dataDir, "meta"),
		filepath.Join(dataDir, "consumer_offsets"),
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create directory %q: %w", dir, err)
		}
	}
	return nil
}

// PartitionDir returns the directory of one partition.
func PartitionDir(dataDir, topic string, partition int32) string {
	return filepath.Join(dataDir, topic, fmt.Sprintf("partition-%d", partition))
}

// EnsureTopicDirs creates partition directories for a topic.
func EnsureTopicDirs(dataDir, topic string, partitions int) error {
	if err := model.ValidateTopicName(topic); err != nil {
		return err
	}
	if err := model.ValidatePartitionCount(partitions); err != nil {
		return err
	}
	for id := 0; id < partitions; id++ {
		dir := PartitionDir(dataDir, topic, int32(id))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create partition directory %q: %w", dir, err)
		}
	}
	return nil
}

// LoadTopics reads meta/topics.json. A missing file means an empty broker.
func LoadTopics(dataDir string) ([]model.Topic, error) {
	path := TopicsPath(dataDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read topic metadata %q: %w", path, err)
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var file TopicsFile
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("decode topic metadata %q: %w", path, err)
	}
	if file.FormatVersion != MetadataFormatVersion {
		return nil, fmt.Errorf("topic metadata %q: unsupported format_version %d (want %d)", path, file.FormatVersion, MetadataFormatVersion)
	}

	seen := make(map[string]struct{}, len(file.Topics))
	topics := make([]model.Topic, 0, len(file.Topics))
	for i, t := range file.Topics {
		if err := model.ValidateTopicName(t.Name); err != nil {
			return nil, fmt.Errorf("topic metadata %q: topics[%d]: %w", path, i, err)
		}
		if err := model.ValidatePartitionCount(int(t.PartitionCount)); err != nil {
			return nil, fmt.Errorf("topic metadata %q: topic %q: %w", path, t.Name, err)
		}
		if _, dup := seen[t.Name]; dup {
			return nil, fmt.Errorf("topic metadata %q: duplicate topic %q", path, t.Name)
		}
		seen[t.Name] = struct{}{}
		topics = append(topics, t)
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Name < topics[j].Name })
	return topics, nil
}

// SaveTopics atomically persists topic metadata using temp file + fsync + rename.
func SaveTopics(dataDir string, topics []model.Topic) error {
	metaDir := filepath.Join(dataDir, "meta")
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return fmt.Errorf("create metadata directory %q: %w", metaDir, err)
	}

	seen := make(map[string]struct{}, len(topics))
	sorted := make([]model.Topic, len(topics))
	copy(sorted, topics)
	for _, t := range sorted {
		if err := model.ValidateTopicName(t.Name); err != nil {
			return fmt.Errorf("save topic metadata: %w", err)
		}
		if err := model.ValidatePartitionCount(int(t.PartitionCount)); err != nil {
			return fmt.Errorf("save topic metadata: topic %q: %w", t.Name, err)
		}
		if _, dup := seen[t.Name]; dup {
			return fmt.Errorf("save topic metadata: duplicate topic %q", t.Name)
		}
		seen[t.Name] = struct{}{}
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	payload, err := json.MarshalIndent(TopicsFile{FormatVersion: MetadataFormatVersion, Topics: sorted}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode topic metadata: %w", err)
	}
	payload = append(payload, '\n')

	tmpPath := filepath.Join(metaDir, "topics.json.tmp")
	finalPath := TopicsPath(dataDir)

	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create temp metadata file %q: %w", tmpPath, err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	if _, err := f.Write(payload); err != nil {
		cleanup()
		return fmt.Errorf("write temp metadata file %q: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temp metadata file %q: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp metadata file %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace metadata file %q: %w", finalPath, err)
	}
	if err := syncDir(metaDir); err != nil {
		return fmt.Errorf("sync metadata directory %q: %w", metaDir, err)
	}
	return nil
}

// syncDir fsyncs a directory so a rename is durable. Windows does not support
// fsync on directory handles, so it is a no-op there.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return err
	}
	return nil
}
