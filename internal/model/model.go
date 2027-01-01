// Package model defines pure domain types and validation rules shared across GoMQ.
// It must not import storage, network, or broker runtime packages.
package model

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const (
	// MaxTopicNameLen is the maximum byte length of a topic name.
	MaxTopicNameLen = 128
	// MaxGroupNameLen is the maximum byte length of a consumer group name.
	MaxGroupNameLen = 128
	// MaxPartitionsPerTopic is the maximum partition count allowed in v1.0.
	MaxPartitionsPerTopic = 64
	// MaxMessageIDLen is the maximum byte length of an optional business MessageID.
	MaxMessageIDLen = 256
	// MaxHeaders is the maximum number of headers stored in one record (including broker headers).
	MaxHeaders = 64
	// MaxUserHeaders is the maximum number of user-supplied headers on PUBLISH.
	MaxUserHeaders = 48
	// MaxNackErrorLen is the maximum byte length of a NACK error message.
	MaxNackErrorLen = 512
	// MaxHeaderKeyLen is the maximum byte length of a header key.
	MaxHeaderKeyLen = 64
	// ReservedHeaderPrefix is reserved for broker-added headers such as DLQ metadata.
	ReservedHeaderPrefix = "gomq-"
	// InternalTopicPrefix marks broker-managed topics (for example __dlq.<topic>).
	InternalTopicPrefix = "__"
	// DLQPrefix is the topic prefix used for dead-letter topics.
	DLQPrefix = "__dlq."
)

var (
	namePattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)

	// ErrInvalidTopicName indicates a malformed or reserved topic name.
	ErrInvalidTopicName = errors.New("invalid topic name")
	// ErrInvalidGroupName indicates a malformed consumer group name.
	ErrInvalidGroupName = errors.New("invalid group name")
	// ErrInvalidPartitionCount indicates an out-of-range partition count.
	ErrInvalidPartitionCount = errors.New("invalid partition count")
)

// Message is the domain representation of a single message.
// ID is an optional client-provided business identifier; the unique physical
// identity of a stored message is (Topic, Partition, Offset).
type Message struct {
	ID        string
	Topic     string
	Partition int32
	Offset    uint64
	// Attempt is the number of failed NACKs for this delivery (0 for a first
	// delivery). It is consumer-group delivery metadata and is not persisted
	// in the partition WAL record.
	Attempt   uint16
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
	Timestamp time.Time
}

// Topic describes topic metadata.
type Topic struct {
	Name           string    `json:"name" yaml:"name"`
	PartitionCount int32     `json:"partitions" yaml:"partitions"`
	CreatedAt      time.Time `json:"created_at" yaml:"created_at"`
}

// Partition identifies a partition of a topic.
type Partition struct {
	Topic string
	ID    int32
}

// ConsumerGroup tracks committed offsets for a group on a topic.
// Offsets maps partition ID to the next offset to be consumed (committed watermark).
type ConsumerGroup struct {
	Name    string
	Topic   string
	Offsets map[int32]uint64
}

// ValidateTopicName validates a topic name (including broker-reserved names such as __dlq.*).
func ValidateTopicName(name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("%w: %q must match %s", ErrInvalidTopicName, name, namePattern.String())
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: %q is not allowed", ErrInvalidTopicName, name)
	}
	return nil
}

// ValidateUserTopicName validates a topic name requested by a user.
// Names starting with "__" are reserved for broker-managed topics.
func ValidateUserTopicName(name string) error {
	if err := ValidateTopicName(name); err != nil {
		return err
	}
	if strings.HasPrefix(name, InternalTopicPrefix) {
		return fmt.Errorf("%w: prefix %q is reserved for broker-managed topics", ErrInvalidTopicName, InternalTopicPrefix)
	}
	return nil
}

// DLQTopicName returns the broker-managed dead-letter topic name for source.
// Short source names keep the historical "__dlq.<source>" form. Longer names
// are truncated and suffixed with a deterministic SHA-256 digest so the result
// stays within MaxTopicNameLen and remains valid and collision-resistant.
func DLQTopicName(source string) (string, error) {
	if err := ValidateTopicName(source); err != nil {
		return "", err
	}
	if len(DLQPrefix)+len(source) <= MaxTopicNameLen {
		return DLQPrefix + source, nil
	}
	sum := sha256.Sum256([]byte(source))
	digest := hex.EncodeToString(sum[:8])
	maxBase := MaxTopicNameLen - len(DLQPrefix) - 1 - len(digest)
	const suffix = "."
	name := DLQPrefix + source[:maxBase] + suffix + digest
	if err := ValidateTopicName(name); err != nil {
		return "", err
	}
	return name, nil
}

// ValidateGroupName validates a consumer group name.
func ValidateGroupName(name string) error {
	if !namePattern.MatchString(name) || name == "." || name == ".." {
		return fmt.Errorf("%w: %q must match %s", ErrInvalidGroupName, name, namePattern.String())
	}
	return nil
}

// ValidatePartitionCount checks that n is within [1, MaxPartitionsPerTopic].
func ValidatePartitionCount(n int) error {
	if n < 1 || n > MaxPartitionsPerTopic {
		return fmt.Errorf("%w: must be between 1 and %d (got %d)", ErrInvalidPartitionCount, MaxPartitionsPerTopic, n)
	}
	return nil
}
