package model

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateTopicName(t *testing.T) {
	longest := strings.Repeat("a", MaxTopicNameLen)
	valid := []string{"a", "orders", "order.created", "a_b-c.1", "Topic123", "__dlq.order.created", longest}
	for _, name := range valid {
		if err := ValidateTopicName(name); err != nil {
			t.Errorf("ValidateTopicName(%q) unexpected error: %v", name, err)
		}
	}

	invalid := []string{
		"", ".", "..", "-leading", ".hidden", "has space", "a/b", `a\b`,
		"topic:1", "中文", strings.Repeat("a", MaxTopicNameLen+1),
	}
	for _, name := range invalid {
		if err := ValidateTopicName(name); err == nil {
			t.Errorf("ValidateTopicName(%q) expected error", name)
		} else if !errors.Is(err, ErrInvalidTopicName) {
			t.Errorf("ValidateTopicName(%q) error = %v, want ErrInvalidTopicName", name, err)
		}
	}
}

func TestValidateUserTopicNameRejectsInternalPrefix(t *testing.T) {
	for _, name := range []string{"__dlq.orders", "__internal"} {
		if err := ValidateUserTopicName(name); !errors.Is(err, ErrInvalidTopicName) {
			t.Errorf("ValidateUserTopicName(%q) error = %v, want ErrInvalidTopicName", name, err)
		}
	}
	if err := ValidateUserTopicName("order.created"); err != nil {
		t.Errorf("valid user topic rejected: %v", err)
	}
}

func TestValidatePartitionCount(t *testing.T) {
	for _, n := range []int{1, 2, 64} {
		if err := ValidatePartitionCount(n); err != nil {
			t.Errorf("ValidatePartitionCount(%d) unexpected error: %v", n, err)
		}
	}
	for _, n := range []int{-1, 0, 65} {
		if err := ValidatePartitionCount(n); !errors.Is(err, ErrInvalidPartitionCount) {
			t.Errorf("ValidatePartitionCount(%d) error = %v, want ErrInvalidPartitionCount", n, err)
		}
	}
}

func TestValidateGroupName(t *testing.T) {
	valid := []string{"order-service", "analytics_service", "g1"}
	for _, name := range valid {
		if err := ValidateGroupName(name); err != nil {
			t.Errorf("ValidateGroupName(%q) unexpected error: %v", name, err)
		}
	}
	invalid := []string{"", ".", "..", "-g", "group name", "a/b"}
	for _, name := range invalid {
		if err := ValidateGroupName(name); !errors.Is(err, ErrInvalidGroupName) {
			t.Errorf("ValidateGroupName(%q) error = %v, want ErrInvalidGroupName", name, err)
		}
	}
}
