package broker

import (
	"sort"

	"github.com/LeinXbit/GoMQ/internal/model"
)

// RuntimeStats is a point-in-time aggregate used by the HTTP metrics endpoint.
type RuntimeStats struct {
	Topics       int    `json:"topics"`
	Partitions   int    `json:"partitions"`
	StorageBytes int64  `json:"storage_bytes"`
	ConsumerLag  uint64 `json:"consumer_lag"`
}

// Stats returns live topic/partition/storage/lag totals.
func (b *Broker) Stats() RuntimeStats {
	b.mu.RLock()
	topics := make(map[string]*Topic, len(b.topics))
	for name, t := range b.topics {
		topics[name] = t
	}
	b.mu.RUnlock()

	stats := RuntimeStats{Topics: len(topics)}
	for _, t := range topics {
		parts := t.Partitions()
		stats.Partitions += len(parts)
		for _, p := range parts {
			stats.StorageBytes += p.log.TotalSize()
		}
	}
	for _, ref := range b.snapshotConsumerStates() {
		t, ok := topics[ref.key.topic]
		if !ok {
			continue
		}
		p, ok := t.Partition(ref.key.partition)
		if !ok {
			continue
		}
		ref.st.mu.Lock()
		committed := ref.st.committed
		ref.st.mu.Unlock()
		stats.ConsumerLag += consumerLag(p.log.HighWatermark(), committed)
	}
	return stats
}

// ConsumerGroups returns committed offsets for all known consumer groups,
// merging persisted offsets with in-memory group state. Results are sorted by
// group name and topic.
func (b *Broker) ConsumerGroups() []model.ConsumerGroup {
	type groupTopic struct {
		group string
		topic string
	}
	b.mu.RLock()
	topics := make(map[string]*Topic, len(b.topics))
	for name, t := range b.topics {
		topics[name] = t
	}
	b.mu.RUnlock()

	offsetLog := b.offsetsLogSnapshot()
	states := b.snapshotConsumerStates()

	offsets := make(map[groupTopic]map[int32]uint64)
	add := func(group, topic string, partition int32, committed uint64) {
		t, ok := topics[topic]
		if !ok {
			return
		}
		if _, ok := t.Partition(partition); !ok {
			return
		}
		key := groupTopic{group: group, topic: topic}
		m := offsets[key]
		if m == nil {
			m = make(map[int32]uint64)
			offsets[key] = m
		}
		m[partition] = committed
	}
	if offsetLog != nil {
		for key, committed := range offsetLog.Entries() {
			add(key.Group, key.Topic, key.Partition, committed)
		}
	}
	for _, ref := range states {
		ref.st.mu.Lock()
		committed := ref.st.committed
		ref.st.mu.Unlock()
		add(ref.key.group, ref.key.topic, ref.key.partition, committed)
	}

	keys := make([]groupTopic, 0, len(offsets))
	for key := range offsets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].group == keys[j].group {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].group < keys[j].group
	})
	out := make([]model.ConsumerGroup, 0, len(keys))
	for _, key := range keys {
		out = append(out, model.ConsumerGroup{
			Name:    key.group,
			Topic:   key.topic,
			Offsets: offsets[key],
		})
	}
	return out
}

func consumerLag(highWatermark, committed uint64) uint64 {
	if highWatermark > committed {
		return highWatermark - committed
	}
	return 0
}

const (
	// maxMetricGroupLabels bounds distinct group label values exported to
	// Prometheus. Requests for additional valid group names share "_other" so
	// arbitrary client-chosen group strings cannot grow metric cardinality
	// without bound.
	maxMetricGroupLabels = 256
)

// metricTopicLabel maps a requested topic name to a bounded metric label:
// malformed names collapse to "_invalid", valid names that do not match a
// registered topic collapse to "_unknown", and existing topics keep their name.
func (b *Broker) metricTopicLabel(topic string) string {
	if model.ValidateTopicName(topic) != nil {
		return "_invalid"
	}
	b.mu.RLock()
	_, exists := b.topics[topic]
	b.mu.RUnlock()
	if !exists {
		return "_unknown"
	}
	return topic
}

// metricPublishTopicLabel is metricTopicLabel for publish requests, where
// internal "__" topics are not user-publishable and map to "_invalid".
func (b *Broker) metricPublishTopicLabel(topic string) string {
	if model.ValidateUserTopicName(topic) != nil {
		return "_invalid"
	}
	return b.metricTopicLabel(topic)
}

// metricGroupLabel bounds group label cardinality while preserving exact names
// for the first maxMetricGroupLabels valid groups seen by this broker.
func (b *Broker) metricGroupLabel(group string) string {
	if model.ValidateGroupName(group) != nil {
		return "_invalid"
	}
	b.metricGroupMu.Lock()
	defer b.metricGroupMu.Unlock()
	if b.metricGroups == nil {
		b.metricGroups = make(map[string]struct{})
	}
	if _, ok := b.metricGroups[group]; ok {
		return group
	}
	if len(b.metricGroups) >= maxMetricGroupLabels {
		return "_other"
	}
	b.metricGroups[group] = struct{}{}
	return group
}
