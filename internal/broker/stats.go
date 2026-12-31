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

func metricTopicLabel(topic string) string {
	if model.ValidateTopicName(topic) != nil {
		return "_invalid"
	}
	return topic
}

func metricGroupLabel(group string) string {
	if model.ValidateGroupName(group) != nil {
		return "_invalid"
	}
	return group
}
