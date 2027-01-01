package broker

import (
	"time"
)

const (
	defaultConsumerIdleTTL    = 10 * time.Minute
	defaultConsumerSweepEvery = time.Minute
)

// runConsumerJanitor periodically evicts idle per-partition consumer state from
// the in-memory registry. Committed offsets remain durable in offsets.log and
// are reloaded if the group/topic/partition is accessed again.
func (b *Broker) runConsumerJanitor(stop <-chan struct{}, done chan<- struct{}, interval, idleTTL time.Duration) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-ticker.C:
			b.cleanupIdleConsumerStates(now, idleTTL)
		}
	}
}

// cleanupIdleConsumerStates removes registry entries that have no active
// references, are past idleTTL since last use, have no live owner lease after
// purging, and hold no in-flight/retry/out-of-order-ACK maps. Lock order is
// consumerMu -> st.mu, matching the rest of the consumer path.
func (b *Broker) cleanupIdleConsumerStates(now time.Time, idleTTL time.Duration) int {
	if idleTTL <= 0 {
		idleTTL = defaultConsumerIdleTTL
	}
	removed := 0
	changed := false
	b.consumerMu.Lock()
	for key, st := range b.consumers {
		if st.refs != 0 {
			continue
		}
		last := st.lastUsed.Load()
		idle := true
		if last != 0 {
			idle = now.Sub(time.Unix(0, last)) >= idleTTL
		}
		if !idle {
			continue
		}
		st.mu.Lock()
		if st.hasOwner && now.Sub(st.ownerLastActive) <= b.cfg.Consumer.SessionTimeout.Std() {
			st.mu.Unlock()
			continue
		}
		if b.purgeStateLocked(st, now) {
			changed = true
		}
		if !st.hasOwner && len(st.acked) == 0 && len(st.inflight) == 0 && len(st.retries) == 0 {
			delete(b.consumers, key)
			removed++
		}
		st.mu.Unlock()
	}
	b.consumerMu.Unlock()
	if changed || removed > 0 {
		b.broadcastConsumer()
	}
	return removed
}
