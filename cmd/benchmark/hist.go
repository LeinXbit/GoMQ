package main

import (
	"math"
	"sort"
)

// latencyHist is a fixed-bucket latency histogram with ~10% relative bucket
// resolution, sufficient for P50/P95/P99 benchmark reporting without retaining
// every sample.
type latencyHist struct {
	bounds []float64
	counts []int64
	total  int64
	sum    float64
	max    float64
}

func newLatencyHist() *latencyHist {
	bounds := make([]float64, 0, 160)
	for v := 0.00001; v < 60; v *= 1.10 {
		bounds = append(bounds, v)
	}
	bounds = append(bounds, 60)
	return &latencyHist{bounds: bounds, counts: make([]int64, len(bounds)+1)}
}

func (h *latencyHist) Observe(seconds float64) {
	if seconds < 0 || math.IsNaN(seconds) {
		seconds = 0
	}
	if math.IsInf(seconds, 1) {
		seconds = 60
	}
	h.total++
	h.sum += seconds
	if seconds > h.max {
		h.max = seconds
	}
	idx := sort.SearchFloat64s(h.bounds, seconds)
	h.counts[idx]++
}

func (h *latencyHist) Merge(other *latencyHist) {
	if other == nil || len(other.bounds) != len(h.bounds) {
		return
	}
	h.total += other.total
	h.sum += other.sum
	if other.max > h.max {
		h.max = other.max
	}
	for i := range h.counts {
		h.counts[i] += other.counts[i]
	}
}

// Percentile returns an upper-bound bucket estimate in seconds.
func (h *latencyHist) Percentile(p float64) float64 {
	if h.total == 0 {
		return 0
	}
	if p <= 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	rank := int64(math.Ceil(p * float64(h.total)))
	if rank < 1 {
		rank = 1
	}
	var cumulative int64
	for i, c := range h.counts {
		cumulative += c
		if cumulative >= rank {
			if i < len(h.bounds) {
				return h.bounds[i]
			}
			return h.max
		}
	}
	return h.max
}

func medianFloat(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	cp := append([]float64(nil), values...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}
