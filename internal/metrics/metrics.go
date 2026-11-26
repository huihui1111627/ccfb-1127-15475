// Package metrics holds the latency recorder used by the demo server.
package metrics

import (
	"sort"
	"strconv"
	"sync"
	"time"
)

// Bucket bounds are the upper edge of each histogram bucket, in microseconds.
var bounds = []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 10000}

// Histogram counts observed update latencies in microsecond buckets and keeps
// a bounded sample of the most recent observations for percentile reporting.
type Histogram struct {
	mu      sync.RWMutex
	counts  []int64
	total   int64
	samples []float64
	next    int
	max     float64
}

// New creates a histogram with room for keep recent samples.
func New(keep int) *Histogram {
	if keep <= 0 {
		keep = 4096
	}
	return &Histogram{
		counts:  make([]int64, len(bounds)+1),
		samples: make([]float64, 0, keep),
	}
}

// Observe records one duration.
func (h *Histogram) Observe(d time.Duration) {
	us := float64(d.Microseconds()) + float64(d.Nanoseconds()%1000)/1000
	h.mu.Lock()
	i := 0
	for i < len(bounds) && us > bounds[i] {
		i++
	}
	h.counts[i]++
	h.total++
	if us > h.max {
		h.max = us
	}
	if len(h.samples) < cap(h.samples) {
		h.samples = append(h.samples, us)
	} else {
		h.samples[h.next] = us
		h.next = (h.next + 1) % cap(h.samples)
	}
	h.mu.Unlock()
}

// Bucket is one histogram bar.
type Bucket struct {
	Label string  `json:"label"`
	From  float64 `json:"from"`
	Count int64   `json:"count"`
}

// Snapshot is a consistent view of the recorder.
type Snapshot struct {
	Total   int64    `json:"total"`
	MaxUS   float64  `json:"maxUS"`
	P50US   float64  `json:"p50US"`
	P90US   float64  `json:"p90US"`
	P95US   float64  `json:"p95US"`
	P99US   float64  `json:"p99US"`
	Buckets []Bucket `json:"buckets"`
}

// Snapshot computes percentiles and bucket counts.
func (h *Histogram) Snapshot() Snapshot {
	h.mu.RLock()
	counts := append([]int64(nil), h.counts...)
	samples := append([]float64(nil), h.samples...)
	max := h.max
	// Note: total is the lifetime count; samples is a bounded ring, so
	// percentiles describe the retained recent window.
	h.mu.RUnlock()

	s := Snapshot{MaxUS: max, Total: sum(counts)}
	lo := 0.0
	for i, c := range counts {
		label := "> " + fmtFloat(bounds[len(bounds)-1]) + "us"
		if i < len(bounds) {
			label = fmtFloat(lo) + "-" + fmtFloat(bounds[i]) + "us"
		}
		s.Buckets = append(s.Buckets, Bucket{Label: label, From: lo, Count: c})
		if i < len(bounds) {
			lo = bounds[i]
		}
	}
	if len(samples) > 0 {
		sort.Float64s(samples)
		s.P50US = pct(samples, 50)
		s.P90US = pct(samples, 90)
		s.P95US = pct(samples, 95)
		s.P99US = pct(samples, 99)
	}
	return s
}

func pct(sorted []float64, p int) float64 {
	i := p * len(sorted) / 100
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func sum(a []int64) int64 {
	var n int64
	for _, v := range a {
		n += v
	}
	return n
}

func fmtFloat(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// Reset clears the recorder.
func (h *Histogram) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.counts = make([]int64, len(bounds)+1)
	h.total = 0
	h.samples = h.samples[:0]
	h.next = 0
	h.max = 0
}
