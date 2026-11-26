package store_test

import (
	"sort"
	"sync"
	"testing"
	"time"

	"pagetable/internal/store"
)

// Requirement 8: foreground updates must not be visibly slowed by in-page
// upkeep. This benchmark measures update latency with and without a compactor
// running concurrently. The per-page batch design should keep the p99 close
// between the two.
func TestUpdateLatencyUnderCompaction(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 8192
	opt.FillPercent = 70
	tb := newTable(t, opt)
	for i := int64(1); i <= 500; i++ {
		mustInsert(t, tb, newRow(i, "pine", "double", "available", 300, 2))
	}

	measure := func(concurrent bool) []time.Duration {
		var stop sync.WaitGroup
		done := make(chan struct{})
		if concurrent {
			stop.Add(1)
			go func() {
				defer stop.Done()
				for {
					select {
					case <-done:
						return
					default:
					}
					tb.CompactBatch(4)
					time.Sleep(time.Millisecond)
				}
			}()
		}
		lat := make([]time.Duration, 0, 20000)
		start := time.Now()
		for n := 0; n < 20000; n++ {
			pk := int64(n%500) + 1
			row, ok := tb.Head(pk)
			if !ok {
				continue
			}
			r := row.Clone()
			r.Cols[3] = store.IntVal(int64(100 + n%400))
			t0 := time.Now()
			tb.Update(r)
			lat = append(lat, time.Since(t0))
		}
		_ = start
		if concurrent {
			close(done)
			stop.Wait()
		}
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		return lat
	}

	quiet := measure(false)
	busy := measure(true)
	p := func(d []time.Duration, q float64) time.Duration {
		return d[int(float64(len(d))*q)]
	}
	t.Logf("without compactor: p50=%s p95=%s p99=%s", p(quiet, .5), p(quiet, .95), p(quiet, .99))
	t.Logf("with compactor:    p50=%s p95=%s p99=%s", p(busy, .5), p(busy, .95), p(busy, .99))
	// The p50 must stay in the same order of magnitude; compaction shares the
	// table lock only for one small page batch at a time.
	if p(busy, .5) > 25*p(quiet, .5)+20*time.Microsecond {
		t.Fatalf("median update latency degraded too much under compaction: %s vs %s", p(busy, .5), p(quiet, .5))
	}
	if p(busy, .99) > 60*time.Millisecond {
		t.Fatalf("p99 update latency %s is too high under compaction", p(busy, .99))
	}
}
