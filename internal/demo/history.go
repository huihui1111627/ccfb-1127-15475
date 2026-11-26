package demo

import (
	"fmt"
	"strings"
	"time"

	"pagetable/internal/sim"
	"pagetable/internal/store"
)

// CompactionReport is one recorded compaction round.
type CompactionReport struct {
	At     time.Time           `json:"at"`
	Table  string              `json:"table"`
	Result store.CompactResult `json:"result"`
	Source string              `json:"source"`
}

// GrowthPoint is one sampled growth point for a table.
type GrowthPoint struct {
	At         int64   `json:"at"`
	TableBytes int64   `json:"tableBytes"`
	NaiveTable int64   `json:"naiveTableBytes"`
	Index      []int64 `json:"indexBytes"`
	NaiveIndex []int64 `json:"naiveIndexBytes"`
	Pages      int     `json:"pages"`
	AllVisible int     `json:"allVisible"`
	Reclaim    int64   `json:"reclaimable"`
	DeadBytes  int64   `json:"deadBytes"`
	Longest    int     `json:"longestChain"`
}

func pointOf(tb *store.Table, at int64) GrowthPoint {
	st := tb.Stats()
	p := GrowthPoint{
		At:         at,
		TableBytes: st.UsedBytes,
		NaiveTable: st.NaiveTableBytes,
		Pages:      st.Pages,
		AllVisible: st.AllVisiblePages,
		Reclaim:    st.ReclaimableBytes,
		DeadBytes:  st.DeadBytes,
		Longest:    st.LongestChain,
	}
	for _, ix := range st.Index {
		p.Index = append(p.Index, ix.Bytes)
		p.NaiveIndex = append(p.NaiveIndex, ix.NaiveBytes)
	}
	return p
}

const maxHistory = 240

func (d *Demo) recordPoint(key string, p GrowthPoint) {
	d.histMu.Lock()
	defer d.histMu.Unlock()
	h := append(d.history[key], p)
	if len(h) > maxHistory {
		h = h[len(h)-maxHistory:]
	}
	d.history[key] = h
}

// GrowthHistory returns the sampled timeline for a table key ("hot" or "cold").
func (d *Demo) GrowthHistory(key string) []GrowthPoint {
	d.histMu.Lock()
	defer d.histMu.Unlock()
	pts := d.history[key]
	out := make([]GrowthPoint, len(pts))
	copy(out, pts)
	return out
}

// Growth returns both tables' timelines plus the hot table's index names.
func (d *Demo) Growth() (map[string][]GrowthPoint, []string) {
	names := make([]string, 0, len(d.Hot.IndexDefs))
	for _, def := range d.Hot.IndexDefs {
		names = append(names, def.Name)
	}
	return map[string][]GrowthPoint{
		"hot":  d.GrowthHistory("hot"),
		"cold": d.GrowthHistory("cold"),
	}, names
}

// RecordCompaction records a compaction round performed by the demo or the
// scheduler. Rounds that freed nothing are ignored so the log stays meaningful.
func (d *Demo) RecordCompaction(key string, res store.CompactResult, source string) {
	if res.Reclaimed == 0 && res.Consolidated == 0 {
		return
	}
	rep := CompactionReport{At: time.Now(), Table: key, Result: res, Source: source}
	d.histMu.Lock()
	defer d.histMu.Unlock()
	h := append(d.compHist[key], rep)
	if len(h) > 200 {
		h = h[len(h)-200:]
	}
	d.compHist[key] = h
}

// CompactionHistory returns recorded compaction rounds for a table.
func (d *Demo) CompactionHistory(key string) []CompactionReport {
	d.histMu.Lock()
	defer d.histMu.Unlock()
	h := d.compHist[key]
	out := make([]CompactionReport, len(h))
	copy(out, h)
	return out
}

func (d *Demo) sampleLoop() {
	defer d.wg.Done()
	t := time.NewTicker(700 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
		}
		at := time.Now().UnixMilli()
		d.recordPoint("hot", pointOf(d.Hot, at))
		d.recordPoint("cold", pointOf(d.Cold, at))
	}
}

// sampleOnce records one initial point per table.
func (d *Demo) sampleOnce() {
	at := time.Now().UnixMilli()
	d.recordPoint("hot", pointOf(d.Hot, at))
	d.recordPoint("cold", pointOf(d.Cold, at))
}

// FillOption is one fill percentage's measured growth on a deterministic
// replica of the hot workload.
type FillOption struct {
	FillPercent    int   `json:"fillPercent"`
	ReservePercent int   `json:"reservePercent"`
	TableBytes     int64 `json:"tableBytes"`
	IndexBytes     int64 `json:"indexBytes"`
	NaiveTable     int64 `json:"naiveTableBytes"`
	NaiveIndex     int64 `json:"naiveIndexBytes"`
	PeakTable      int64 `json:"peakTableBytes"`
	CapacityBytes  int64 `json:"capacityBytes"`
	Pages          int   `json:"pages"`
	AllVisible     int   `json:"allVisible"`
	Mismatches     int   `json:"mismatches"`
}

// FillComparison runs the full acceptance scenario at several reserves and
// caches the result. Each run is an independent seeded simulation, so the
// numbers are reproducible and comparable; the live tables are untouched.
func (d *Demo) FillComparison() []FillOption {
	d.fillMu.Lock()
	defer d.fillMu.Unlock()
	if d.fillCache != nil {
		return d.fillCache
	}
	pcts := []int{40, 55, 70, 85}
	out := make([]FillOption, 0, len(pcts))
	for _, pct := range pcts {
		out = append(out, measureFill(pct))
	}
	d.fillCache = out
	return out
}

func measureFill(pct int) FillOption {
	sc := sim.DefaultScenario()
	sc.FillPercent = pct
	sc.CompactionEvery = 4000
	opt := store.DefaultOptions()
	opt.FillPercent = pct
	r := sim.Run(sc, opt, nil)
	var idx int64
	for _, ix := range r.FinalTable.Index {
		idx += ix.Bytes
	}
	return FillOption{
		FillPercent:    pct,
		ReservePercent: 100 - pct,
		TableBytes:     r.FinalTable.UsedBytes,
		IndexBytes:     idx,
		NaiveTable:     r.FinalTable.NaiveTableBytes,
		NaiveIndex:     r.NaiveIndexBytes,
		PeakTable:      r.FinalTable.PeakUsedBytes,
		CapacityBytes:  r.FinalTable.CapacityBytes,
		Pages:          r.FinalTable.Pages,
		AllVisible:     r.FinalTable.AllVisiblePages,
		Mismatches:     r.Mismatches,
	}
}

// FillSummary renders the comparison as compact text for logs.
func FillSummary(opts []FillOption) string {
	var b strings.Builder
	for _, o := range opts {
		fmt.Fprintf(&b, "fill=%d%% pages=%d capacity=%d table=%d index=%d peak=%d\n",
			o.FillPercent, o.Pages, o.CapacityBytes, o.TableBytes, o.IndexBytes, o.PeakTable)
	}
	return b.String()
}
