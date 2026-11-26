// Package demo runs two tables side by side for the explorer: a hot
// reservations table (bookings change constantly) and a cold catalogue table
// (a reference list that barely changes). It exposes the state the web UI
// renders and drives the periodic long-running report.
package demo

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"pagetable/internal/metrics"
	"pagetable/internal/scheduler"
	"pagetable/internal/store"
)

// Tables returns the schema and indexes for the hot reservations table.
func HouseSchema() (store.Schema, []store.IndexDef) {
	return store.Schema{
			{Name: "guesthouse", Kind: store.KindString},
			{Name: "room_type", Kind: store.KindString},
			{Name: "status", Kind: store.KindString},
			{Name: "price", Kind: store.KindInt},
			{Name: "capacity", Kind: store.KindInt},
		}, []store.IndexDef{
			{Name: "by_guesthouse", Cols: []int{0}},
			{Name: "by_room_type", Cols: []int{1}},
			{Name: "by_status", Cols: []int{2}},
			{Name: "by_price", Cols: []int{3}},
		}
}

// CatalogSchema returns the schema and indexes for the cold table.
func CatalogSchema() (store.Schema, []store.IndexDef) {
	return store.Schema{
			{Name: "category", Kind: store.KindString},
			{Name: "label", Kind: store.KindString},
			{Name: "weight", Kind: store.KindInt},
		}, []store.IndexDef{
			{Name: "by_category", Cols: []int{0}},
		}
}

// Options controls the demo's size.
type Options struct {
	Seed        uint64
	Houses      int
	RoomsPerGH  int
	FillPercent int
	PageSize    int
}

// DefaultOptions returns a demo sized for an interactive browser.
func DefaultOptions() Options {
	return Options{Seed: 20261127, Houses: 40, RoomsPerGH: 12, FillPercent: 70, PageSize: 8192}
}

var (
	statuses = []string{"available", "booked", "cleaning", "maintenance", "held"}
	types    = []string{"double", "suite", "twin", "family", "dorm"}
)

// Demo is the live system state served to the UI.
type Demo struct {
	mu sync.RWMutex

	Hot  *store.Table
	Cold *store.Table
	sch  *scheduler.Scheduler
	opt  store.Options
	fill int

	HotLatency  *metrics.Histogram
	ColdLatency *metrics.Histogram

	reportActive atomic.Bool
	reportRev    atomic.Uint64
	reportReads  atomic.Int64
	reportPages  atomic.Int64
	reportRows   atomic.Int64

	writes atomic.Int64
	start  time.Time

	histMu   sync.Mutex
	history  map[string][]GrowthPoint
	compHist map[string][]CompactionReport

	fillMu    sync.Mutex
	fillCache []FillOption

	stop chan struct{}
	done chan struct{}
	wg   sync.WaitGroup

	houses     int
	roomsPerGH int
}

// New builds a seeded demo and fills both tables.
func New(o Options) *Demo {
	hs, hidx := HouseSchema()
	cs, cidx := CatalogSchema()
	opt := store.DefaultOptions()
	if o.PageSize > 0 {
		opt.PageSizeBytes = o.PageSize
	}
	if o.FillPercent > 0 {
		opt.FillPercent = o.FillPercent
	}
	if o.Seed == 0 {
		o.Seed = 20261127
	}
	if o.Houses <= 0 {
		o.Houses = 40
	}
	if o.RoomsPerGH <= 0 {
		o.RoomsPerGH = 12
	}
	d := &Demo{
		Hot:         store.NewTable("reservations", hs, hidx, opt),
		Cold:        store.NewTable("catalog", cs, cidx, opt),
		opt:         opt,
		HotLatency:  metrics.New(8192),
		ColdLatency: metrics.New(2048),
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
		history:     map[string][]GrowthPoint{},
		compHist:    map[string][]CompactionReport{},
		houses:      o.Houses,
		roomsPerGH:  o.RoomsPerGH,
		start:       time.Now(),
		fill:        opt.FillPercent,
	}
	rng := rand.New(rand.NewPCG(o.Seed, o.Seed+1))
	for gh := 1; gh <= d.houses; gh++ {
		for r := 1; r <= d.roomsPerGH; r++ {
			pk := int64((gh-1)*d.roomsPerGH + r)
			if _, err := d.Hot.Insert(store.Row{PK: pk, Cols: []store.Value{
				store.StrVal(fmt.Sprintf("GH%03d", gh)),
				store.StrVal(types[pk%int64(len(types))]),
				store.StrVal("available"),
				store.IntVal(int64(120 + rng.IntN(400))),
				store.IntVal(int64(1 + pk%4)),
			}}); err != nil {
				panic(err)
			}
		}
	}
	cats := []string{"bedding", "lighting", "bath", "kitchen", "outdoor", "safety"}
	for i := 1; i <= 400; i++ {
		if _, err := d.Cold.Insert(store.Row{PK: int64(i), Cols: []store.Value{
			store.StrVal(cats[i%len(cats)]),
			store.StrVal(fmt.Sprintf("item-%03d", i)),
			store.IntVal(int64(1 + i%9)),
		}}); err != nil {
			panic(err)
		}
	}
	d.sch = scheduler.New(4, 40*time.Millisecond)
	d.sch.SetSink(func(tb *store.Table, res store.CompactResult) {
		key := "hot"
		if tb == d.Cold {
			key = "cold"
		}
		d.RecordCompaction(key, res, "scheduler")
	})
	d.sch.Register(d.Hot)
	d.sch.Register(d.Cold)
	d.sampleOnce()
	return d
}

// Start launches the write load, the long report and the scheduler.
func (d *Demo) Start() {
	d.sch.Start()
	d.wg.Add(3)
	go d.writeLoop()
	go d.reportLoop()
	go d.sampleLoop()
}

// Stop halts all goroutines.
func (d *Demo) Stop() {
	select {
	case <-d.stop:
		return
	default:
		close(d.stop)
	}
	d.sch.Stop()
	d.wg.Wait()
}

// FillPercent reports the current page reserve.
func (d *Demo) FillPercent() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.fill
}

// Uptime returns how long the demo has been running.
func (d *Demo) Uptime() time.Duration { return time.Since(d.start) }

// Writes returns the number of applied updates.
func (d *Demo) Writes() int64 { return d.writes.Load() }

func (d *Demo) writeLoop() {
	defer d.wg.Done()
	rng := rand.New(rand.NewPCG(7, 11))
	t := time.NewTicker(8 * time.Millisecond)
	defer t.Stop()
	n := 0
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
		}
		n++
		for u := 0; u < 12; u++ {
			pk := int64(rng.IntN(d.houses*d.roomsPerGH)) + 1
			row, ok := d.Hot.Head(pk)
			if !ok {
				continue
			}
			r := row.Clone()
			// Booking mix: 55% status, 30% price, 15% room type.
			switch k := rng.IntN(100); {
			case k < 55:
				r.Cols[2] = store.StrVal(statuses[rng.IntN(len(statuses))])
			case k < 85:
				p := r.Cols[3].I + int64(rng.IntN(61)-30)
				if p < 80 {
					p = 80
				}
				r.Cols[3] = store.IntVal(p)
			default:
				r.Cols[1] = store.StrVal(types[rng.IntN(len(types))])
			}
			start := time.Now()
			if _, err := d.Hot.Update(r); err == nil {
				d.writes.Add(1)
			}
			d.HotLatency.Observe(time.Since(start))
		}
		if n%37 == 0 {
			pk := int64(rng.IntN(400)) + 1
			if row, ok := d.Cold.Head(pk); ok {
				r := row.Clone()
				r.Cols[2] = store.IntVal(int64(1 + (int(r.Cols[2].I)+1)%9))
				start := time.Now()
				d.Cold.Update(r)
				d.ColdLatency.Observe(time.Since(start))
			}
		}
	}
}

// reportLoop keeps a long-running read-only report pinned to an old snapshot
// and re-reads it while writes continue, like the acceptance workload's
// reporting job.
func (d *Demo) reportLoop() {
	defer d.wg.Done()
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
		}
		rd, rev := d.Hot.PinCurrent()
		d.reportActive.Store(true)
		d.reportRev.Store(rev)
		d.reportReads.Store(0)
		for page := 0; page < 5; page++ {
			select {
			case <-d.stop:
				rd.Release()
				d.reportActive.Store(false)
				return
			default:
			}
			var rows int
			_ = d.Hot.Scan(rev, func(store.Row) bool {
				rows++
				return true
			})
			d.reportRows.Store(int64(rows))
			d.reportPages.Store(int64(page + 1))
			d.reportReads.Add(1)
			time.Sleep(200 * time.Millisecond)
		}
		rd.Release()
		d.reportActive.Store(false)
	}
}

// ReportState is a snapshot of the long-running report.
type ReportState struct {
	Active bool   `json:"active"`
	Rev    uint64 `json:"rev"`
	Reads  int64  `json:"reads"`
	Pages  int64  `json:"pages"`
	Rows   int64  `json:"rows"`
}

// Report returns the current long-report state.
func (d *Demo) Report() ReportState {
	return ReportState{
		Active: d.reportActive.Load(),
		Rev:    d.reportRev.Load(),
		Reads:  d.reportReads.Load(),
		Pages:  d.reportPages.Load(),
		Rows:   d.reportRows.Load(),
	}
}

// SetFillPercent reconfigures the page reserve live, so the UI can show the
// same workload under a different reserve. Existing pages adopt the new target
// immediately; new versions simply keep their page when they fit it.
func (d *Demo) SetFillPercent(pct int) {
	d.mu.Lock()
	d.fill = pct
	d.mu.Unlock()
	d.Hot.SetFillPercent(pct)
	d.Cold.SetFillPercent(pct)
	// The fill comparison is an independent projection at fixed reserves, so a
	// live reserve change must not invalidate it.
}
