// Package sim drives a deterministic, seeded workload against the page engine
// and an independent full-history oracle, then verifies every query.
package sim

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"pagetable/internal/oracle"
	"pagetable/internal/store"
)

// Scenario controls the simulated month of bookings.
type Scenario struct {
	Seed              uint64
	Days              int
	Guesthouses       int
	RoomsPerGH        int
	UpdatesPerDay     int
	ReportReadsPerDay int
	LongReportEvery   int
	FillPercent       int
	CompactionEvery   int // update count between compaction rounds; 0 disables
}

// DefaultScenario mirrors the acceptance workload: a month of room-state
// churn, mostly status and price edits, with room-type edits mixed in, and
// long-running read-only reports.
func DefaultScenario() Scenario {
	return Scenario{
		Seed:              20261127,
		Days:              30,
		Guesthouses:       40,
		RoomsPerGH:        12,
		UpdatesPerDay:     500,
		ReportReadsPerDay: 200,
		LongReportEvery:   3,
		FillPercent:       70,
		CompactionEvery:   4000,
	}
}

// Query types used in cross-checking.
const (
	QueryScan      = "scan"
	QueryIndex     = "index"
	QueryPointRead = "point"
)

// Check is one recorded query outcome.
type Check struct {
	Kind     string
	At       uint64
	Rows     int
	Equal    bool
	Detail   string
	Latency  time.Duration
	Snapshot uint64
}

// Report is the final verification summary.
type Report struct {
	Scenario     Scenario
	Checks       int
	Mismatches   int
	MismatchList []string

	FinalTable     store.TableStats
	FinalRows      int
	OracleVersions int

	NaiveIndexBytes int64
	FinalIndexBytes int64

	// Growth snapshots over the run, for the growth chart.
	Timeline []TimelinePoint

	QueryLatency  []time.Duration
	UpdateLatency []time.Duration

	CompactionRounds int64
	LastReclaimed    int64

	// LongReportChecks counts verifications performed against a pinned
	// snapshot while the table continued to receive writes, and
	// LongReportWrites is how many writes happened while a report was open.
	LongReportChecks int
	LongReportWrites int64
	LongReportSpan   uint64

	Duration time.Duration
}

// TimelinePoint is one sampled point of the run.
type TimelinePoint struct {
	Rev         uint64
	TableBytes  int64
	NaiveTable  int64
	IndexBytes  []int64
	NaiveIndex  []int64
	AllVisible  int
	Pages       int
	Chains      int
	Reclaimable int64
}

type statuses string

var (
	roomStatuses = []string{"available", "booked", "cleaning", "maintenance"}
	roomTypes    = []string{"double", "suite", "twin", "family"}
)

func houseName(i int) string { return fmt.Sprintf("GH%03d", i) }

// BuildSchema is the demo schema shared by the simulator, the server and tests.
func BuildSchema() (store.Schema, []store.IndexDef) {
	schema := store.Schema{
		{Name: "guesthouse", Kind: store.KindString},
		{Name: "room_type", Kind: store.KindString},
		{Name: "status", Kind: store.KindString},
		{Name: "price", Kind: store.KindInt},
		{Name: "capacity", Kind: store.KindInt},
	}
	idx := []store.IndexDef{
		{Name: "by_guesthouse", Cols: []int{0}},
		{Name: "by_room_type", Cols: []int{1}},
		{Name: "by_status", Cols: []int{2}},
		{Name: "by_price", Cols: []int{3}},
	}
	return schema, idx
}

// Row builder kept consistent between engine and oracle.
func makeRow(schema store.Schema, pk int64, gh, rt, st string, price, capacity int64) store.Row {
	return store.Row{PK: pk, Cols: []store.Value{
		store.StrVal(gh), store.StrVal(rt), store.StrVal(st), store.IntVal(price), store.IntVal(capacity),
	}}
}

// Run executes the scenario and returns the report. The optional progress hook
// receives the latest timeline point so the web UI can stream it.
func Run(sc Scenario, opt store.Options, progress func(TimelinePoint)) Report {
	schema, idx := BuildSchema()
	opt.FillPercent = sc.FillPercent
	start := time.Now()
	rng := rand.New(rand.NewPCG(sc.Seed, sc.Seed*6364136223846793005))

	tb := store.NewTable("rooms", schema, idx, opt)
	orc := oracle.New(schema, idx)

	rep := Report{Scenario: sc}
	roomsPerGH := sc.RoomsPerGH
	totalRows := int64(sc.Guesthouses * roomsPerGH)

	typeFor := func(pk int64) string { return roomTypes[int(pk)%len(roomTypes)] }

	// Seed the table: one room per row, stable primary keys.
	for gh := 1; gh <= sc.Guesthouses; gh++ {
		for r := 1; r <= roomsPerGH; r++ {
			pk := int64((gh-1)*roomsPerGH + r)
			row := makeRow(schema, pk, houseName(gh), typeFor(pk), "available", int64(150+pk%350), int64(1+pk%4))
			if _, err := tb.Insert(row); err != nil {
				rep.MismatchList = append(rep.MismatchList, "seed insert: "+err.Error())
				break
			}
			orc.ApplyUpsert(row, tb.CurrentRevision())
		}
	}

	sample := func() TimelinePoint {
		st := tb.Stats()
		tp := TimelinePoint{
			Rev:         st.Revision,
			TableBytes:  st.UsedBytes,
			NaiveTable:  st.NaiveTableBytes,
			AllVisible:  st.AllVisiblePages,
			Pages:       st.Pages,
			Reclaimable: st.ReclaimableBytes,
		}
		for _, ix := range st.Index {
			tp.IndexBytes = append(tp.IndexBytes, ix.Bytes)
			tp.NaiveIndex = append(tp.NaiveIndex, ix.NaiveBytes)
		}
		if n := orc.VersionCount(); n > 0 {
			tp.Chains = n
		}
		rep.Timeline = append(rep.Timeline, tp)
		if progress != nil {
			progress(tp)
		}
		return tp
	}
	sample()

	// Long-running report: pin a snapshot, then read it repeatedly across many
	// later writes; it must keep answering with the pinned revision's values.
	var pinned *store.Reader

	checkScan := func(rev uint64) {
		got, err := tb.ScanRows(rev)
		if err != nil {
			rep.MismatchList = append(rep.MismatchList, fmt.Sprintf("scan rev %d: %v", rev, err))
			rep.Mismatches++
			return
		}
		want := orc.ScanRows(rev)
		rep.Checks++
		if len(got) != len(want) {
			rep.Mismatches++
			rep.MismatchList = append(rep.MismatchList,
				fmt.Sprintf("scan rev %d: %d rows, oracle %d", rev, len(got), len(want)))
			return
		}
		for i := range want {
			if !got[i].Equal(want[i]) {
				rep.Mismatches++
				rep.MismatchList = append(rep.MismatchList,
					fmt.Sprintf("scan rev %d row %d: %s != oracle %s", rev, i,
						oracle.FormatRow(schema, got[i]), oracle.FormatRow(schema, want[i])))
				return
			}
		}
	}

	checkIndex := func(idxNo int, key []store.Value, rev uint64) {
		got, err := tb.IndexEqual(idxNo, key, rev)
		t0 := time.Now()
		if err != nil {
			rep.MismatchList = append(rep.MismatchList, fmt.Sprintf("index %d rev %d: %v", idxNo, rev, err))
			rep.Mismatches++
			return
		}
		rep.QueryLatency = append(rep.QueryLatency, time.Since(t0))
		want := orc.IndexEqual(idxNo, key, rev)
		rep.Checks++
		if len(got) != len(want) {
			rep.Mismatches++
			rep.MismatchList = append(rep.MismatchList,
				fmt.Sprintf("index %s=%v rev %d: %d rows, oracle %d",
					idx[idxNo].Name, keyValueStrings(key), rev, len(got), len(want)))
			return
		}
		for i := range want {
			if !got[i].Equal(want[i]) {
				rep.Mismatches++
				rep.MismatchList = append(rep.MismatchList,
					fmt.Sprintf("index %s=%v rev %d row %s != oracle %s",
						idx[idxNo].Name, keyValueStrings(key), rev,
						oracle.FormatRow(schema, got[i]), oracle.FormatRow(schema, want[i])))
				return
			}
		}
	}

	checkPoint := func(pk int64, rev uint64) {
		got, ok, err := tb.Get(pk, rev)
		rep.Checks++
		if err != nil {
			rep.MismatchList = append(rep.MismatchList, fmt.Sprintf("point %d rev %d: %v", pk, rev, err))
			rep.Mismatches++
			return
		}
		want, wok := orc.Get(pk, rev)
		if ok != wok || (ok && !got.Equal(want)) {
			rep.Mismatches++
			rep.MismatchList = append(rep.MismatchList,
				fmt.Sprintf("point %d rev %d: engine(%v) %s oracle(%v) %s", pk, rev, ok,
					oracle.FormatRow(schema, got), wok, oracle.FormatRow(schema, want)))
		}
	}

	updatesSinceCompact := 0
	writeOne := func(day int) {
		pk := int64(rng.IntN(int(totalRows))) + 1
		cur, ok, err := tb.Get(pk, tb.CurrentRevision())
		if err != nil || !ok {
			return
		}
		row := cur.Clone()
		// Marketing mix: ~55% status change, ~30% price change, ~15% room type.
		switch r := rng.IntN(100); {
		case r < 55:
			row.Cols[2] = store.StrVal(roomStatuses[rng.IntN(len(roomStatuses))])
		case r < 85:
			delta := int64(rng.IntN(81) - 40)
			p := row.Cols[3].I + delta
			if p < 80 {
				p = 80
			}
			row.Cols[3] = store.IntVal(p)
		default:
			row.Cols[1] = store.StrVal(roomTypes[rng.IntN(len(roomTypes))])
		}
		t0 := time.Now()
		rev, err := tb.Update(row)
		rep.UpdateLatency = append(rep.UpdateLatency, time.Since(t0))
		if err != nil {
			rep.MismatchList = append(rep.MismatchList, "update: "+err.Error())
			return
		}
		orc.ApplyUpsert(row, rev)
		updatesSinceCompact++

		if sc.CompactionEvery > 0 && updatesSinceCompact >= sc.CompactionEvery {
			if progress != nil {
				// Streaming callbacks happen outside the engine lock.
			}
			t0 := time.Now()
			res := tb.CompactAll()
			_ = t0
			updatesSinceCompact = 0
			rep.CompactionRounds = tb.Stats().CompactionRounds
			rep.LastReclaimed = int64(res.Reclaimed)
		}
		_ = day
	}

	for day := 1; day <= sc.Days; day++ {
		// Long-running report opens its snapshot *before* the day's churn, so
		// it must keep answering with pre-day values while writes land.
		reportOpen := false
		if day%sc.LongReportEvery == 0 || day == 1 {
			if pinned != nil {
				pinned.Release()
				pinned = nil
			}
			pinned, _ = tb.PinCurrent()
			reportOpen = true
		}
		startRev := tb.CurrentRevision()
		for u := 0; u < sc.UpdatesPerDay; u++ {
			writeOne(day)
		}
		// Concurrent short reports on the current revision.
		for r := 0; r < sc.ReportReadsPerDay; r++ {
			rev := tb.CurrentRevision()
			switch rng.IntN(3) {
			case 0:
				checkPoint(int64(rng.IntN(int(totalRows)))+1, rev)
			case 1:
				idxNo := rng.IntN(len(idx))
				var key []store.Value
				switch idxNo {
				case 0:
					key = []store.Value{store.StrVal(houseName(rng.IntN(sc.Guesthouses) + 1))}
				case 1:
					key = []store.Value{store.StrVal(roomTypes[rng.IntN(len(roomTypes))])}
				case 2:
					key = []store.Value{store.StrVal(roomStatuses[rng.IntN(len(roomStatuses))])}
				default:
					key = []store.Value{store.IntVal(int64(rng.IntN(6)) + 1)}
				}
				checkIndex(idxNo, key, rev)
			default:
				checkScan(rev)
			}
		}
		if pinned != nil && reportOpen {
			checkScan(pinned.Rev)
			checkIndex(0, []store.Value{store.StrVal(houseName(1))}, pinned.Rev)
			checkIndex(2, []store.Value{store.StrVal("available")}, pinned.Rev)
			checkPoint(1, pinned.Rev)
			rep.LongReportChecks += 4
			rep.LongReportWrites += int64(tb.CurrentRevision() - startRev)
			if lag := tb.CurrentRevision() - pinned.Rev; lag > rep.LongReportSpan {
				rep.LongReportSpan = lag
			}
		}
		sample()
	}
	if pinned != nil {
		pinned.Release()
	}
	// Final compaction keeps the long-run size comparable to a tidy engine.
	tb.CompactAll()
	final := tb.Stats()
	rep.FinalTable = final
	rep.FinalRows = final.Rows
	rep.OracleVersions = orc.VersionCount()
	for _, ix := range final.Index {
		rep.NaiveIndexBytes += ix.NaiveBytes
		rep.FinalIndexBytes += ix.Bytes
	}
	rep.CompactionRounds = final.CompactionRounds
	rep.LastReclaimed = tb.Stats().LastReclaimed
	if rep.FinalRows != len(orc.ScanRows(tb.CurrentRevision())) {
		rep.Mismatches++
		rep.MismatchList = append(rep.MismatchList, "final row count differs from oracle")
	}
	rep.Duration = time.Since(start)
	rep.Timeline = append(rep.Timeline, sample())
	return rep
}

func keyValueStrings(k []store.Value) string {
	parts := make([]string, len(k))
	for i, v := range k {
		if v.S != "" {
			parts[i] = v.S
		} else {
			parts[i] = fmt.Sprintf("%d", v.I)
		}
	}
	return strings.Join(parts, ",")
}

// Summary renders the acceptance comparison in text form.
func (r Report) Summary() string {
	var b strings.Builder
	b.WriteString("=== acceptance run ===\n")
	fmt.Fprintf(&b, "seed=%d days=%d updates/day=%d queries/day=%d fill=%d%%\n",
		r.Scenario.Seed, r.Scenario.Days, r.Scenario.UpdatesPerDay, r.Scenario.ReportReadsPerDay, r.Scenario.FillPercent)
	fmt.Fprintf(&b, "checks=%d mismatches=%d\n", r.Checks, r.Mismatches)
	if len(r.MismatchList) > 0 {
		for _, m := range r.MismatchList {
			fmt.Fprintf(&b, "  MISMATCH %s\n", m)
		}
	}
	st := r.FinalTable
	fmt.Fprintf(&b, "rows=%d pages=%d revisions=%d\n", st.Rows, st.Pages, st.Revision)
	fmt.Fprintf(&b, "table used=%d capacity=%d (headroom=%d) reclaimable=%d\n",
		st.UsedBytes, st.CapacityBytes, st.HeadroomBytes, st.ReclaimableBytes)
	fmt.Fprintf(&b, "naive append-only table=%d  ->  page engine=%.2f%% of that\n",
		st.NaiveTableBytes, 100*float64(st.UsedBytes)/float64(st.NaiveTableBytes))
	for _, ix := range st.Index {
		fmt.Fprintf(&b, "index %-14s bytes=%8d naive=%8d (%.2f%%)\n",
			ix.Name, ix.Bytes, ix.NaiveBytes, 100*float64(ix.Bytes)/float64(ix.NaiveBytes))
	}
	fmt.Fprintf(&b, "index total bytes=%d naive=%d (%.2f%%)\n",
		r.FinalIndexBytes, r.NaiveIndexBytes, 100*float64(r.FinalIndexBytes)/float64(r.NaiveIndexBytes))
	fmt.Fprintf(&b, "all-visible pages=%d/%d, longest chain=%d, avg chain=%.2f, long chains=%d\n",
		st.AllVisiblePages, st.Pages, st.LongestChain, st.AverageChain, st.LongChains)
	fmt.Fprintf(&b, "compaction rounds=%d total reclaimed=%d\n", st.CompactionRounds, st.TotalReclaimed)
	fmt.Fprintf(&b, "long-running report: %d pinned checks while %d writes landed on newer revisions (snapshot lag reached %d revs)\n",
		r.LongReportChecks, r.LongReportWrites, r.LongReportSpan)

	sortedU := make([]time.Duration, len(r.UpdateLatency))
	copy(sortedU, r.UpdateLatency)
	sort.Slice(sortedU, func(i, j int) bool { return sortedU[i] < sortedU[j] })
	if len(sortedU) > 0 {
		fmt.Fprintf(&b, "update latency p50=%s p95=%s p99=%s max=%s\n",
			pct(sortedU, 50), pct(sortedU, 95), pct(sortedU, 99), sortedU[len(sortedU)-1])
	}
	fmt.Fprintf(&b, "duration=%s\n", r.Duration.Round(time.Millisecond))
	return b.String()
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := (p * len(sorted)) / 100
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}
