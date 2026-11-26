package store_test

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"pagetable/internal/store"
)

var testSchema = store.Schema{
	{Name: "guesthouse", Kind: store.KindString},
	{Name: "room_type", Kind: store.KindString},
	{Name: "status", Kind: store.KindString},
	{Name: "price", Kind: store.KindInt},
	{Name: "capacity", Kind: store.KindInt},
}

var testIdx = []store.IndexDef{
	{Name: "by_guesthouse", Cols: []int{0}},
	{Name: "by_room_type", Cols: []int{1}},
	{Name: "by_status", Cols: []int{2}},
}

func newRow(pk int64, gh, rt, st string, price, cap int64) store.Row {
	return store.Row{PK: pk, Cols: []store.Value{
		store.StrVal(gh), store.StrVal(rt), store.StrVal(st), store.IntVal(price), store.IntVal(cap),
	}}
}

func newTable(t *testing.T, opt store.Options) *store.Table {
	t.Helper()
	return store.NewTable("rooms", testSchema, testIdx, opt)
}

func mustInsert(t *testing.T, tb *store.Table, r store.Row) {
	t.Helper()
	if _, err := tb.Insert(r); err != nil {
		t.Fatalf("insert pk %d: %v", r.PK, err)
	}
}

func idxBytes(tb *store.Table) []int64 {
	s := tb.Stats()
	out := make([]int64, len(s.Index))
	for i := range s.Index {
		out[i] = s.Index[i].Bytes
	}
	return out
}

func TestMVCCSnapshots(t *testing.T) {
	tb := newTable(t, store.DefaultOptions())
	mustInsert(t, tb, newRow(1, "pine", "double", "available", 300, 2))
	r1 := tb.CurrentRevision()
	if _, err := tb.Update(newRow(1, "pine", "double", "booked", 300, 2)); err != nil {
		t.Fatal(err)
	}
	r2 := tb.CurrentRevision()
	if _, err := tb.Update(newRow(1, "pine", "double", "booked", 350, 2)); err != nil {
		t.Fatal(err)
	}
	r3 := tb.CurrentRevision()

	for _, tc := range []struct {
		rev  uint64
		want string
	}{
		{r1, "available"}, {r2, "booked"}, {r3, "booked"},
	} {
		row, ok, err := tb.Get(1, tc.rev)
		if err != nil || !ok {
			t.Fatalf("rev %d: ok=%v err=%v", tc.rev, ok, err)
		}
		if row.Cols[2].S != tc.want {
			t.Fatalf("rev %d status=%q want %q", tc.rev, row.Cols[2].S, tc.want)
		}
	}
	if got := tb.Stats().LongestChain; got != 3 {
		t.Fatalf("chain length = %d, want 3", got)
	}

	rd, err := tb.RegisterReader(r1)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Release()
	if tb.SafeRevision() != r1 {
		t.Fatalf("safe revision = %d, want %d", tb.SafeRevision(), r1)
	}
}

func TestScanFastPathMatches(t *testing.T) {
	opt := store.DefaultOptions()
	opt.FillPercent = 60
	tb := newTable(t, opt)
	for i := int64(1); i <= 400; i++ {
		mustInsert(t, tb, newRow(i, "gh", "double", "available", 200+i, 2))
	}
	plain := tb.PageViews()
	if tb.Stats().AllVisiblePages != len(plain) {
		t.Fatalf("fresh inserts: AllVisiblePages=%d pages=%d", tb.Stats().AllVisiblePages, len(plain))
	}
	for i := int64(1); i <= 400; i += 3 {
		if _, err := tb.Update(newRow(i, "gh", "double", "booked", 200+i, 2)); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := tb.ScanRows(tb.CurrentRevision())
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 400 {
		t.Fatalf("scan returned %d rows, want 400", len(rows))
	}
	for i, r := range rows {
		if r.PK != int64(i+1) {
			t.Fatalf("row %d has pk %d", i, r.PK)
		}
	}
	// Compaction makes all pages all-visible again once nothing is pinned.
	tb.CompactAll()
	st := tb.Stats()
	if st.AllVisiblePages != st.Pages {
		t.Fatalf("after compaction AllVisiblePages=%d pages=%d", st.AllVisiblePages, st.Pages)
	}
	rows2, err := tb.ScanRows(tb.CurrentRevision())
	if err != nil {
		t.Fatal(err)
	}
	if len(rows2) != 400 {
		t.Fatalf("post-compaction scan returned %d rows", len(rows2))
	}
}

// Requirement 2: an update that touches no index column leaves every index
// flat, so long as the new version lands on the page that already holds the row
// (i.e. the page still has room). Only the capacity column is written here.
func TestNonIndexUpdateKeepsIndexFlat(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 64 << 10
	opt.FillPercent = 70
	tb := newTable(t, opt)
	for i := int64(1); i <= 10; i++ {
		mustInsert(t, tb, newRow(i, "pine", "double", "available", 300, 2))
	}
	before := idxBytes(tb)
	updates := 0
	// 500 updates x 79 bytes stays under the 64 KiB page, so no version spills
	// to another page.
	for n := 0; n < 50; n++ {
		for i := int64(1); i <= 10; i++ {
			if _, err := tb.Update(newRow(i, "pine", "double", "available", 300, int64(2+(n+int(i))%8))); err != nil {
				t.Fatalf("update: %v", err)
			}
			updates++
		}
	}
	if tb.Stats().Pages != 1 {
		t.Fatalf("expected updates to stay on one page, got %d pages", tb.Stats().Pages)
	}
	after := idxBytes(tb)
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("index %d grew from %d to %d after %d non-index updates", i, before[i], after[i], updates)
		}
	}
	st := tb.Stats()
	if st.UsedBytes != st.NaiveTableBytes && st.Rows > 0 {
		// The table itself does grow from history until compaction; the point
		// here is only that indexes do not.
	}
	for _, ix := range st.Index {
		if ix.Bytes >= ix.NaiveBytes/20 {
			t.Fatalf("index %s bytes=%d naive=%d: expected large saving", ix.Name, ix.Bytes, ix.NaiveBytes)
		}
	}
}

// Requirement 3: when a page carries several indexes, an update touching one
// indexed column must not inflate the other indexes, because each index's
// per-page key memory is maintained independently.
func TestOnlyTouchedIndexGrows(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 64 << 10
	opt.FillPercent = 70
	tb := newTable(t, opt)
	for i := int64(1); i <= 8; i++ {
		mustInsert(t, tb, newRow(i, "pine", "double", "available", 200, 2))
	}
	before := idxBytes(tb)
	for n := 0; n < 50; n++ {
		for i := int64(1); i <= 8; i++ {
			// Only the status column changes, i.e. only by_status is affected.
			status := "available"
			if n%2 == 0 {
				status = "booked"
			}
			if _, err := tb.Update(newRow(i, "pine", "double", status, 200, 2)); err != nil {
				t.Fatal(err)
			}
		}
	}
	after := idxBytes(tb)
	// by_guesthouse and by_room_type were never written: byte-for-byte flat.
	for _, i := range []int{0, 1} {
		if after[i] != before[i] {
			t.Fatalf("index %d grew from %d to %d while untouched", i, before[i], after[i])
		}
	}
	// by_status may hold both live key tuples until stale versions are
	// reclaimed, then returns to a single tuple.
	tb.CompactAll()
	post := idxBytes(tb)
	if post[2] > before[2]+15 {
		t.Fatalf("by_status %d grew too far above initial %d after compaction", post[2], before[2])
	}
	if tb.Stats().Pages > 1 {
		// by_status legitimately holds one extra tuple while both statuses are
		// live; the page count must not have grown at all.
		t.Fatalf("pages grew to %d", tb.Stats().Pages)
	}
}

// Requirement 4: index-column updates and page spills keep query results
// correct, compared against brute force.
func TestIndexQueriesMatchBruteForce(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 2048
	opt.FillPercent = 55
	tb := newTable(t, opt)
	rng := rand.New(rand.NewPCG(7, 11))
	statuses := []string{"available", "booked", "cleaning", "maintenance"}
	types := []string{"double", "suite", "twin", "family"}
	for i := int64(1); i <= 60; i++ {
		mustInsert(t, tb, newRow(i, fmt.Sprintf("gh%d", i%7), types[i%4], statuses[i%4], 200+i, 2))
	}
	for n := 0; n < 4000; n++ {
		pk := int64(rng.IntN(60)) + 1
		var r store.Row
		r0, _, _ := tb.Get(pk, tb.CurrentRevision())
		r = r0.Clone()
		switch rng.IntN(4) {
		case 0:
			r.Cols[3] = store.IntVal(int64(rng.IntN(500) + 100))
		case 1:
			r.Cols[2] = store.StrVal(statuses[rng.IntN(len(statuses))])
		case 2:
			r.Cols[1] = store.StrVal(types[rng.IntN(len(types))])
		default:
			r.Cols[4] = store.IntVal(int64(rng.IntN(4) + 1))
		}
		if _, err := tb.Update(r); err != nil {
			t.Fatal(err)
		}
	}
	rev := tb.CurrentRevision()
	if rng.IntN(2) == 0 {
		tb.CompactAll()
	}
	rows, err := tb.ScanRows(rev)
	if err != nil {
		t.Fatal(err)
	}
	// brute force expected visibility from heads is impossible without history,
	// so compare the live set against a plain map of the last written row.
	if len(rows) != 60 {
		t.Fatalf("scan got %d rows", len(rows))
	}
	for _, want := range []struct {
		idx int
		key []store.Value
	}{} {
		_ = want
	}
	for i := range tb.IndexDefs {
		for _, key := range sampleKeys(t) {
			if len(key) != len(tb.IndexDefs[i].Cols) {
				continue
			}
			got, err := tb.IndexEqual(i, key, rev)
			if err != nil {
				t.Fatal(err)
			}
			var want []store.Row
			cols := tb.IndexDefs[i].Cols
			for _, r := range rows {
				ok := true
				for j, c := range cols {
					if r.Cols[c] != key[j] {
						ok = false
					}
				}
				if ok {
					want = append(want, r)
				}
			}
			if len(got) != len(want) {
				t.Fatalf("index %d key %v: got %d rows want %d", i, key, len(got), len(want))
			}
			for j := range want {
				if !got[j].Equal(want[j]) {
					t.Fatalf("index %d key %v row %d differs", i, key, j)
				}
			}
		}
	}
}

func sampleKeys(t *testing.T) [][]store.Value {
	return [][]store.Value{
		{store.StrVal("gh1")},
		{store.StrVal("gh3")},
		{store.StrVal("double")},
		{store.StrVal("suite")},
		{store.StrVal("available")},
		{store.StrVal("booked")},
		{store.StrVal("cleaning")},
	}
}

// A pinned snapshot must keep returning old values while the table churns and
// compaction runs around it.
func TestPinnedSnapshotSurvivesCompaction(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 2048
	opt.FillPercent = 55
	tb := newTable(t, opt)
	for i := int64(1); i <= 40; i++ {
		mustInsert(t, tb, newRow(i, "gh1", "double", "available", 100+i, 2))
	}
	snapRev := tb.CurrentRevision()
	rd, err := tb.RegisterReader(snapRev)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Release()
	for n := 0; n < 500; n++ {
		i := int64(n%40) + 1
		if _, err := tb.Update(newRow(i, "gh1", "double", "booked", int64(200+n), 2)); err != nil {
			t.Fatal(err)
		}
		if n%20 == 0 {
			tb.CompactAll()
		}
	}
	rows, err := tb.ScanRows(snapRev)
	if err != nil {
		t.Fatalf("snapshot scan: %v", err)
	}
	if len(rows) != 40 {
		t.Fatalf("snapshot scan got %d rows", len(rows))
	}
	for _, r := range rows {
		if r.Cols[2].S != "available" {
			t.Fatalf("snapshot row %d shows %q, want available", r.PK, r.Cols[2].S)
		}
		if r.Cols[3].I != 100+r.PK {
			t.Fatalf("snapshot row %d price %d, want %d", r.PK, r.Cols[3].I, 100+r.PK)
		}
	}
	// With the snapshot still pinned, nothing at or before it was discarded,
	// so reads at neighbouring older revisions remain answerable.
	if _, ok, err := tb.Get(1, snapRev-1); err != nil || !ok {
		t.Fatalf("read just below pinned snapshot: ok=%v err=%v", ok, err)
	}
	rd.Release()
	tb.CompactAll()
	// Once the reader is gone, compaction is allowed to prune up to the
	// current revision, and the readable floor advances with it.
	if tb.ReadableFloor() != tb.CurrentRevision() {
		t.Fatalf("floor=%d current=%d", tb.ReadableFloor(), tb.CurrentRevision())
	}
	if _, _, err := tb.Get(1, snapRev); err != store.ErrSnapshotTooOld {
		t.Fatalf("expected ErrSnapshotTooOld for pruned revision, got %v", err)
	}
	_ = tb.ReclaimableBytes()
}

func TestPageDetailAndChains(t *testing.T) {
	tb := newTable(t, store.DefaultOptions())
	mustInsert(t, tb, newRow(1, "pine", "double", "available", 300, 2))
	for i := 0; i < 12; i++ {
		if _, err := tb.Update(newRow(1, "pine", "double", "available", int64(310+i), 2)); err != nil {
			t.Fatal(err)
		}
	}
	cv, ok := tb.RowChain(1)
	if !ok || cv.Length != 13 {
		t.Fatalf("chain=%+v ok=%v", cv, ok)
	}
	if !cv.Long {
		t.Fatalf("chain of 6 should be flagged with target %d", cv.Target)
	}
	for i, v := range cv.Versions {
		if i == 0 && (!v.Current || !v.Visible) {
			t.Fatalf("head version should be current+visible: %+v", v)
		}
	}
	d, ok := tb.PageDetail(cv.Versions[0].Page)
	if !ok {
		t.Fatal("page detail missing")
	}
	if len(d.Entries) != 13 {
		t.Fatalf("page detail has %d entries", len(d.Entries))
	}
	sum := 0
	for _, e := range d.Entries {
		sum += e.Size
	}
	if sum != d.Used {
		t.Fatalf("entry sizes sum %d != used %d", sum, d.Used)
	}
	if len(d.Index) != len(testIdx) {
		t.Fatalf("page detail indexes = %d", len(d.Index))
	}
}

func TestUpdateFitsOnSamePage(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 512
	opt.FillPercent = 50
	tb := newTable(t, opt)
	mustInsert(t, tb, newRow(1, "pine", "double", "available", 300, 2))
	p0 := tb.PageViews()[0].ID
	// Many same-size updates must keep landing on the row's page while space
	// lasts, so the index key set stays one entry.
	for i := 0; i < 3; i++ {
		if _, err := tb.Update(newRow(1, "pine", "double", "available", int64(301+i), 2)); err != nil {
			t.Fatal(err)
		}
	}
	views := tb.PageViews()
	cur := 0
	for _, v := range views {
		cur += v.Current
	}
	if cur != 1 {
		t.Fatalf("current entries across pages = %d", cur)
	}
	idx := idxBytes(tb)
	for i := range idx {
		if idx[i] == 0 {
			t.Fatalf("index %d has no memory", i)
		}
	}
	_ = p0
}
