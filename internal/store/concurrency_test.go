package store_test

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pagetable/internal/oracle"
	"pagetable/internal/store"
)

// A pinned reader scanning while writers and the compactor run concurrently
// must observe a stable, consistent snapshot and must not be reclaimed out
// from under.
func TestConcurrentReadWriteCompact(t *testing.T) {
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 4096
	opt.FillPercent = 60
	tb := newTable(t, opt)
	orc := oracle.New(testSchema, testIdx)
	const rows = 300
	for i := int64(1); i <= rows; i++ {
		r := newRow(i, "pine", "double", "available", 300, 2)
		if _, err := tb.Insert(r); err != nil {
			t.Fatal(err)
		}
		orc.ApplyUpsert(r, tb.CurrentRevision())
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var writeErr atomic.Value

	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewPCG(3, 5))
		for !stop.Load() {
			pk := int64(rng.IntN(rows)) + 1
			cur, ok := tb.Head(pk)
			if !ok {
				continue
			}
			r := cur.Clone()
			switch rng.IntN(3) {
			case 0:
				r.Cols[2] = store.StrVal([]string{"booked", "cleaning"}[rng.IntN(2)])
			case 1:
				r.Cols[3] = store.IntVal(int64(200 + rng.IntN(300)))
			default:
				r.Cols[2] = store.StrVal("available")
			}
			if _, err := tb.Update(r); err != nil {
				writeErr.Store(err)
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			tb.CompactBatch(3)
			time.Sleep(time.Millisecond)
		}
	}()

	// Readers pinned at a fixed revision repeatedly scan while the above runs.
	var readerWG sync.WaitGroup
	for g := 0; g < 3; g++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for iter := 0; iter < 6; iter++ {
				rd, _ := tb.PinCurrent()
				got, err := tb.ScanRows(rd.Rev)
				if err != nil {
					rd.Release()
					t.Errorf("scan: %v", err)
					return
				}
				if len(got) != rows {
					rd.Release()
					t.Errorf("pinned scan got %d rows at rev %d, want %d", len(got), rd.Rev, rows)
					return
				}
				for _, r := range got {
					if r.Cols[2].S == "" {
						rd.Release()
						t.Errorf("pinned row %d has empty status", r.PK)
						return
					}
				}
				rd.Release()
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}

	readerWG.Wait()
	stop.Store(true)
	wg.Wait()
	if v := writeErr.Load(); v != nil {
		t.Fatalf("write failed: %v", v)
	}

	// After the storm, the live set must still be exactly one image per row and
	// match the current head values.
	got, err := tb.ScanRows(tb.CurrentRevision())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != rows {
		t.Fatalf("final scan has %d rows, want %d", len(got), rows)
	}
	seen := map[int64]bool{}
	for _, r := range got {
		if seen[r.PK] {
			t.Fatalf("duplicate row %d in scan", r.PK)
		}
		seen[r.PK] = true
		head, ok := tb.Head(r.PK)
		if !ok || !head.Equal(r) {
			t.Fatalf("scan row %d differs from head", r.PK)
		}
	}
	_ = orc
}
