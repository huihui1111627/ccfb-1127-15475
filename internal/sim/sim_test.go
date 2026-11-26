package sim_test

import (
	"strings"
	"testing"

	"pagetable/internal/sim"
	"pagetable/internal/store"
)

// TestAcceptanceMonth runs the fixed-seed simulated month and requires the page
// engine to agree with the full-history oracle on every query, while reporting
// the final table and index sizes against the append-only baseline.
func TestAcceptanceMonth(t *testing.T) {
	sc := sim.DefaultScenario()
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 4096
	rep := sim.Run(sc, opt, nil)
	t.Log(rep.Summary())

	if rep.Checks == 0 {
		t.Fatalf("no queries were checked")
	}
	if rep.Mismatches > 0 {
		t.Fatalf("%d mismatches, first: %s", rep.Mismatches, strings.Join(rep.MismatchList[:min(3, len(rep.MismatchList))], "; "))
	}
	st := rep.FinalTable
	if st.Rows != sc.Guesthouses*sc.RoomsPerGH {
		t.Fatalf("final rows=%d want %d", st.Rows, sc.Guesthouses*sc.RoomsPerGH)
	}
	// The page engine must be dramatically smaller than always-appending.
	if st.UsedBytes*10 > st.NaiveTableBytes {
		t.Fatalf("table bytes %d not much below naive %d", st.UsedBytes, st.NaiveTableBytes)
	}
	for _, ix := range st.Index {
		if ix.Bytes*10 > ix.NaiveBytes {
			t.Fatalf("index %s bytes %d not much below naive %d", ix.Name, ix.Bytes, ix.NaiveBytes)
		}
	}
	if st.AllVisiblePages != st.Pages {
		t.Fatalf("after final compaction all pages should be all-visible: %d/%d", st.AllVisiblePages, st.Pages)
	}
	if st.ReclaimableBytes != 0 {
		t.Fatalf("after final compaction reclaimable=%d, want 0", st.ReclaimableBytes)
	}
}

// The same seed must produce the same outcome, so the acceptance run is
// reproducible.
func TestDeterministic(t *testing.T) {
	sc := sim.DefaultScenario()
	sc.Days = 5
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 2048
	a := sim.Run(sc, opt, nil)
	b := sim.Run(sc, opt, nil)
	if a.Checks != b.Checks || a.Mismatches != b.Mismatches {
		t.Fatalf("non-deterministic: %d/%d vs %d/%d", a.Checks, a.Mismatches, b.Checks, b.Mismatches)
	}
	if a.FinalTable.UsedBytes != b.FinalTable.UsedBytes || a.FinalTable.Revision != b.FinalTable.Revision {
		t.Fatalf("non-deterministic final state: %+v vs %+v", a.FinalTable, b.FinalTable)
	}
	for i := range a.FinalTable.Index {
		if a.FinalTable.Index[i].Bytes != b.FinalTable.Index[i].Bytes {
			t.Fatalf("index %d differs", i)
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
