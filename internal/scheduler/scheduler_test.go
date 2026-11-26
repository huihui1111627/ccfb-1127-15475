package scheduler_test

import (
	"fmt"
	"testing"
	"time"

	"pagetable/internal/scheduler"
	"pagetable/internal/store"
)

var schema = store.Schema{
	{Name: "status", Kind: store.KindString},
	{Name: "price", Kind: store.KindInt},
}
var idx = []store.IndexDef{{Name: "by_status", Cols: []int{0}}}

func mk(t *testing.T, name string) *store.Table {
	t.Helper()
	opt := store.DefaultOptions()
	opt.PageSizeBytes = 4096
	opt.FillPercent = 60
	return store.NewTable(name, schema, idx, opt)
}

func row(pk int64, st string, price int64) store.Row {
	return store.Row{PK: pk, Cols: []store.Value{store.StrVal(st), store.IntVal(price)}}
}

func seed(t *testing.T, tb *store.Table, n int) {
	t.Helper()
	for i := int64(1); i <= int64(n); i++ {
		if _, err := tb.Insert(row(i, "available", 100)); err != nil {
			t.Fatal(err)
		}
	}
}

// Requirement 5: with a hot table and a cold table side by side, scheduler work
// goes to the hot one first.
func TestHotTableServicedFirst(t *testing.T) {
	hot := mk(t, "hot")
	cold := mk(t, "cold")
	seed(t, hot, 60)
	seed(t, cold, 60)

	// Churn the hot table; touch the cold one just a little.
	for n := 0; n < 3000; n++ {
		if _, err := hot.Update(row(int64(n%60)+1, "booked", 100)); err != nil {
			t.Fatal(err)
		}
	}
	for n := 0; n < 30; n++ {
		if _, err := cold.Update(row(int64(n%60)+1, "booked", 100)); err != nil {
			t.Fatal(err)
		}
	}
	hotBefore := hot.ReclaimableBytes()
	coldBefore := cold.ReclaimableBytes()
	if hotBefore == 0 || coldBefore == 0 {
		t.Fatalf("expected garbage in both tables: hot=%d cold=%d", hotBefore, coldBefore)
	}

	sch := scheduler.New(2, time.Hour)
	sch.Register(hot)
	sch.Register(cold)
	sch.LastTick() // one synchronous round

	hotAfter := hot.ReclaimableBytes()
	coldAfter := cold.ReclaimableBytes()
	hotReclaimed := hotBefore - hotAfter
	coldReclaimed := coldBefore - coldAfter

	if hotReclaimed <= 0 {
		t.Fatalf("hot table reclaimed nothing")
	}
	if coldReclaimed != 0 {
		t.Fatalf("cold table was serviced (%d bytes) before the hot table's backlog was cleared", coldReclaimed)
	}
	// A later round drains the cold table too, so it is not starved forever.
	for i := 0; i < 200 && cold.ReclaimableBytes() > 0; i++ {
		sch.LastTick()
	}
	if cold.ReclaimableBytes() > 0 {
		t.Fatalf("cold table never drained: %d bytes left", cold.ReclaimableBytes())
	}
	fmt.Printf("hot reclaimed=%d cold reclaimed after backlog=%d\n", hotReclaimed, coldBefore-cold.ReclaimableBytes())
}

func TestSchedulerStartStop(t *testing.T) {
	tb := mk(t, "t")
	seed(t, tb, 100)
	for n := 0; n < 2000; n++ {
		tb.Update(row(int64(n%100)+1, "booked", 100))
	}
	sch := scheduler.New(4, 5*time.Millisecond)
	sch.Register(tb)
	sch.Start()
	time.Sleep(60 * time.Millisecond)
	sch.Stop()
	if tb.Stats().CompactionRounds == 0 {
		t.Fatalf("scheduler did not compact")
	}
}
