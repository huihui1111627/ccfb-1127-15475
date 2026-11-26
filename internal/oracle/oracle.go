package oracle

import (
	"fmt"
	"sort"
	"sync"

	"pagetable/internal/store"
)

// Oracle keeps every version of every row in memory, with no compaction and no
// shared physical layout. It is the independent reference implementation the
// page engine is checked against: a query is correct only when it agrees with
// the oracle line by line, for the same revision and the same predicate.
type Oracle struct {
	mu       sync.RWMutex
	schema   store.Schema
	indexes  []store.IndexDef
	versions map[int64][]version // oldest first
	rev      uint64
}

type version struct {
	rev uint64
	row store.Row
}

// New builds an empty oracle for the given schema.
func New(schema store.Schema, idx []store.IndexDef) *Oracle {
	return &Oracle{
		schema:   schema,
		indexes:  idx,
		versions: map[int64][]version{},
	}
}

// Revision returns the newest revision recorded.
func (o *Oracle) Revision() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.rev
}

// ApplyUpsert records a row image at rev. It mirrors table.Upsert exactly.
func (o *Oracle) ApplyUpsert(row store.Row, rev uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.versions[row.PK] = append(o.versions[row.PK], version{rev: rev, row: row.Clone()})
	if rev > o.rev {
		o.rev = rev
	}
}

// ApplyDelete records a tombstone. The simulator does not currently delete,
// but the oracle models it so future workloads stay comparable.
func (o *Oracle) ApplyDelete(pk int64, rev uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.versions[pk] = append(o.versions[pk], version{rev: rev})
	if rev > o.rev {
		o.rev = rev
	}
}

func (o *Oracle) snapshot(pk int64, rev uint64) (store.Row, bool) {
	vs := o.versions[pk]
	idx := sort.Search(len(vs), func(i int) bool { return vs[i].rev > rev }) - 1
	if idx < 0 {
		return store.Row{}, false
	}
	return vs[idx].row, true
}

func (o *Oracle) snapshotLocked(pk int64, rev uint64) (store.Row, bool) {
	vs := o.versions[pk]
	idx := sort.Search(len(vs), func(i int) bool { return vs[i].rev > rev }) - 1
	if idx < 0 {
		return store.Row{}, false
	}
	return vs[idx].row, true
}

// Get returns the row visible at rev.
func (o *Oracle) Get(pk int64, rev uint64) (store.Row, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.snapshotLocked(pk, rev)
}

// ScanRows returns every visible row at rev, sorted by primary key.
func (o *Oracle) ScanRows(rev uint64) []store.Row {
	o.mu.RLock()
	defer o.mu.RUnlock()
	out := make([]store.Row, 0, len(o.versions))
	for pk := range o.versions {
		if row, ok := o.snapshotLocked(pk, rev); ok && len(row.Cols) > 0 {
			out = append(out, row)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PK < out[j].PK })
	return out
}

// IndexEqual returns rows whose projected key equals key at rev.
func (o *Oracle) IndexEqual(idx int, key []store.Value, rev uint64) []store.Row {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if idx < 0 || idx >= len(o.indexes) {
		return nil
	}
	cols := o.indexes[idx].Cols
	var out []store.Row
	for pk := range o.versions {
		row, ok := o.snapshotLocked(pk, rev)
		if !ok || len(row.Cols) == 0 {
			continue
		}
		if equalProjection(row, cols, key) {
			out = append(out, row)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PK < out[j].PK })
	return out
}

// ChainLength is the number of versions the oracle holds for pk.
func (o *Oracle) ChainLength(pk int64) int {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return len(o.versions[pk])
}

// VersionCount is the total number of versions retained.
func (o *Oracle) VersionCount() int {
	o.mu.RLock()
	defer o.mu.RUnlock()
	n := 0
	for _, vs := range o.versions {
		n += len(vs)
	}
	return n
}

func equalProjection(row store.Row, cols []int, key []store.Value) bool {
	if len(cols) != len(key) {
		return false
	}
	for i, c := range cols {
		if row.Cols[c] != key[i] {
			return false
		}
	}
	return true
}

// FormatRow renders a row for diagnostics.
func FormatRow(schema store.Schema, row store.Row) string {
	s := fmt.Sprintf("%d", row.PK)
	for i, v := range row.Cols {
		if schema[i].Kind == store.KindInt {
			s += fmt.Sprintf("|%d", v.I)
		} else {
			s += "|" + v.S
		}
	}
	return s
}
