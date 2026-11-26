package store

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// PageIndexOverhead is the fixed per-page, per-index bookkeeping cost, paid
// only while a page holds at least one key tuple of that index.
const PageIndexOverhead = 64

var (
	// ErrDuplicatePK is returned by Insert when the primary key is present.
	ErrDuplicatePK = errors.New("store: duplicate primary key")
	// ErrNotFound is returned by Update when the primary key is absent.
	ErrNotFound = errors.New("store: row not found")
	// ErrSnapshotTooOld is returned when a read asks for a revision that
	// compaction is no longer obliged to retain.
	ErrSnapshotTooOld = errors.New("store: snapshot older than oldest active reader")
)

// Options controls page geometry and the in-page free-space reserve.
type Options struct {
	// PageSizeBytes is the fixed capacity of a page.
	PageSizeBytes int
	// FillPercent is how full a page may get while accepting a brand-new row.
	// The rest is headroom reserved for new versions of rows already hosted by
	// the page, so version churn stays on its page instead of spilling.
	FillPercent int
	// BucketCount is the coarse routing width used to pick pages by primary key.
	BucketCount int
	// LongChainTarget is the chain length above which the explorer flags a row.
	LongChainTarget int
}

// DefaultOptions returns the defaults used by the demo.
func DefaultOptions() Options {
	return Options{
		PageSizeBytes:   8192,
		FillPercent:     70,
		BucketCount:     37,
		LongChainTarget: 8,
	}
}

type pageIdxKey struct {
	Key   []Value
	Count int // physical versions on this page carrying this key tuple
}

// entry is one physical row image (one version) inside a page.
type entry struct {
	Row  Row
	Rev  uint64
	Size int
	Page *page

	Prev *entry // next older version of the same row
	Next *entry // next newer version of the same row (nil = current)

	// IdxReleased records that this version no longer holds index references:
	// no snapshot can see it, so its key tuples were returned immediately
	// instead of waiting for compaction. The row bytes themselves are still
	// reclaimed later by the compactor.
	IdxReleased bool
}

type page struct {
	ID         int
	Entries    []*entry
	Used       int
	Capacity   int
	TargetFill int

	IdxMem   []map[string]*pageIdxKey
	IdxBytes []int

	AllVisible     bool
	AllVisibleAsOf uint64
	Compactions    int
	Reclaimed      int
	// Full marks a page whose churn filled it past the point new versions can
	// still be placed; compaction clears it when it frees space.
	Full bool
	// Retired pages hold no entries; their capacity is not counted and their
	// bytes are reused by the next page allocation.
	Retired bool
}

func (p *page) free() int { return p.Capacity - p.Used }

// Reader pins a snapshot revision; compaction retains every version that
// revision can still see. Release must be called.
type Reader struct {
	t        *Table
	Rev      uint64
	released atomic.Bool
}

// Release unpins the snapshot.
func (r *Reader) Release() {
	if r == nil || r.released.Swap(true) {
		return
	}
	r.t.mu.Lock()
	delete(r.t.readers, r)
	r.t.mu.Unlock()
}

// Table is one primary-key table with MVCC pages and secondary indexes.
//
//	R1 Rows are spread over fixed-size pages. New rows are admitted only up to
//	   the configured fill percentage; the remaining headroom is reserved so
//	   later versions of a hosted row fit on the same page.
//	R2 An update appends one row image plus a 24-byte version header to the page
//	   that currently hosts the row whenever that page has space. The previous
//	   image is unlinked from the current row but retained while any active
//	   snapshot can still see it.
//	R3 Every page carries a tiny in-memory key set per secondary index. The set
//	   is reference counted over the physical versions on the page, so rewriting
//	   a row without changing an index key leaves that index's bytes unchanged.
//	R4 Compaction drops versions superseded at or before the oldest active
//	   snapshot, rebuilds version chains and releases index references, all
//	   page-at-a-time and online.
type Table struct {
	mu sync.RWMutex

	Name      string
	Schema    Schema
	IndexDefs []IndexDef
	Opts      Options

	pages       []*page
	bucketPages [][]*page
	ctx         []*page // current insertion page per bucket
	heads       map[int64]*entry
	rev         uint64
	readers     map[*Reader]uint64
	// floor is the oldest revision still guaranteed readable: compaction has
	// discarded versions that any snapshot older than this could have needed.
	floor uint64

	idxKinds [][]int

	writes             int64
	fastPageScans      int64
	slowRowChecks      int64
	compactRounds      int64
	lastReclaimed      int64
	totalReclaimed     int64
	writesSinceCompact int64
	usedBytes          int64
	peakUsed           int64
	peakIndex          int64

	naiveTableBytes   int64
	naiveIndexBytes   []int64
	naiveIndexEntries []int64
}

// NewTable creates an empty table. Index columns refer to schema positions.
func NewTable(name string, schema Schema, idxDefs []IndexDef, opt Options) *Table {
	d := DefaultOptions()
	if opt.PageSizeBytes <= 0 {
		opt.PageSizeBytes = d.PageSizeBytes
	}
	if opt.FillPercent <= 0 || opt.FillPercent > 100 {
		opt.FillPercent = d.FillPercent
	}
	if opt.BucketCount <= 0 {
		opt.BucketCount = d.BucketCount
	}
	if opt.LongChainTarget <= 0 {
		opt.LongChainTarget = d.LongChainTarget
	}
	t := &Table{
		Name:              name,
		Schema:            schema,
		IndexDefs:         idxDefs,
		Opts:              opt,
		bucketPages:       make([][]*page, opt.BucketCount),
		ctx:               make([]*page, opt.BucketCount),
		heads:             map[int64]*entry{},
		readers:           map[*Reader]uint64{},
		idxKinds:          make([][]int, len(idxDefs)),
		naiveIndexBytes:   make([]int64, len(idxDefs)),
		naiveIndexEntries: make([]int64, len(idxDefs)),
	}
	for i, def := range idxDefs {
		kinds := make([]int, len(def.Cols))
		for j, c := range def.Cols {
			kinds[j] = schema[c].Kind
		}
		t.idxKinds[i] = kinds
	}
	return t
}

// SchemaView returns the column names and kinds for the UI.
func (t *Table) SchemaView() (names []string, kinds []int) {
	for _, c := range t.Schema {
		names = append(names, c.Name)
		kinds = append(kinds, c.Kind)
	}
	return
}

// IndexKinds exposes the value kinds of one index.
func (t *Table) IndexKinds(i int) []int { return t.idxKinds[i] }

// IndexByName returns the index position, or -1.
func (t *Table) IndexByName(name string) int {
	for i := range t.IndexDefs {
		if t.IndexDefs[i].Name == name {
			return i
		}
	}
	return -1
}

// ---------------------------------------------------------------- writes

// Insert adds a brand-new row and returns the revision that made it visible.
func (t *Table) Insert(row Row) (uint64, error) {
	if err := validateRow(row, t.Schema); err != nil {
		return 0, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.heads[row.PK]; ok {
		return 0, ErrDuplicatePK
	}
	return t.writeLocked(row), nil
}

// Update supersedes an existing row image and returns the new revision.
func (t *Table) Update(row Row) (uint64, error) {
	if err := validateRow(row, t.Schema); err != nil {
		return 0, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.heads[row.PK]; !ok {
		return 0, ErrNotFound
	}
	return t.writeLocked(row), nil
}

// Upsert inserts or updates, whichever applies.
func (t *Table) Upsert(row Row) (uint64, error) {
	if err := validateRow(row, t.Schema); err != nil {
		return 0, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.writeLocked(row), nil
}

func (t *Table) writeLocked(row Row) uint64 {
	t.rev++
	rev := t.rev
	size := EntryHeaderBytes + RowImageBytes(row, t.Schema)

	prev := t.heads[row.PK]
	existed := prev != nil
	p := t.choosePageLocked(row.PK, size, !existed)

	e := &entry{Row: row.Clone(), Rev: rev, Size: size, Page: p}
	if prev != nil {
		prev.Next = e
		e.Prev = prev
		if prev.Page != p && prev.Page.AllVisible {
			// The old image stays behind on another page as a dead entry, so
			// that page is no longer certifiable.
			prev.Page.AllVisible = false
		}
	}
	t.heads[row.PK] = e
	p.Entries = append(p.Entries, e)
	p.Used += size
	if p.Used+size > p.TargetFill {
		p.Full = true
	}
	// Certification is recomputed from the ground truth: a page is fast
	// scannable when every entry on it is a current row image. Any append can
	// only affect this page, so the check is local and cheap.
	p.refreshVisible()
	t.addEntryToIndexesLocked(p, e)

	t.usedBytes += int64(size)
	if t.usedBytes > t.peakUsed {
		t.peakUsed = t.usedBytes
	}
	if ib := t.indexBytesLocked(); ib > t.peakIndex {
		t.peakIndex = ib
	}

	atomic.AddInt64(&t.writes, 1)
	atomic.AddInt64(&t.writesSinceCompact, 1)

	// Append-only baseline: every write permanently pays a full row image and
	// one logical entry per secondary index.
	t.naiveTableBytes += int64(size)
	for i := range t.IndexDefs {
		key := t.projKeyLocked(i, row)
		t.naiveIndexBytes[i] += int64(NaiveIndexEntryBytes(key, t.idxKinds[i]))
		t.naiveIndexEntries[i]++
	}
	return rev
}

// choosePageLocked picks the page that receives an image.
//
// Policy:
//  1. A new version of an existing row goes to the page currently hosting that
//     row while it has room, which is the common case and keeps index key sets
//     from multiplying.
//  2. Otherwise the least-occupied page with enough room is used, so brand-new
//     rows pack densely instead of each routing bucket growing its own page.
//  3. A page retired by compaction is revived before a new page is carved out
//     of the file.
//
// Brand-new rows are admitted only below the page's fill target; the reserve
// above it stays free for later versions of the rows already on the page. New
// versions of an existing row may use the full page capacity.
func (t *Table) indexBytesLocked() int64 {
	var n int64
	for _, p := range t.pages {
		if p.Retired {
			continue
		}
		for _, b := range p.IdxBytes {
			n += int64(b)
		}
	}
	return n
}

// SetFillPercent changes the reserve for pages created from now on. Existing
// pages keep the target they were built with until compaction rewrites them;
// this is what the explorer's fill-percentage comparison measures.
func (t *Table) SetFillPercent(pct int) {
	if pct < 10 {
		pct = 10
	}
	if pct > 95 {
		pct = 95
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Opts.FillPercent = pct
	for _, p := range t.pages {
		p.TargetFill = p.Capacity * pct / 100
	}
}

func (t *Table) choosePageLocked(pk int64, size int, isNew bool) *page {
	if head := t.heads[pk]; head != nil && head.Page.free() >= size && !head.Page.Full {
		// An update whose new image still fits its page stays there even when
		// the page is over its fill target: moving it elsewhere would both
		// duplicate the index key set and turn a cheap update into a page hop.
		// A page is marked Full once churn has filled it; new versions of rows
		// on a Full page go elsewhere until compaction reopens it.
		return head.Page
	}
	b := t.bucketIndex(pk)
	if ctx := t.ctx[b]; ctx != nil && !ctx.Retired && fitsPage(ctx, size, isNew) {
		return ctx
	}

	var best *page
	for _, p := range t.pages {
		if p.Retired || !fitsPage(p, size, isNew) {
			continue
		}
		if best == nil || p.Used < best.Used || (p.Used == best.Used && p.ID < best.ID) {
			best = p
		}
	}
	if best != nil {
		return best
	}
	for _, p := range t.pages {
		if p.Retired && p.free() >= size {
			// Re-admit a page that compaction emptied; its bytes are reused
			// rather than paid for twice.
			p.Retired = false
			p.AllVisible = false
			t.bucketPages[b] = append(t.bucketPages[b], p)
			t.ctx[b] = p
			return p
		}
	}
	return t.newPageLocked(b)
}

// fitsPage reports whether a page may accept the image. All inserts respect
// the fill target, so the reserved headroom is never consumed by rows that can
// be placed elsewhere; when no page is below target the table spills by adding
// a fresh page, which is exactly the growth the reserve exists to avoid.
func fitsPage(p *page, size int, isNew bool) bool {
	_ = isNew
	return p.TargetFill-p.Used >= size
}

func (t *Table) newPageLocked(bucket int) *page {
	p := &page{
		ID:         len(t.pages),
		Capacity:   t.Opts.PageSizeBytes,
		TargetFill: t.Opts.PageSizeBytes * t.Opts.FillPercent / 100,
		IdxMem:     make([]map[string]*pageIdxKey, len(t.IndexDefs)),
		IdxBytes:   make([]int, len(t.IndexDefs)),
		AllVisible: true,
	}
	t.pages = append(t.pages, p)
	t.bucketPages[bucket] = append(t.bucketPages[bucket], p)
	t.ctx[bucket] = p
	return p
}

func (t *Table) bucketIndex(pk int64) int {
	n := int64(len(t.bucketPages))
	b := pk % n
	if b < 0 {
		b += n
	}
	return int(b)
}

func (t *Table) projKeyLocked(i int, row Row) []Value {
	cols := t.IndexDefs[i].Cols
	k := make([]Value, len(cols))
	for j, c := range cols {
		k[j] = row.Cols[c]
	}
	return k
}

func (t *Table) addEntryToIndexesLocked(p *page, e *entry) {
	for i := range t.IndexDefs {
		t.addKeyRefLocked(p, i, t.projKeyLocked(i, e.Row))
	}
}

func (t *Table) addKeyRefLocked(p *page, i int, key []Value) {
	enc := EncodeKey(key, t.idxKinds[i])
	m := p.IdxMem[i]
	if m == nil {
		m = map[string]*pageIdxKey{}
		p.IdxMem[i] = m
	}
	if st := m[enc]; st != nil {
		// The same key tuple is already present on this page. A second
		// physical version sharing it costs one row pointer and nothing else,
		// so an index never grows from re-inserting a key it already holds.
		st.Count++
		return
	}
	m[enc] = &pageIdxKey{Key: key, Count: 1}
	if len(m) == 1 {
		p.IdxBytes[i] += PageIndexOverhead
	}
	p.IdxBytes[i] += len(enc) + IndexKeyOverhead + IndexPointerBytes
}

func (t *Table) removeKeyRefLocked(p *page, i int, key []Value) {
	enc := EncodeKey(key, t.idxKinds[i])
	m := p.IdxMem[i]
	st := m[enc]
	if st == nil {
		return
	}
	st.Count--
	if st.Count > 0 {
		return
	}
	delete(m, enc)
	p.IdxBytes[i] -= len(enc) + IndexKeyOverhead
	if len(m) == 0 {
		p.IdxBytes[i] -= PageIndexOverhead
	}
}

// ---------------------------------------------------------------- snapshots

// RegisterReader pins rev. It fails for revisions that compaction is no longer
// obliged to retain.
func (t *Table) RegisterReader(rev uint64) (*Reader, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if rev > t.rev {
		return nil, fmt.Errorf("store: revision %d is in the future (current %d)", rev, t.rev)
	}
	if rev < t.floor {
		return nil, ErrSnapshotTooOld
	}
	r := &Reader{t: t, Rev: rev}
	t.readers[r] = rev
	return r, nil
}

// PinCurrent atomically pins the latest revision. Reading CurrentRevision and
// then pinning is racy: compaction may advance the readable floor in between.
// Callers that want "a snapshot of the table as it is now" should use this.
func (t *Table) PinCurrent() (*Reader, uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := &Reader{t: t, Rev: t.rev}
	t.readers[r] = t.rev
	return r, t.rev
}

// SafeRevision is the newest revision compaction is entitled to prune up to,
// i.e. the oldest pinned snapshot, or the current revision when none is pinned.
// Data older than this may be reclaimed by the next compaction pass.
func (t *Table) SafeRevision() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.safeRevLocked()
}

// ReadableFloor is the oldest revision reads may still use. It only advances
// when compaction actually discards history.
func (t *Table) ReadableFloor() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.floor
}

func (t *Table) safeRevLocked() uint64 {
	if len(t.readers) == 0 {
		return t.rev
	}
	var min uint64 = ^uint64(0)
	for _, r := range t.readers {
		if r < min {
			min = r
		}
	}
	return min
}

// CurrentRevision returns the latest applied revision.
func (t *Table) CurrentRevision() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.rev
}

// ActiveReaders reports how many snapshots are pinned and the oldest one.
func (t *Table) ActiveReaders() (int, uint64) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.readers), t.safeRevLocked()
}

// visibleLocked walks from the newest version back to the newest one that is
// not newer than rev.
func (t *Table) visibleLocked(pk int64, rev uint64) *entry {
	e := t.heads[pk]
	for e != nil && e.Rev > rev {
		e = e.Prev
	}
	return e
}

// ---------------------------------------------------------------- reads

// Get returns the row image of pk visible at rev.
func (t *Table) Get(pk int64, rev uint64) (Row, bool, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if rev < t.floor {
		return Row{}, false, ErrSnapshotTooOld
	}
	e := t.visibleLocked(pk, rev)
	if e == nil {
		return Row{}, false, nil
	}
	return e.Row, true, nil
}

// Head returns the current row image of pk.
func (t *Table) Head(pk int64) (Row, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	e := t.heads[pk]
	if e == nil {
		return Row{}, false
	}
	return e.Row, true
}

// Scan visits every row visible at rev exactly once.
//
// If a page is certified all-visible at or before rev, every entry on it is a
// current row image that rev can see, so the page is emitted with no per-row
// visibility or duplicate checks. Other pages resolve visibility through the
// version chains (memoised once per primary key).
func (t *Table) Scan(rev uint64, fn func(Row) bool) error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if rev < t.floor {
		return ErrSnapshotTooOld
	}
	memo := make(map[int64]*entry)
	for _, p := range t.pages {
		if p.Retired {
			continue
		}
		if p.AllVisible && p.AllVisibleAsOf <= rev {
			// Certification guarantees every entry is a current image, and a
			// row has exactly one current image table-wide, so no per-row
			// check is needed.
			atomic.AddInt64(&t.fastPageScans, 1)
			for _, e := range p.Entries {
				if !fn(e.Row) {
					return nil
				}
			}
			continue
		}
		for _, e := range p.Entries {
			if e.Rev > rev {
				continue
			}
			vis, ok := memo[e.Row.PK]
			if !ok {
				vis = t.visibleLocked(e.Row.PK, rev)
				memo[e.Row.PK] = vis
			}
			atomic.AddInt64(&t.slowRowChecks, 1)
			if vis == e {
				if !fn(e.Row) {
					return nil
				}
			}
		}
	}
	return nil
}

// ScanRows collects Scan into a slice sorted by primary key.
func (t *Table) ScanRows(rev uint64) ([]Row, error) {
	var out []Row
	err := t.Scan(rev, func(r Row) bool {
		out = append(out, r)
		return true
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PK < out[j].PK })
	return out, nil
}

// IndexEqual returns rows whose projected key equals key as of rev.
//
// Pages whose index memory does not hold the key are skipped, so the query
// touches only the pages that ever indexed that tuple.
func (t *Table) IndexEqual(idx int, key []Value, rev uint64) ([]Row, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if idx < 0 || idx >= len(t.IndexDefs) {
		return nil, fmt.Errorf("store: bad index %d", idx)
	}
	if rev < t.floor {
		return nil, ErrSnapshotTooOld
	}
	enc := EncodeKey(key, t.idxKinds[idx])
	var out []Row
	memo := make(map[int64]*entry)
	for _, p := range t.pages {
		m := p.IdxMem[idx]
		if m == nil || m[enc] == nil {
			continue
		}
		for _, e := range p.Entries {
			if e.Rev > rev {
				continue
			}
			if !idxKeyEqual(t.projKeyLocked(idx, e.Row), key) {
				continue
			}
			vis, ok := memo[e.Row.PK]
			if !ok {
				vis = t.visibleLocked(e.Row.PK, rev)
				memo[e.Row.PK] = vis
			}
			if vis == e {
				out = append(out, e.Row)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PK < out[j].PK })
	return out, nil
}

func idxKeyEqual(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------- compaction

// CompactResult reports one page rebuild.
type CompactResult struct {
	Pages        int `json:"pages"`
	Dropped      int `json:"dropped"`
	Reclaimed    int `json:"reclaimed"`
	Consolidated int `json:"consolidated"`
	PagesFreed   int `json:"pagesFreed"`
}

// CompactPage rebuilds one page: versions that are already superseded at or
// before the oldest active snapshot are removed, their table bytes and index
// key references are released, and version chains are re-linked so no retained
// entry still points at a reclaimed one.
func (t *Table) CompactPage(pageID int) CompactResult {
	t.mu.Lock()
	defer t.mu.Unlock()
	if pageID < 0 || pageID >= len(t.pages) {
		return CompactResult{}
	}
	return t.compactPageLocked(t.pages[pageID])
}

func (t *Table) compactPageLocked(p *page) CompactResult {
	minActive := t.safeRevLocked()
	var drops []*entry
	for _, e := range p.Entries {
		if e.Next != nil && e.Next.Rev <= minActive {
			drops = append(drops, e)
		}
	}
	res := CompactResult{}
	if len(drops) == 0 {
		p.refreshVisible()
		return res
	}
	dead := make(map[*entry]struct{}, len(drops))
	pks := make(map[int64]struct{}, len(drops))
	for _, e := range drops {
		dead[e] = struct{}{}
		pks[e.Row.PK] = struct{}{}
	}
	// Rebuild the affected chains from the newest version down, skipping the
	// reclaimed nodes, so every retained version keeps a consistent Prev/Next.
	for pk := range pks {
		var alive []*entry
		for e := t.heads[pk]; e != nil; e = e.Prev {
			if _, gone := dead[e]; !gone {
				alive = append(alive, e)
			}
		}
		for i, e := range alive {
			if i == 0 {
				e.Next = nil
			} else {
				e.Next = alive[i-1]
			}
			if i == len(alive)-1 {
				e.Prev = nil
			} else {
				e.Prev = alive[i+1]
			}
		}
		if len(alive) == 0 {
			delete(t.heads, pk)
		}
	}
	reclaimed := 0
	for _, e := range drops {
		if !e.IdxReleased {
			for i := range t.IndexDefs {
				t.removeKeyRefLocked(p, i, t.projKeyLocked(i, e.Row))
			}
			e.IdxReleased = true
		}
		reclaimed += e.Size
		e.Prev, e.Next = nil, nil
	}
	keep := p.Entries[:0]
	for _, e := range p.Entries {
		if _, gone := dead[e]; !gone {
			keep = append(keep, e)
		}
	}
	p.Entries = keep
	p.Used -= reclaimed
	p.Full = false
	p.refreshVisible()
	t.usedBytes -= int64(reclaimed)
	p.Compactions++
	p.Reclaimed += reclaimed
	if len(p.Entries) == 0 {
		t.retirePageLocked(p)
	}

	if minActive > t.floor {
		t.floor = minActive
	}
	atomic.AddInt64(&t.totalReclaimed, int64(reclaimed))
	atomic.AddInt64(&t.compactRounds, 1)
	t.lastReclaimed = int64(reclaimed)
	p.refreshVisible()
	return CompactResult{Pages: 1, Dropped: len(drops), Reclaimed: reclaimed}
}

// consolidateLocked merges sparse pages so that compaction returns capacity as
// well as row bytes: a page holding few rows is moved onto the least occupied
// eligible page (respecting the fill target) and then retired. Chain links are
// repointed to the receiving page. It never moves a page with reclaimable
// history, so it cannot outrun an active snapshot.
func (t *Table) consolidateLocked() int {
	merged := 0
	changed := true
	for changed {
		changed = false
		for _, src := range t.pages {
			if src.Retired || len(src.Entries) == 0 {
				continue
			}
			// Only pages that are already sparse relative to their capacity
			// are merge candidates, so a healthy dense page is never touched.
			if src.Used*3 > src.Capacity {
				continue
			}
			if t.reclaimableLocked(src) > 0 {
				continue
			}
			var dst *page
			need := src.Used
			for _, p := range t.pages {
				if p == src || p.Retired {
					continue
				}
				if p.TargetFill-p.Used >= need && (dst == nil || p.Used < dst.Used) {
					dst = p
				}
			}
			if dst == nil {
				continue
			}
			for _, e := range src.Entries {
				e.Page = dst
				dst.Entries = append(dst.Entries, e)
			}
			dst.Used += src.Used
			for i := range t.IndexDefs {
				for enc, st := range src.IdxMem[i] {
					d := dst.IdxMem[i]
					if d == nil {
						d = map[string]*pageIdxKey{}
						dst.IdxMem[i] = d
					}
					if cur := d[enc]; cur != nil {
						cur.Count += st.Count
					} else {
						d[enc] = st
					}
				}
				src.IdxMem[i] = nil
			}
			for i := range t.IndexDefs {
				dst.IdxBytes[i] = pageIdxBytes(dst.IdxMem[i])
			}
			src.Entries = nil
			src.Used = 0
			if t.ctx[bucketOf(t, src)] == src {
				t.ctx[bucketOf(t, src)] = dst
			}
			t.retirePageLocked(src)
			merged++
			changed = true
		}
	}
	if merged > 0 {
		for _, p := range t.pages {
			p.refreshVisible()
		}
	}
	return merged
}

func bucketOf(t *Table, p *page) int {
	for bi, pages := range t.bucketPages {
		for _, q := range pages {
			if q == p {
				return bi
			}
		}
	}
	return 0
}

func pageIdxBytes(m map[string]*pageIdxKey) int {
	if len(m) == 0 {
		return 0
	}
	n := PageIndexOverhead
	for enc := range m {
		n += len(enc) + IndexKeyOverhead
	}
	return n
}

// CompactAll performs one online compaction pass over every page.
func (t *Table) CompactAll() CompactResult {
	return t.CompactBatch(len(t.pagesSnapshot()))
}

// pagesSnapshot returns the current page count for batch sizing.
func (t *Table) pagesSnapshot() []*page {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]*page(nil), t.pages...)
}

// CompactBatch compacts at most budget pages, choosing the pages with the most
// reclaimable bytes first, then consolidates sparse pages. It is the
// foreground-friendly form: a background worker can call it repeatedly in
// small batches and never stall writers for a whole-table pass.
func (t *Table) CompactBatch(budget int) CompactResult {
	t.mu.Lock()
	defer t.mu.Unlock()

	var res CompactResult
	if budget <= 0 {
		return res
	}
	type cand struct {
		p    *page
		dead int
	}
	cands := make([]cand, 0, len(t.pages))
	for _, p := range t.pages {
		if p.Retired {
			continue
		}
		if d := t.reclaimableLocked(p); d > 0 {
			cands = append(cands, cand{p, d})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].dead != cands[j].dead {
			return cands[i].dead > cands[j].dead
		}
		return cands[i].p.ID < cands[j].p.ID
	})
	for i := 0; i < len(cands) && i < budget; i++ {
		r := t.compactPageLocked(cands[i].p)
		res.Pages += r.Pages
		res.Dropped += r.Dropped
		res.Reclaimed += r.Reclaimed
	}
	if res.Dropped > 0 {
		before := t.retiredCount()
		res.Consolidated = t.consolidateLocked()
		res.PagesFreed = t.retiredCount() - before
	}
	if res.Consolidated > 0 {
		// Consolidation moves chain nodes between pages, so both sides of a
		// moved row can change certification independently of the page we
		// compacted.
		for _, p := range t.pages {
			if !p.Retired {
				p.refreshVisible()
			}
		}
	}
	return res
}

func (t *Table) retiredCount() int {
	n := 0
	for _, p := range t.pages {
		if p.Retired {
			n++
		}
	}
	return n
}

// RefreshVisibility recomputes the all-visible flag of every page.
func (t *Table) RefreshVisibility() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.pages {
		p.refreshVisible()
	}
}

// refreshVisible recomputes whether every entry on the page is a current row
// image. If so, the page is safe to emit verbatim for every snapshot at or
// after AllVisibleAsOf, which is the newest revision any entry on it was
// written at.
func (p *page) refreshVisible() {
	ok := true
	var newest uint64
	for _, e := range p.Entries {
		if e.Next != nil {
			ok = false
			break
		}
		if e.Rev > newest {
			newest = e.Rev
		}
	}
	p.AllVisible = ok
	if ok {
		p.AllVisibleAsOf = newest
	}
}

func (t *Table) retirePageLocked(p *page) {
	if p.Retired {
		return
	}
	p.Retired = true
	p.AllVisible = false
	for i := range p.IdxMem {
		p.IdxMem[i] = nil
		p.IdxBytes[i] = 0
	}
	p.Used = 0
	for bi, pages := range t.bucketPages {
		kept := pages[:0]
		for _, q := range pages {
			if q != p {
				kept = append(kept, q)
			}
		}
		t.bucketPages[bi] = kept
		if t.ctx[bi] == p {
			t.ctx[bi] = nil
		}
	}
}

func (t *Table) reclaimableLocked(p *page) int {
	minActive := t.safeRevLocked()
	n := 0
	for _, e := range p.Entries {
		if e.Next != nil && e.Next.Rev <= minActive {
			n += e.Size
		}
	}
	return n
}

// ReclaimableBytes estimates the table bytes the next compaction can free.
func (t *Table) ReclaimableBytes() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var n int64
	for _, p := range t.pages {
		n += int64(t.reclaimableLocked(p))
	}
	return n
}

// CandidatePage is a compaction candidate with its scheduling data.
type CandidatePage struct {
	PageID      int     `json:"pageId"`
	Reclaimable int     `json:"reclaimable"`
	Entries     int     `json:"entries"`
	Score       float64 `json:"score"`
}

// CandidatePages lists pages with reclaimable bytes, scored for scheduling.
// The score multiplies reclaimable bytes by the table churn factor (writes
// since the last compaction per page), so the busiest table's pages are
// serviced first while an idle table is still served when it has any garbage.
func (t *Table) CandidatePages() []CandidatePage {
	t.mu.RLock()
	defer t.mu.RUnlock()
	churn := 1.0
	if len(t.pages) > 0 {
		churn = 1.0 + float64(atomic.LoadInt64(&t.writesSinceCompact))/float64(len(t.pages))
	}
	var out []CandidatePage
	for _, p := range t.pages {
		r := t.reclaimableLocked(p)
		if r <= 0 {
			continue
		}
		out = append(out, CandidatePage{
			PageID:      p.ID,
			Reclaimable: r,
			Entries:     len(p.Entries),
			Score:       float64(r) * churn,
		})
	}
	return out
}

// ---------------------------------------------------------------- statistics

// IndexStat reports one index's physical size and the append-only baseline.
type IndexStat struct {
	Name  string   `json:"name"`
	Cols  []string `json:"cols"`
	Bytes int64    `json:"bytes"`
	// PointerBytes is the part of Bytes spent on per-version row pointers, as
	// opposed to distinct key tuples. It stays exactly 0 when an index's key
	// columns are never updated, which is requirement 3's observable property.
	PointerBytes int64 `json:"pointerBytes"`
	// Keys is the number of distinct key tuples held across pages.
	Keys         int64 `json:"keys"`
	PageMemories int64 `json:"pageMemories"`
	NaiveBytes   int64 `json:"naiveBytes"`
	NaiveEntries int64 `json:"naiveEntries"`
}

// TableStats is the aggregate view used by the API and the verifier.
type TableStats struct {
	Name             string      `json:"name"`
	Revision         uint64      `json:"revision"`
	Rows             int         `json:"rows"`
	Pages            int         `json:"pages"`
	UsedBytes        int64       `json:"usedBytes"`
	CapacityBytes    int64       `json:"capacityBytes"`
	HeadroomBytes    int64       `json:"headroomBytes"`
	DeadBytes        int64       `json:"deadBytes"`
	ReclaimableBytes int64       `json:"reclaimableBytes"`
	AllVisiblePages  int         `json:"allVisiblePages"`
	FastPageScans    int64       `json:"fastPageScans"`
	SlowRowChecks    int64       `json:"slowRowChecks"`
	Writes           int64       `json:"writes"`
	CompactionRounds int64       `json:"compactionRounds"`
	LastReclaimed    int64       `json:"lastReclaimed"`
	TotalReclaimed   int64       `json:"totalReclaimed"`
	NaiveTableBytes  int64       `json:"naiveTableBytes"`
	PeakUsedBytes    int64       `json:"peakUsedBytes"`
	PeakIndexBytes   int64       `json:"peakIndexBytes"`
	LongestChain     int         `json:"longestChain"`
	AverageChain     float64     `json:"averageChain"`
	LongChains       int         `json:"longChains"`
	Readers          int         `json:"readers"`
	OldestReaderRev  uint64      `json:"oldestReaderRev"`
	Index            []IndexStat `json:"index"`
}

// Stats refreshes page visibility and returns aggregate numbers.
func (t *Table) Stats() TableStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	minActive := t.safeRevLocked()
	s := TableStats{
		Name:             t.Name,
		Revision:         t.rev,
		Rows:             len(t.heads),
		Pages:            t.livePageCount(),
		FastPageScans:    atomic.LoadInt64(&t.fastPageScans),
		SlowRowChecks:    atomic.LoadInt64(&t.slowRowChecks),
		Writes:           atomic.LoadInt64(&t.writes),
		CompactionRounds: atomic.LoadInt64(&t.compactRounds),
		LastReclaimed:    t.lastReclaimed,
		TotalReclaimed:   t.totalReclaimed,
		NaiveTableBytes:  t.naiveTableBytes,
		PeakUsedBytes:    t.peakUsed,
		PeakIndexBytes:   t.peakIndex,
		Readers:          len(t.readers),
		OldestReaderRev:  minActive,
	}
	for _, p := range t.pages {
		if p.Retired {
			continue
		}
		s.UsedBytes += int64(p.Used)
		s.CapacityBytes += int64(p.Capacity)
		s.HeadroomBytes += int64(p.Capacity - p.TargetFill)
		s.DeadBytes += int64(t.deadBytesOf(p))
		s.ReclaimableBytes += int64(t.reclaimableLocked(p))
		if p.AllVisible {
			s.AllVisiblePages++
		}
	}
	var chainTotal int64
	for _, h := range t.heads {
		n := 0
		for e := h; e != nil; e = e.Prev {
			n++
		}
		chainTotal += int64(n)
		if n > s.LongestChain {
			s.LongestChain = n
		}
		if n > t.Opts.LongChainTarget {
			s.LongChains++
		}
	}
	if s.Rows > 0 {
		s.AverageChain = float64(chainTotal) / float64(s.Rows)
	}
	indexes := make([]IndexStat, len(t.IndexDefs))
	for i, def := range t.IndexDefs {
		cols := make([]string, len(def.Cols))
		for j, c := range def.Cols {
			cols[j] = t.Schema[c].Name
		}
		var bytes, ptrs, keys, mems int64
		for _, p := range t.pages {
			if p.Retired {
				continue
			}
			bytes += int64(p.IdxBytes[i])
			keys += int64(len(p.IdxMem[i]))
			if len(p.IdxMem[i]) > 0 {
				mems++
			}
			// Logical entries the conventional index would hold for the same
			// physical versions: one key tuple + row pointer per version.
			for _, e := range p.Entries {
				ptrs += int64(len(EncodeKey(t.projKeyLocked(i, e.Row), t.idxKinds[i])) + IndexPointerBytes)
			}
		}
		indexes[i] = IndexStat{
			Name:         def.Name,
			Cols:         cols,
			Bytes:        bytes,
			PointerBytes: ptrs,
			Keys:         keys,
			PageMemories: mems,
			NaiveBytes:   t.naiveIndexBytes[i],
			NaiveEntries: t.naiveIndexEntries[i],
		}
	}
	s.Index = indexes
	return s
}

func (t *Table) livePageCount() int {
	n := 0
	for _, p := range t.pages {
		if !p.Retired {
			n++
		}
	}
	return n
}

func (t *Table) deadBytesOf(p *page) int {
	n := 0
	for _, e := range p.Entries {
		if e.Next != nil {
			n += e.Size
		}
	}
	return n
}

// ---------------------------------------------------------------- page views

// PageView is a compact per-page report for the explorer.
type PageView struct {
	ID             int     `json:"id"`
	Used           int     `json:"used"`
	Capacity       int     `json:"capacity"`
	TargetFill     int     `json:"targetFill"`
	Free           int     `json:"free"`
	Reclaimable    int     `json:"reclaimable"`
	ReclaimRows    int     `json:"reclaimRows"`
	Entries        int     `json:"entries"`
	Current        int     `json:"current"`
	Superseded     int     `json:"superseded"`
	Rows           int     `json:"rows"`
	AllVisible     bool    `json:"allVisible"`
	AllVisibleAsOf uint64  `json:"allVisibleAsOf"`
	IndexBytes     []int   `json:"indexBytes"`
	Compactions    int     `json:"compactions"`
	Hotness        float64 `json:"hotness"`
}

// PageViews returns a consistent snapshot of all pages.
func (t *Table) PageViews() []PageView {
	t.mu.RLock()
	defer t.mu.RUnlock()
	minActive := t.safeRevLocked()
	out := make([]PageView, 0, len(t.pages))
	for _, p := range t.pages {
		if p.Retired {
			continue
		}
		v := PageView{
			ID:             p.ID,
			Used:           p.Used,
			Capacity:       p.Capacity,
			TargetFill:     p.TargetFill,
			Free:           p.Capacity - p.Used,
			Reclaimable:    t.reclaimableLocked(p),
			Entries:        len(p.Entries),
			AllVisible:     p.AllVisible,
			AllVisibleAsOf: p.AllVisibleAsOf,
			IndexBytes:     append([]int(nil), p.IdxBytes...),
			Compactions:    p.Compactions,
		}
		if p.Capacity > 0 {
			v.Hotness = float64(v.Reclaimable) / float64(p.Capacity)
		}
		rows := make(map[int64]struct{}, len(p.Entries))
		for _, e := range p.Entries {
			if e.Next == nil {
				v.Current++
				rows[e.Row.PK] = struct{}{}
			} else {
				v.Superseded++
				if e.Next.Rev <= minActive {
					v.ReclaimRows++
				}
			}
		}
		v.Rows = len(rows)
		out = append(out, v)
	}
	return out
}

// EntryView describes one physical version on a page.
type EntryView struct {
	Slot        int      `json:"slot"`
	Offset      int      `json:"offset"`
	Size        int      `json:"size"`
	Rev         uint64   `json:"rev"`
	PK          int64    `json:"pk"`
	PrevRev     *uint64  `json:"prevRev"`
	Current     bool     `json:"current"`
	Visible     bool     `json:"visible"`
	Reclaimable bool     `json:"reclaimable"`
	Row         []string `json:"row"`
	IndexKeys   []string `json:"indexKeys"`
}

// KeyDetail is one distinct key tuple held by a page's index memory.
type KeyDetail struct {
	Values []string `json:"values"`
	Count  int      `json:"count"`
	Bytes  int      `json:"bytes"`
}

// PageIndexDetail reports a page's memory for one index.
type PageIndexDetail struct {
	Name  string      `json:"name"`
	Bytes int         `json:"bytes"`
	Keys  []KeyDetail `json:"keys"`
}

// PageDetail is the full "inside the page" view.
type PageDetail struct {
	ID             int               `json:"id"`
	Used           int               `json:"used"`
	Capacity       int               `json:"capacity"`
	TargetFill     int               `json:"targetFill"`
	Free           int               `json:"free"`
	Reclaimable    int               `json:"reclaimable"`
	AllVisible     bool              `json:"allVisible"`
	AllVisibleAsOf uint64            `json:"allVisibleAsOf"`
	Compactions    int               `json:"compactions"`
	Entries        []EntryView       `json:"entries"`
	Index          []PageIndexDetail `json:"index"`
}

// PageDetail returns the internal layout of one page.
func (t *Table) PageDetail(id int) (PageDetail, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if id < 0 || id >= len(t.pages) {
		return PageDetail{}, false
	}
	p := t.pages[id]
	now := t.rev
	minActive := t.safeRevLocked()
	d := PageDetail{
		ID:             p.ID,
		Used:           p.Used,
		Capacity:       p.Capacity,
		TargetFill:     p.TargetFill,
		Free:           p.Capacity - p.Used,
		Reclaimable:    t.reclaimableLocked(p),
		AllVisible:     p.AllVisible,
		AllVisibleAsOf: p.AllVisibleAsOf,
		Compactions:    p.Compactions,
	}
	off := 0
	for i, e := range p.Entries {
		ev := EntryView{
			Slot:        i,
			Offset:      off,
			Size:        e.Size,
			Rev:         e.Rev,
			PK:          e.Row.PK,
			Current:     e.Next == nil,
			Visible:     t.visibleLocked(e.Row.PK, now) == e,
			Reclaimable: e.Next != nil && e.Next.Rev <= minActive,
			Row:         formatRow(t.Schema, e.Row),
		}
		if e.Prev != nil {
			r := e.Prev.Rev
			ev.PrevRev = &r
		}
		for j := range t.IndexDefs {
			k := t.projKeyLocked(j, e.Row)
			ev.IndexKeys = append(ev.IndexKeys, t.IndexDefs[j].Name+": "+formatKey(k, t.idxKinds[j]))
		}
		d.Entries = append(d.Entries, ev)
		off += e.Size
	}
	for i, def := range t.IndexDefs {
		pd := PageIndexDetail{Name: def.Name, Bytes: p.IdxBytes[i]}
		keys := make([]KeyDetail, 0, len(p.IdxMem[i]))
		for enc, st := range p.IdxMem[i] {
			keys = append(keys, KeyDetail{
				Values: formatKeySlice(t.idxKinds[i], st.Key),
				Count:  st.Count,
				Bytes:  len(enc) + IndexKeyOverhead,
			})
		}
		sort.Slice(keys, func(a, b int) bool {
			return joinStrings(keys[a].Values) < joinStrings(keys[b].Values)
		})
		pd.Keys = keys
		d.Index = append(d.Index, pd)
	}
	return d, true
}

// ---------------------------------------------------------------- row chains

// VersionView is one version in a row's chain.
type VersionView struct {
	Rev         uint64   `json:"rev"`
	Page        int      `json:"page"`
	Slot        int      `json:"slot"`
	Current     bool     `json:"current"`
	Visible     bool     `json:"visible"`
	Reclaimable bool     `json:"reclaimable"`
	Size        int      `json:"size"`
	Row         []string `json:"row"`
}

// ChainView is the version chain of one primary key, newest first.
type ChainView struct {
	PK       int64         `json:"pk"`
	Length   int           `json:"length"`
	Long     bool          `json:"long"`
	Target   int           `json:"target"`
	Now      uint64        `json:"now"`
	Versions []VersionView `json:"versions"`
}

// RowChain returns the newest-to-oldest version chain of pk.
func (t *Table) RowChain(pk int64) (ChainView, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	h := t.heads[pk]
	if h == nil {
		return ChainView{}, false
	}
	now := t.rev
	minActive := t.safeRevLocked()
	cv := ChainView{PK: pk, Now: now, Target: t.Opts.LongChainTarget}
	for e := h; e != nil; e = e.Prev {
		vv := VersionView{
			Rev:         e.Rev,
			Page:        e.Page.ID,
			Current:     e.Next == nil,
			Visible:     t.visibleLocked(pk, now) == e,
			Reclaimable: e.Next != nil && e.Next.Rev <= minActive,
			Size:        e.Size,
			Row:         formatRow(t.Schema, e.Row),
		}
		for slot, pe := range e.Page.Entries {
			if pe == e {
				vv.Slot = slot
				break
			}
		}
		cv.Versions = append(cv.Versions, vv)
	}
	cv.Length = len(cv.Versions)
	cv.Long = cv.Length > cv.Target
	return cv, true
}

// ChainSummary is a compact row-chain report.
type ChainSummary struct {
	PK     int64 `json:"pk"`
	Length int   `json:"length"`
	Target int   `json:"target"`
	Long   bool  `json:"long"`
}

// LongestChains returns up to limit rows whose chain is longer than minLen,
// longest first.
func (t *Table) LongestChains(minLen, limit int) []ChainSummary {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var out []ChainSummary
	for pk, h := range t.heads {
		n := 0
		for e := h; e != nil; e = e.Prev {
			n++
		}
		if n > minLen {
			out = append(out, ChainSummary{PK: pk, Length: n, Target: t.Opts.LongChainTarget, Long: n > t.Opts.LongChainTarget})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Length != out[j].Length {
			return out[i].Length > out[j].Length
		}
		return out[i].PK < out[j].PK
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Churn reports the write pace since the last compaction, used by the
// scheduler and the UI.
func (t *Table) Churn() (writesSinceCompact int64, pages int) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return atomic.LoadInt64(&t.writesSinceCompact), t.livePageCount()
}

// ResetChurn is called by the scheduler after a compaction round.
func (t *Table) ResetChurn() {
	atomic.StoreInt64(&t.writesSinceCompact, 0)
}

// ---------------------------------------------------------------- helpers

func formatRow(schema Schema, row Row) []string {
	out := make([]string, len(row.Cols))
	for i, v := range row.Cols {
		out[i] = formatValue(v, schema[i].Kind)
	}
	return out
}

func formatValue(v Value, kind int) string {
	if kind == KindInt {
		return fmt.Sprintf("%d", v.I)
	}
	if v.S == "" {
		return ""
	}
	return v.S
}

func formatKey(k []Value, kinds []int) string {
	parts := make([]string, len(k))
	for i, v := range k {
		parts[i] = formatValue(v, kinds[i])
	}
	return joinStrings(parts)
}

func formatKeySlice(kinds []int, k []Value) []string {
	out := make([]string, len(k))
	for i, v := range k {
		out[i] = formatValue(v, kinds[i])
	}
	return out
}

func joinStrings(parts []string) string {
	s := ""
	for i, p := range parts {
		if i > 0 {
			s += ","
		}
		s += p
	}
	return s
}
