// Package scheduler runs background compaction with a hot/cold priority.
package scheduler

import (
	"sync"
	"time"

	"pagetable/internal/store"
)

// Scheduler drives compaction in small batches so foreground updates never wait
// for a whole-table pass. Each registered table is visited according to its
// churn score: pages of a table receiving many writes are serviced before the
// pages of a table that is almost idle, while an idle table with garbage is
// still eventually serviced.
type Scheduler struct {
	mu     sync.Mutex
	tables []*store.Table
	budget int
	ivl    time.Duration

	// per-table scheduling state, keyed by table pointer identity
	state map[*store.Table]*state
	clock int64

	// sink receives every batch that freed bytes.
	sink func(table *store.Table, res store.CompactResult)

	stop    chan struct{}
	done    chan struct{}
	started bool
}

// New creates a scheduler. budget is the maximum pages compacted per table per
// tick.
type state struct {
	lastServiced int64
	serviced     bool
}

// SetSink installs a callback invoked after every productive batch.
func (s *Scheduler) SetSink(fn func(*store.Table, store.CompactResult)) {
	s.mu.Lock()
	s.sink = fn
	s.mu.Unlock()
}

func New(budget int, interval time.Duration) *Scheduler {
	if budget <= 0 {
		budget = 4
	}
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	return &Scheduler{
		budget: budget,
		ivl:    interval,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		state:  map[*store.Table]*state{},
	}
}

// Register adds a table to be serviced.
func (s *Scheduler) Register(t *store.Table) {
	s.mu.Lock()
	s.tables = append(s.tables, t)
	s.state[t] = &state{}
	s.mu.Unlock()
}

// Start begins the loop. It is safe to call Stop without Start.
func (s *Scheduler) Start() {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()
	go s.loop()
}

// Stop ends the loop and waits for it to return.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	if started {
		<-s.done
	}
}

func (s *Scheduler) loop() {
	defer close(s.done)
	t := time.NewTicker(s.ivl)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.tick()
		}
	}
}

// starvationTicks is how many ticks an idle table may go unserviced before a
// guaranteed turn, so a permanently busy neighbour cannot starve it.
const starvationTicks = int64(16)

// tick allocates the page budget across tables by churn score. A table's score
// is its writes since the last compaction divided by its page count, so the
// busiest table's pages are visited first; the remainder is spread down the
// ranking, and a table skipped for too long is guaranteed at least one page.
func (s *Scheduler) tick() {
	s.mu.Lock()
	order := append([]*store.Table(nil), s.tables...)
	s.clock++
	now := s.clock
	s.mu.Unlock()

	type item struct {
		t     *store.Table
		score float64
		back  int
	}
	items := make([]item, 0, len(order))
	var total float64
	for _, t := range order {
		if len(t.CandidatePages()) == 0 {
			continue
		}
		w, pages := t.Churn()
		if pages == 0 {
			pages = 1
		}
		score := float64(w) / float64(pages)
		if score <= 0 {
			score = 1 // idle but has garbage: still worth a share
		}
		s.mu.Lock()
		st := s.state[t]
		back := len(order)
		if st.serviced {
			back = int(now - st.lastServiced)
		}
		if int64(back) > starvationTicks {
			// Ageing: a long-neglected table's priority climbs so it cannot be
			// starved by an always-hot neighbour.
			score *= float64(back)
		}
		s.mu.Unlock()
		items = append(items, item{t: t, score: score, back: back})
		total += score
	}
	if len(items) == 0 {
		return
	}
	// Insertsort is fine: the demo has a handful of tables.
	for i := 1; i < len(items); i++ {
		for j := i; j > 0 && items[j].score > items[j-1].score; j-- {
			items[j], items[j-1] = items[j-1], items[j]
		}
	}
	remaining := s.budget
	for i := range items {
		it := &items[i]
		share := int(float64(s.budget) * it.score / total)
		if i == 0 && share < 1 {
			share = 1
		}
		if it.back > int(starvationTicks) && share < 1 {
			share = 1
		}
		if share > remaining {
			share = remaining
		}
		if share <= 0 {
			continue
		}
		res := it.t.CompactBatch(share)
		if res.Reclaimed > 0 {
			if fn := s.sink; fn != nil {
				fn(it.t, res)
			}
		}
		remaining -= share
		s.mu.Lock()
		st := s.state[it.t]
		st.serviced = true
		st.lastServiced = now
		s.mu.Unlock()
		if remaining <= 0 {
			break
		}
	}
}

// LastTick is a test/inspection helper that performs one synchronous tick.
func (s *Scheduler) LastTick() { s.tick() }
