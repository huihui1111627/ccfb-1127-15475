// Package server exposes the page-table explorer over HTTP and streams JSON
// state to the single-page UI in web/.
package server

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"time"

	"pagetable/internal/demo"
	"pagetable/internal/metrics"
	"pagetable/internal/store"
)

// Server wires the demo state to HTTP handlers.
type Server struct {
	d *demo.Demo
}

// New creates the server.
func New(d *demo.Demo) *Server { return &Server{d: d} }

// Handler builds the full route table.
func (s *Server) Handler(assets fs.FS) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/overview", s.overview)
	mux.HandleFunc("GET /api/pages", s.pages)
	mux.HandleFunc("GET /api/page", s.pageDetail)
	mux.HandleFunc("GET /api/row", s.rowChain)
	mux.HandleFunc("GET /api/stats", s.stats)
	mux.HandleFunc("GET /api/indexes/growth", s.indexGrowth)
	mux.HandleFunc("GET /api/fill-compare", s.fillCompare)
	mux.HandleFunc("GET /api/report", s.report)
	mux.HandleFunc("GET /api/latency", s.latency)
	mux.HandleFunc("GET /api/chains", s.chains)
	mux.HandleFunc("GET /api/compaction", s.compaction)
	mux.HandleFunc("POST /api/compact", s.doCompact)
	mux.HandleFunc("POST /api/fill", s.setFill)
	mux.HandleFunc("GET /api/scheduler", s.schedulerState)
	mux.Handle("GET /", http.FileServer(http.FS(assets)))
	return mux
}

func (s *Server) table(q string) *store.Table {
	if q == "cold" || q == "catalog" {
		return s.d.Cold
	}
	return s.d.Hot
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	enc.SetIndent("", " ")
	_ = enc.Encode(v)
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	type entry struct {
		Key    string           `json:"key"`
		Name   string           `json:"name"`
		Stats  store.TableStats `json:"stats"`
		Report demo.ReportState `json:"report"`
	}
	var out struct {
		Uptime string  `json:"uptime"`
		Fill   int     `json:"fillPercent"`
		Writes int64   `json:"writes"`
		Tables []entry `json:"tables"`
		Time   int64   `json:"time"`
	}
	out.Uptime = s.d.Uptime().Round(time.Millisecond).String()
	out.Fill = s.d.FillPercent()
	out.Writes = s.d.Writes()
	out.Time = time.Now().UnixMilli()
	out.Tables = []entry{
		{Key: "hot", Name: "reservations", Stats: s.d.Hot.Stats(), Report: s.d.Report()},
		{Key: "cold", Name: "catalog", Stats: s.d.Cold.Stats(), Report: demo.ReportState{}},
	}
	writeJSON(w, out)
}

func (s *Server) pages(w http.ResponseWriter, r *http.Request) {
	tb := s.table(r.URL.Query().Get("table"))
	views := tb.PageViews()
	st := tb.Stats()
	var out struct {
		Stats       store.TableStats `json:"stats"`
		Pages       []store.PageView `json:"pages"`
		ChainTarget int              `json:"chainTarget"`
	}
	out.Stats = st
	out.Pages = views
	out.ChainTarget = tb.Opts.LongChainTarget
	writeJSON(w, out)
}

func (s *Server) pageDetail(w http.ResponseWriter, r *http.Request) {
	tb := s.table(r.URL.Query().Get("table"))
	id, err := strconv.Atoi(r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "bad page id", 400)
		return
	}
	d, ok := tb.PageDetail(id)
	if !ok {
		http.Error(w, "no such page", 404)
		return
	}
	writeJSON(w, d)
}

func (s *Server) rowChain(w http.ResponseWriter, r *http.Request) {
	tb := s.table(r.URL.Query().Get("table"))
	pk, err := strconv.ParseInt(r.URL.Query().Get("pk"), 10, 64)
	if err != nil {
		http.Error(w, "bad pk", 400)
		return
	}
	cv, ok := tb.RowChain(pk)
	if !ok {
		http.Error(w, "no such row", 404)
		return
	}
	writeJSON(w, cv)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.d.Hot.Stats())
}

func (s *Server) chains(w http.ResponseWriter, r *http.Request) {
	tb := s.table(r.URL.Query().Get("table"))
	st := tb.Stats()
	min := st.LongestChain - 1
	if v, err := strconv.Atoi(r.URL.Query().Get("min")); err == nil {
		min = v
	}
	out := struct {
		Target  int                  `json:"target"`
		Longest int                  `json:"longest"`
		Average float64              `json:"average"`
		Long    int                  `json:"long"`
		Rows    []store.ChainSummary `json:"rows"`
	}{
		Target:  tb.Opts.LongChainTarget,
		Longest: st.LongestChain,
		Average: st.AverageChain,
		Long:    st.LongChains,
		Rows:    tb.LongestChains(min, 50),
	}
	writeJSON(w, out)
}

func (s *Server) latency(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]metrics.Snapshot{
		"hot":  s.d.HotLatency.Snapshot(),
		"cold": s.d.ColdLatency.Snapshot(),
	})
}

func (s *Server) report(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.d.Report())
}

func (s *Server) schedulerState(w http.ResponseWriter, r *http.Request) {
	type tbl struct {
		Name    string `json:"name"`
		Churn   int64  `json:"churn"`
		Pages   int    `json:"pages"`
		Reclaim int64  `json:"reclaimable"`
	}
	hs := s.d.Hot.Stats()
	cs := s.d.Cold.Stats()
	hotW, hotP := s.d.Hot.Churn()
	coldW, coldP := s.d.Cold.Churn()
	writeJSON(w, struct {
		Tables []tbl `json:"tables"`
	}{Tables: []tbl{
		{Name: "reservations", Churn: hotW, Pages: hotP, Reclaim: hs.ReclaimableBytes},
		{Name: "catalog", Churn: coldW, Pages: coldP, Reclaim: cs.ReclaimableBytes},
	}})
}

func (s *Server) setFill(w http.ResponseWriter, r *http.Request) {
	pct, err := strconv.Atoi(r.URL.Query().Get("pct"))
	if err != nil || pct < 10 || pct > 95 {
		http.Error(w, "pct must be 10..95", 400)
		return
	}
	s.d.SetFillPercent(pct)
	writeJSON(w, map[string]int{"fillPercent": pct})
}

func (s *Server) doCompact(w http.ResponseWriter, r *http.Request) {
	tb := s.table(r.URL.Query().Get("table"))
	res := tb.CompactBatch(1 << 20)
	key := r.URL.Query().Get("table")
	if key != "cold" {
		key = "hot"
	}
	s.d.RecordCompaction(key, res, "manual")
	writeJSON(w, res)
}

func (s *Server) compaction(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("table")
	if key != "cold" {
		key = "hot"
	}
	hist := s.d.CompactionHistory(key)
	type point struct {
		At           int64 `json:"at"`
		Reclaimed    int   `json:"reclaimed"`
		Dropped      int   `json:"dropped"`
		Pages        int   `json:"pages"`
		Consolidated int   `json:"consolidated"`
	}
	out := make([]point, 0, len(hist))
	for _, h := range hist {
		out = append(out, point{
			At:           h.At.UnixMilli(),
			Reclaimed:    h.Result.Reclaimed,
			Dropped:      h.Result.Dropped,
			Pages:        h.Result.Pages,
			Consolidated: h.Result.Consolidated,
		})
	}
	writeJSON(w, out)
}

// indexGrowth returns the live index size history sampled by the UI poller.
func (s *Server) indexGrowth(w http.ResponseWriter, r *http.Request) {
	growth, names := s.d.Growth()
	writeJSON(w, map[string]any{
		"tables": growth,
		"index":  names,
	})
}

func (s *Server) fillCompare(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.d.FillComparison())
}

// Addr renders a listener description for logs.
func Addr(port int) string { return fmt.Sprintf("http://127.0.0.1:%d", port) }
