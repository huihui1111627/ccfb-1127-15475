package server_test

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"pagetable/internal/demo"
	"pagetable/internal/server"
	"pagetable/web"
)

func TestEndpoints(t *testing.T) {
	d := demo.New(demo.DefaultOptions())
	defer d.Stop()
	h := server.New(d).Handler(web.FS)
	srv := httptest.NewServer(h)
	defer srv.Close()

	for _, ep := range []string{
		"/api/overview", "/api/pages?table=hot", "/api/pages?table=cold",
		"/api/page?table=hot&id=0", "/api/row?table=hot&pk=1",
		"/api/indexes/growth", "/api/fill-compare",
		"/api/latency", "/api/chains?table=hot", "/api/scheduler",
		"/api/compaction?table=hot", "/api/report", "/api/stats",
	} {
		resp, err := srv.Client().Get(srv.URL + ep)
		if err != nil {
			t.Fatalf("%s: %v", ep, err)
		}
		if resp.StatusCode != 200 {
			t.Fatalf("%s: status %d", ep, resp.StatusCode)
		}
		var v any
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			t.Fatalf("%s: bad json: %v", ep, err)
		}
		resp.Body.Close()
	}
	// Page beyond the end is a 404.
	if resp, _ := srv.Client().Get(srv.URL + "/api/page?table=hot&id=99999"); resp.StatusCode != 404 {
		t.Fatalf("missing page status = %d", resp.StatusCode)
	}
	// Compaction endpoint runs.
	resp, err := srv.Client().Post(srv.URL+"/api/compact?table=hot", "application/json", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("compact: %v %v", err, resp)
	}
	resp.Body.Close()
}
