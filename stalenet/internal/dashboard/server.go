// Package dashboard serves the single-page visualization and its JSON API.
// Everything is embedded; there are no external CDN dependencies.
package dashboard

import (
	"embed"
	"encoding/json"
	"net/http"
	"strconv"

	"stalenet/internal/events"
	"stalenet/internal/simulator"
	"stalenet/internal/store"
)

//go:embed static/*
var staticFS embed.FS

type Server struct {
	st   *store.Store
	sink *events.Sink
	run  *simulator.Runner
	mux  *http.ServeMux
}

func New(st *store.Store, sink *events.Sink, run *simulator.Runner) *Server {
	s := &Server{st: st, sink: sink, run: run, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /", s.index)
	s.mux.HandleFunc("GET /api/topology", s.handleTopology)
	s.mux.HandleFunc("GET /api/phases", s.handlePhases)
	s.mux.HandleFunc("GET /api/phase", s.handlePhase)
	s.mux.HandleFunc("GET /api/errors", s.handleErrors)
	s.mux.HandleFunc("GET /api/advice", s.handleAdvice)
	s.mux.HandleFunc("GET /api/status", s.handleStatus)
	s.mux.HandleFunc("GET /api/events/stream", s.handleStream)
	s.mux.HandleFunc("POST /api/run", s.handleRun)
}

func (s *Server) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, s.mux)
}

func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	data, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleTopology(w http.ResponseWriter, r *http.Request) {
	ups, tc := s.st.Topology()
	writeJSON(w, map[string]any{"upstreams": ups, "traffic": tc, "advice": s.run.Advice()})
}

func (s *Server) handlePhases(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.st.Phases())
}

func (s *Server) handlePhase(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	p := s.st.Phase(name)
	if p == nil {
		http.Error(w, "unknown phase", 404)
		return
	}
	writeJSON(w, p)
}

func (s *Server) handleErrors(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	if n <= 0 || n > 2000 {
		n = 200
	}
	writeJSON(w, s.st.RecentErrors(n))
}

func (s *Server) handleAdvice(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.run.Advice())
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	running, phase := s.run.Running()
	writeJSON(w, map[string]any{"running": running, "phase": phase, "latestSeq": s.sink.LatestSeq()})
}

// handleStream is a Server-Sent-Events feed of raw ground-truth events.
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	_, ch, cancel := s.sink.Subscribe()
	defer cancel()
	for {
		select {
		case <-r.Context().Done():
			return
		case e, ok := <-ch:
			if !ok {
				return
			}
			b, _ := json.Marshal(e)
			if _, err := w.Write([]byte("data: " + string(b) + "\n\n")); err != nil {
				return
			}
			fl.Flush()
		}
	}
}

// handleRun triggers a phase asynchronously: name=baseline|probe|recommended|retry-safe|retry-naive
func (s *Server) handleRun(w http.ResponseWriter, r *http.Request) {
	running, _ := s.run.Running()
	if running {
		http.Error(w, "a phase is already running", 409)
		return
	}
	name := r.URL.Query().Get("name")
	go s.run.RunNamed(name)
	writeJSON(w, map[string]string{"started": name})
}
