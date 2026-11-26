// Package web 提供实验结果的 HTTP API 与单页可视化界面（go:embed 内嵌，无外部依赖）。
package web

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"strconv"
)

//go:embed static/*
var staticFS embed.FS

type Snapshot struct {
	Phases          []string        `json:"phases"`
	Running         bool            `json:"running"`
	CurrentPhase    string          `json:"currentPhase"`
	Topology        any             `json:"topology"`
	Stats           any             `json:"stats"` // map[phase] -> {stats, confusion, predictions, postSafety, verdicts}
	Recommendations map[string]any  `json:"recommendations"`
}

// EventSource 允许 /api/events 按条件查询原始事件。
type EventSource interface {
	Query(phase, upstream, kind string, limit int) []any
}

type Server struct {
	mux    *http.ServeMux
	get    func() Snapshot
	events EventSource
}

func NewServer(get func() Snapshot) *Server {
	return NewServerWithEvents(get, nil)
}

func NewServerWithEvents(get func() Snapshot, es EventSource) *Server {
	s := &Server{mux: http.NewServeMux(), get: get, events: es}
	s.mux.HandleFunc("/api/snapshot", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(get())
	})
	s.mux.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if s.events == nil {
			_ = json.NewEncoder(w).Encode([]any{})
			return
		}
		q := r.URL.Query()
		limit := 500
		if n := q.Get("limit"); n != "" {
			if v, err := strconv.Atoi(n); err == nil && v > 0 && v <= 10000 {
				limit = v
			}
		}
		_ = json.NewEncoder(w).Encode(s.events.Query(q.Get("phase"), q.Get("upstream"), q.Get("kind"), limit))
	})
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// 用 fs.Sub 剥掉 embed 的 static/ 前缀，使根路径直接命中 index.html
		sub, err := fs.Sub(staticFS, "static")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		http.FileServer(http.FS(sub)).ServeHTTP(w, r)
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, s.mux)
}
