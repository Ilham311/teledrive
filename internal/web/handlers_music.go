package web

import (
	"encoding/json"
	"net/http"

	"teledrive/internal/music"
)

// MusicAPI exposes enqueue + status for the auto music pipeline.
type MusicAPI struct {
	Worker   *music.Worker
	Watcher  *music.Watcher
	Store    *music.Store
	Enabled  func() bool
	EngineOK func() (bool, string) // (ready, reason)
	Audit    func() []string       // credential health (never the secrets)
}

// NewMusicAPI builds the music API bundle; used by the server bootstrap
// and tests.
func NewMusicAPI(worker *music.Worker, watcher *music.Watcher, store *music.Store,
	enabled func() bool, engineOK func() (bool, string), audit func() []string) *MusicAPI {
	return &MusicAPI{
		Worker: worker, Watcher: watcher, Store: store,
		Enabled: enabled, EngineOK: engineOK, Audit: audit,
	}
}

func (s *Server) musicRoutes() {
	s.mux.HandleFunc("GET /api/music/status", s.authMiddleware(s.handleMusicStatus))
	s.mux.HandleFunc("POST /api/music/submit", s.authMiddleware(s.handleMusicSubmit))
	s.mux.HandleFunc("GET /api/music/jobs", s.authMiddleware(s.handleMusicJobs))
	s.mux.HandleFunc("PATCH /api/music/autowatch", s.authMiddleware(s.handleMusicAutoWatch))
}

func (s *Server) handleMusicStatus(w http.ResponseWriter, r *http.Request) {
	m := s.musicAPI
	if m == nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"enabled": false, "autowatch": false,
			"note": "music feature not enabled (TELEDRIVE_MUSIC_ENABLED)",
		})
		return
	}
	stats, err := m.Store.Stats(r.Context())
	autowatch := false
	if m.Watcher != nil {
		autowatch = m.Watcher.Enabled()
	}
	out := map[string]any{
		"enabled":   m.Enabled(),
		"autowatch": autowatch,
		"stats":     stats,
	}
	if err != nil {
		out["stats_error"] = err.Error()
	}
	ok, why := false, "engine not configured"
	if m.EngineOK != nil {
		ok, why = m.EngineOK()
	}
	var audit []string
	if m.Audit != nil {
		audit = m.Audit()
	}
	out["engine"] = map[string]any{"ready": ok, "why": why, "audit": audit}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *Server) handleMusicSubmit(w http.ResponseWriter, r *http.Request) {
	m := s.musicAPI
	if m == nil || m.Worker == nil {
		http.Error(w, "music feature is not enabled on this instance", http.StatusServiceUnavailable)
		return
	}
	var body struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.URL == "" {
		http.Error(w, `body must be {"url": "https://..."}`, http.StatusBadRequest)
		return
	}
	ok, why := false, "engine not configured"
	if m.EngineOK != nil {
		ok, why = m.EngineOK()
	}
	if !ok {
		http.Error(w, "music engine not ready: "+why, http.StatusServiceUnavailable)
		return
	}
	job, err := m.Worker.Submit(r.Context(), body.URL, "web")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(job)
}

func (s *Server) handleMusicJobs(w http.ResponseWriter, r *http.Request) {
	m := s.musicAPI
	if m == nil || m.Store == nil {
		http.Error(w, "music feature is not enabled on this instance", http.StatusServiceUnavailable)
		return
	}
	jobs, err := m.Store.ListJobs(r.Context(), 50)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if jobs == nil {
		jobs = []*music.Job{} // encode [] not null so the UI never trips on it
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(jobs)
}

func (s *Server) handleMusicAutoWatch(w http.ResponseWriter, r *http.Request) {
	m := s.musicAPI
	if m == nil || m.Watcher == nil {
		http.Error(w, "auto-watch is not wired on this instance", http.StatusServiceUnavailable)
		return
	}
	var body struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Enabled == nil {
		http.Error(w, `body must be {"enabled": true|false}`, http.StatusBadRequest)
		return
	}
	m.Watcher.SetEnabled(*body.Enabled)
	// Non-fatal: the in-memory toggle already took effect; persistence only
	// carries it across restarts.
	_ = m.Store.SetAutoWatchPersistent(*body.Enabled)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "autowatch": *body.Enabled})
}
