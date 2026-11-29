package web

import (
	"encoding/json"
	"net/http"
	"time"

	"teledrive/internal/telegram"
	"teledrive/internal/update"
)

// loginRoutes exposes the browser login wizard. These endpoints are behind
// authMiddleware: an operator signs in with the admin password first, then
// links a Telegram account. That order also means the wizard cannot be
// driven by anyone who has not proven they hold the dashboard password.
func (s *Server) loginRoutes() {
	s.mux.HandleFunc("GET /api/login/status", s.authMiddleware(s.handleLoginStatus))
	s.mux.HandleFunc("POST /api/login/send_code", s.authMiddleware(s.handleLoginSendCode))
	s.mux.HandleFunc("POST /api/login/sign_in", s.authMiddleware(s.handleLoginSignIn))
	s.mux.HandleFunc("POST /api/login/password", s.authMiddleware(s.handleLoginPassword))
}

func (s *Server) handleLoginStatus(w http.ResponseWriter, r *http.Request) {
	state, phone, errText := s.wizard.State()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"state":         state,
		"phone":         phone,
		"error":         errText,
		"linked":        s.tg != nil,
		"needs_restart": state == telegram.LoginStateAuthorized,
	})
}

func (s *Server) handleLoginSendCode(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AppID   int    `json:"app_id"`
		AppHash string `json:"app_hash"`
		Phone   string `json:"phone"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	hint, err := s.wizard.SendCode(r.Context(), body.AppID, body.AppHash, body.Phone)
	if err != nil {
		writeLoginResult(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeLoginResult(w, http.StatusOK, map[string]any{"state": telegram.LoginStateCodeSent, "hint": hint})
}

func (s *Server) handleLoginSignIn(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	state, err := s.wizard.SignIn(r.Context(), body.Code)
	if err != nil {
		writeLoginResult(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeLoginResult(w, http.StatusOK, map[string]any{"state": state, "needs_restart": state == telegram.LoginStateAuthorized})
	if state == telegram.LoginStateAuthorized {
		s.restartSoon()
	}
}

func (s *Server) handleLoginPassword(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}
	state, err := s.wizard.SubmitPassword(r.Context(), body.Password)
	if err != nil {
		writeLoginResult(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeLoginResult(w, http.StatusOK, map[string]any{"state": state, "needs_restart": true})
	s.restartSoon()
}

// restartSoon replaces the process so the MTProto client starts with the new
// session. RestartServer re-executes the binary with the same arguments and
// environment, so a hosted instance comes back linked.
func (s *Server) restartSoon() {
	go func() {
		// Let the HTTP response flush before the process is replaced.
		time.Sleep(time.Second)
		_ = update.RestartServer()
	}()
}

func writeLoginResult(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
