package web

import (
	"context"
	"encoding/json"
	"net/http"

	"teledrive/internal/telegram"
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
		"state":  state,
		"phone":  phone,
		"error":  errText,
		"linked": s.tg() != nil,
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
	if state == telegram.LoginStateAuthorized {
		s.activateAfterLogin(r.Context())
	}
	writeLoginResult(w, http.StatusOK, map[string]any{"state": state})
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
	if state == telegram.LoginStateAuthorized {
		s.activateAfterLogin(r.Context())
	}
	writeLoginResult(w, http.StatusOK, map[string]any{"state": state})
}

// activateAfterLogin brings the MTProto client up inside this process.
//
// It must not restart the process: the replacement would race the old one for
// the listening port (the platform forwards to one fixed port, so the loser
// exits with "address already in use") and the dashboard would drop exactly
// when the operator expects to land in it.
func (s *Server) activateAfterLogin(ctx context.Context) {
	if s.onTelegramLinked == nil {
		return
	}
	mgr := s.onTelegramLinked(ctx)
	if mgr == nil {
		return
	}
	s.SetTelegram(mgr)
}

func writeLoginResult(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
