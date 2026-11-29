package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"teledrive/internal/db"
	"teledrive/internal/telegram"
)

func (s *Server) handleListSnapshots(w http.ResponseWriter, r *http.Request) {
	if s.tg() == nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]telegram.SnapshotInfo{})
		return
	}

	var snapshots []telegram.SnapshotInfo
	err := s.tg().Run(r.Context(), func(runCtx context.Context) error {
		if err := s.tg().EnsureStorageChannel(runCtx); err != nil {
			return err
		}
		var err error
		snapshots, err = s.tg().ListSnapshots(runCtx)
		return err
	})

	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to list snapshots: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if snapshots == nil {
		snapshots = []telegram.SnapshotInfo{}
	}
	_ = json.NewEncoder(w).Encode(snapshots)
}

func (s *Server) handleCreateSnapshot(w http.ResponseWriter, r *http.Request) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	s.dbMu.RLock()
	gzPath, err := s.db.CreateSnapshot()
	s.dbMu.RUnlock()
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to create snapshot: %v", err), http.StatusInternalServerError)
		return
	}
	defer os.Remove(gzPath)

	if s.tg() == nil {
		http.Error(w, "Telegram MTProto client is not configured", http.StatusBadRequest)
		return
	}

	var msgID int
	err = s.tg().Run(r.Context(), func(runCtx context.Context) error {
		if err := s.tg().EnsureStorageChannel(runCtx); err != nil {
			return err
		}
		var err error
		msgID, err = s.tg().UploadSnapshot(runCtx, gzPath, s.limiter)
		return err
	})

	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to upload snapshot: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"message_id": msgID,
		"message":    "Snapshot created, uploaded to Storage Channel, and retention applied",
	})
}

func (s *Server) handleRestoreSnapshot(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	msgID, err := strconv.Atoi(idStr)
	if err != nil || msgID <= 0 {
		http.Error(w, "Invalid snapshot ID", http.StatusBadRequest)
		return
	}

	if s.tg() == nil {
		http.Error(w, "Telegram MTProto client is not configured", http.StatusBadRequest)
		return
	}

	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	// Restore replaces the database FILE. Nothing may hold a write against the
	// old handle while that happens, and every consumer (music store, Telegram
	// session storage, upload worker) must see the new one afterwards — which
	// is why the handle is swapped in place via Reopen rather than replaced in
	// this struct alone.
	s.dbMu.Lock()
	defer s.dbMu.Unlock()

	err = s.tg().Run(r.Context(), func(runCtx context.Context) error {
		if err := s.tg().EnsureStorageChannel(runCtx); err != nil {
			return err
		}
		return s.tg().RestoreSnapshotByID(runCtx, msgID, s.cfg.DBPath)
	})
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to restore snapshot: %v", err), http.StatusInternalServerError)
		return
	}

	// Reopen swaps the live handle, so the rest of the server (and the worker
	// goroutines already running) continue against the restored data.
	if reopenErr := s.db.Reopen(); reopenErr != nil {
		http.Error(w, fmt.Sprintf("Restore succeeded but failed to reopen DB: %v", reopenErr), http.StatusInternalServerError)
		return
	}

	// The restored database carries the Telegram session that was linked when
	// the snapshot was taken. This process may have started without one (that
	// is how a fresh region boots, for example), so activate it now.
	s.activateRestoredAccount(r)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success": true,
		"message": fmt.Sprintf("Database successfully restored from snapshot message %d", msgID),
		"telegram": s.tg() != nil,
	})
}

// activateRestoredAccount brings the account stored in the restored database
// online, when this process does not already have one.
func (s *Server) activateRestoredAccount(r *http.Request) {
	if s.onTelegramLinked == nil || s.tg() != nil {
		return
	}
	if session, err := s.db.GetSetting("telegram_session"); err != nil || session == "" {
		return
	}
	// The request context dies with the response, but the client must outlive
	// it; WithoutCancel keeps the values (none needed here) without the
	// deadline that would kill the session a moment after the reply is sent.
	mgr := s.onTelegramLinked(context.WithoutCancel(r.Context()))
	if mgr != nil {
		s.SetTelegram(mgr)
	}
}

func (s *Server) handleDownloadSnapshot(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	msgID, err := strconv.Atoi(idStr)
	if err != nil || msgID <= 0 {
		http.Error(w, "Invalid snapshot ID", http.StatusBadRequest)
		return
	}

	if s.tg() == nil {
		http.Error(w, "Telegram MTProto client is not configured", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"teledrive-snapshot-%d.db.gz\"", msgID))

	err = s.tg().Run(r.Context(), func(runCtx context.Context) error {
		if err := s.tg().EnsureStorageChannel(runCtx); err != nil {
			return err
		}
		return s.tg().DownloadSnapshotByID(runCtx, msgID, w)
	})

	if err != nil {
		// If headers were already written, http.Error won't do much, but log error
		fmt.Printf("Error downloading snapshot %d: %v\n", msgID, err)
	}
}

func (s *Server) handleDeleteSnapshot(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	msgID, err := strconv.Atoi(idStr)
	if err != nil || msgID <= 0 {
		http.Error(w, "Invalid snapshot ID", http.StatusBadRequest)
		return
	}

	if s.tg() == nil {
		http.Error(w, "Telegram MTProto client is not configured", http.StatusBadRequest)
		return
	}

	err = s.tg().Run(r.Context(), func(runCtx context.Context) error {
		if err := s.tg().EnsureStorageChannel(runCtx); err != nil {
			return err
		}
		return s.tg().DeleteSnapshotByID(runCtx, msgID)
	})

	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to delete snapshot: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUploadRestoreSnapshot(w http.ResponseWriter, r *http.Request) {
	// 50 MB max
	if err := r.ParseMultipartForm(50 << 20); err != nil {
		http.Error(w, "File too large or invalid multipart form", http.StatusBadRequest)
		return
	}

	file, _, err := r.FormFile("snapshot")
	if err != nil {
		http.Error(w, "Missing 'snapshot' file field", http.StatusBadRequest)
		return
	}
	defer file.Close()

	tempGz := filepath.Join(os.TempDir(), fmt.Sprintf("uploaded-restore-%d.db.gz", os.Getpid()))
	defer os.Remove(tempGz)

	dst, err := os.Create(tempGz)
	if err != nil {
		http.Error(w, "Failed to create temp file", http.StatusInternalServerError)
		return
	}
	if _, err := io.Copy(dst, file); err != nil {
		dst.Close()
		http.Error(w, "Failed to save uploaded snapshot", http.StatusInternalServerError)
		return
	}
	dst.Close()

	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	s.dbMu.Lock()
	defer s.dbMu.Unlock()

	if err := db.RestoreFromGzip(tempGz, s.cfg.DBPath); err != nil {
		// RestoreFromGzip writes the file; a failure may leave it half-written,
		// so reopen whatever is there before reporting, to keep the server able
		// to answer at all.
		_ = s.db.Reopen()
		http.Error(w, fmt.Sprintf("Decompress and restore failed: %v", err), http.StatusInternalServerError)
		return
	}

	// Same in-place swap as the Telegram-snapshot path: every consumer of the
	// database keeps working against the restored file.
	if err := s.db.Reopen(); err != nil {
		http.Error(w, fmt.Sprintf("Failed to reopen restored database: %v", err), http.StatusInternalServerError)
		return
	}

	// An uploaded snapshot can also be the first thing a fresh instance sees,
	// so bring the account it carries online.
	s.activateRestoredAccount(r)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success":  true,
		"message":  "Local database snapshot restored successfully",
		"telegram": s.tg() != nil,
	})
}
