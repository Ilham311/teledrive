package telegram

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"teledrive/internal/db"
)

type ClientManager struct {
	client    *telegram.Client
	api       *tg.Client
	db        *db.DB
	appID     int
	appHash   string
	secretKey string
	storage   *EncryptedSessionStorage
	watcher   *Watcher

	// runMu guards the single event loop this manager is allowed to own.
	// gotd rejects a second Client.Run on the same client by closing it, so
	// a second caller must borrow the live session instead.
	runMu   sync.Mutex
	running bool
	closed  bool
	readyCh chan struct{}

	mu                  sync.Mutex
	channelID           int64
	accessHash          int64
	configuredChannelID int64
}

// NewClientManager configures a new MTProto client instance with Safe Mode client headers.
func NewClientManager(database *db.DB, appID int, appHash, secretKey string) *ClientManager {
	storage := NewEncryptedSessionStorage(database, secretKey)
	watcher := NewWatcher()

	// Organic client fingerprinting per ToS safe mode
	device := telegram.DeviceConfig{
		DeviceModel:    "PC 64bit",
		SystemVersion:  "Linux/x86_64",
		AppVersion:     "5.0.0",
		LangCode:       "en",
		SystemLangCode: "en",
	}

	// Installing an UpdateHandler is what makes gotd poll updates at all:
	// with no handler the client runs in NoUpdates mode, so the music
	// autopilot (which needs to see chat messages) could never fire. This
	// therefore enables the update stream for every instance; registered
	// listeners decide what to do with it, and with none registered the
	// handler is a cheap no-op. Listeners register via Watcher() before Run.
	client := telegram.NewClient(appID, appHash, telegram.Options{
		SessionStorage: storage,
		Device:         device,
		UpdateHandler:  telegram.UpdateHandlerFunc(watcher.Handle),
	})

	return &ClientManager{
		client:    client,
		api:       tg.NewClient(client),
		db:        database,
		appID:     appID,
		appHash:   appHash,
		secretKey: secretKey,
		storage:   storage,
		watcher:   watcher,
	}
}

// Watcher returns the update lister hub; features register listeners here
// before the client's Run loop starts.
func (m *ClientManager) Watcher() *Watcher {
	return m.watcher
}

// Client returns the underlying gotd telegram.Client.
func (m *ClientManager) Client() *telegram.Client {
	return m.client
}

// API returns the raw tg.Client for MTProto RPC calls.
func (m *ClientManager) API() *tg.Client {
	return m.api
}

// Run executes f against the account.
//
// Exactly one caller owns the gotd event loop (the background runner, or the
// first caller when none exists yet). Everyone else borrows that session:
// starting a second Client.Run closes the client, which silently kills the
// linked account until the process restarts.
func (m *ClientManager) Run(ctx context.Context, f func(ctx context.Context) error) error {
	m.runMu.Lock()
	if m.running {
		ready := m.readyCh
		m.runMu.Unlock()
		// Wait for the loop to be live before touching the API; before that
		// the session is not authorized and calls would fail confusingly.
		select {
		case <-ready:
			return f(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.closed {
		m.runMu.Unlock()
		return fmt.Errorf("telegram client is closed; restart to reconnect")
	}
	m.running = true
	m.readyCh = make(chan struct{})
	ready := m.readyCh
	m.runMu.Unlock()

	closeOnce := sync.OnceFunc(func() { close(ready) })
	err := m.client.Run(ctx, func(runCtx context.Context) error {
		closeOnce()
		return f(runCtx)
	})
	closeOnce()

	m.runMu.Lock()
	m.running = false
	if ctx.Err() == nil {
		// The loop ended on its own: the session is gone and gotd will not
		// run this client again. Record it so callers get a clear error
		// instead of a hang.
		m.closed = true
	}
	m.runMu.Unlock()
	return err
}

// SetStorageChannel caches the active storage channel credentials.
func (m *ClientManager) SetStorageChannel(channelID, accessHash int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.channelID = channelID
	m.accessHash = accessHash
}

// SetConfiguredChannelID sets an explicit storage channel ID from configuration or env var.
func (m *ClientManager) SetConfiguredChannelID(channelID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.configuredChannelID = channelID
}

// SetDB updates the database reference (e.g. after snapshot restoration).
func (m *ClientManager) SetDB(database *db.DB) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.db = database
}

// StorageChannel returns the active storage channel channel_id and access_hash.
func (m *ClientManager) StorageChannel() (int64, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.channelID == 0 {
		return 0, 0, fmt.Errorf("storage channel not initialized")
	}
	return m.channelID, m.accessHash, nil
}

// AccountInfo holds metadata about the connected Telegram user and active storage channel.
type AccountInfo struct {
	Authorized bool   `json:"authorized"`
	ID         int64  `json:"id,omitempty"`
	FirstName  string `json:"first_name,omitempty"`
	LastName   string `json:"last_name,omitempty"`
	Username   string `json:"username,omitempty"`
	Phone      string `json:"phone,omitempty"`
	ChannelID  int64  `json:"channel_id,omitempty"`
}

// GetAccountInfo returns the authorization status and user profile of the current Telegram session.
func (m *ClientManager) GetAccountInfo(ctx context.Context) (*AccountInfo, error) {
	sessionStr, err := m.db.GetSetting("telegram_session")
	if err != nil || sessionStr == "" {
		return &AccountInfo{Authorized: false}, nil
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	status, err := m.client.Auth().Status(timeoutCtx)
	if err != nil || !status.Authorized {
		return &AccountInfo{Authorized: false}, nil
	}

	info := &AccountInfo{
		Authorized: true,
	}
	if status.User != nil {
		info.ID = status.User.ID
		info.FirstName = status.User.FirstName
		info.LastName = status.User.LastName
		info.Username = status.User.Username
		info.Phone = status.User.Phone
	}

	m.mu.Lock()
	info.ChannelID = m.channelID
	m.mu.Unlock()

	return info, nil
}

// Disconnect revokes the active MTProto session on Telegram and clears local session credentials.
func (m *ClientManager) Disconnect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Attempt graceful remote MTProto session revocation if session exists
	if sessionStr, err := m.db.GetSetting("telegram_session"); err == nil && sessionStr != "" {
		timeoutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if status, err := m.client.Auth().Status(timeoutCtx); err == nil && status.Authorized {
			_, _ = m.api.AuthLogOut(timeoutCtx)
		}
	}

	// 2. Wipe local session and storage channel settings from SQLite
	_ = m.db.DeleteSetting("telegram_session")
	_ = m.db.DeleteSetting("storage_channel_id")
	_ = m.db.DeleteSetting("storage_channel_hash")

	// 3. Clear in-memory active channel state
	m.channelID = 0
	m.accessHash = 0
	return nil
}
