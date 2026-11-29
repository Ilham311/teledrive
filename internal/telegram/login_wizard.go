package telegram

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"teledrive/internal/db"
)

// Login wizard states. The wizard is a small state machine driven from the
// browser so an account can be linked on a hosted instance, where there is no
// terminal to run `teledrive login` in.
const (
	LoginStateIdle           = "idle"
	LoginStateCodeSent       = "code_sent"
	LoginStatePasswordNeeded = "password_needed"
	LoginStateAuthorized     = "authorized"
	LoginStateFailed         = "failed"
)

// loginTimeout bounds how long an unfinished wizard stays usable. Telegram
// expires a login code on its own schedule; this only retires a stale wizard.
const loginTimeout = 10 * time.Minute

// LoginWizard walks an operator through phone -> code -> 2FA password, from
// the web UI. One attempt is kept in memory at a time; starting again
// replaces it.
//
// Each step runs its own short-lived client because the HTTP request carrying
// the code cannot share a session with the request that asked for it. That is
// safe because the auth key lives in EncryptedSessionStorage (SQLite), so the
// follow-up SignIn resumes the same MTProto session.
type LoginWizard struct {
	db        *db.DB
	secretKey string
	storage   *EncryptedSessionStorage

	mu        sync.Mutex
	manager   *ClientManager
	provider  func(context.Context) *ClientManager
	state     string
	phone     string
	codeHash  string
	appID     int
	appHash   string
	errText   string
	startedAt time.Time
}

// NewLoginWizard builds a wizard bound to a database and secret key. It needs
// no Telegram credentials up front: the first step records them.
func NewLoginWizard(database *db.DB, secretKey string) *LoginWizard {
	return &LoginWizard{
		db:        database,
		secretKey: secretKey,
		storage:   NewEncryptedSessionStorage(database, secretKey),
		state:     LoginStateIdle,
	}
}

// SetManagerProvider installs a factory used to bring a client up after a
// successful login. It is a provider, not a fixed value, because the client
// does not exist yet when the wizard is constructed.
func (w *LoginWizard) SetManagerProvider(fn func(context.Context) *ClientManager) {
	w.provider = fn
}

// SetManager gives the wizard the process's client manager, so a successful
// login can bind the storage channel in the same session instead of relying
// on the restarted process to create it.
func (w *LoginWizard) SetManager(m *ClientManager) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.manager = m
}

// State reports the current step and the last error, retiring a stale attempt.
func (w *LoginWizard) State() (state, phone, errText string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if (w.state == LoginStateCodeSent || w.state == LoginStatePasswordNeeded) &&
		time.Since(w.startedAt) > loginTimeout {
		w.state = LoginStateIdle
		w.phone = ""
		w.codeHash = ""
		w.errText = "login code expired; start again"
	}
	return w.state, w.phone, w.errText
}

func (w *LoginWizard) setState(state string) {
	w.mu.Lock()
	w.state = state
	w.startedAt = time.Now()
	if state != LoginStateFailed {
		w.errText = ""
	}
	w.mu.Unlock()
}

func (w *LoginWizard) fail(err error) error {
	w.mu.Lock()
	w.state = LoginStateFailed
	w.errText = err.Error()
	w.mu.Unlock()
	return err
}

// client builds a client sharing the wizard's encrypted session storage, so
// every step continues the same Telegram session.
func (w *LoginWizard) client(appID int, appHash string) *telegram.Client {
	return telegram.NewClient(appID, appHash, telegram.Options{
		SessionStorage: w.storage,
	})
}

// normalizePhone strips spaces, dashes and brackets and requires a leading +.
func normalizePhone(raw string) (string, error) {
	p := strings.NewReplacer(" ", "", "-", "", "(", "", ")", "").Replace(strings.TrimSpace(raw))
	if !strings.HasPrefix(p, "+") || len(p) < 8 {
		return "", fmt.Errorf("phone must be in international format, e.g. +628123456789")
	}
	return p, nil
}

// SendCode validates and stores the app credentials, then asks Telegram to
// send a login code to phone.
func (w *LoginWizard) SendCode(ctx context.Context, appID int, appHash, phone string) (string, error) {
	if appID == 0 || appHash == "" {
		return "", w.fail(errors.New("Telegram App ID and App Hash are required (get them from my.telegram.org)"))
	}
	p, err := normalizePhone(phone)
	if err != nil {
		return "", w.fail(err)
	}

	// Persist the credentials: the server reads them from the database on its
	// next start, so a linked instance comes back with its client configured.
	_ = w.db.SetSetting("telegram_app_id", strconv.Itoa(appID))
	_ = w.db.SetSetting("telegram_app_hash", appHash)

	cl := w.client(appID, appHash)
	var hash, hint string
	runErr := cl.Run(ctx, func(runCtx context.Context) error {
		sent, err := cl.Auth().SendCode(runCtx, p, auth.SendCodeOptions{})
		if err != nil {
			return err
		}
		sc, ok := sent.(*tg.AuthSentCode)
		if !ok {
			return errors.New("Telegram returned an unexpected code type")
		}
		hash = sc.PhoneCodeHash
		switch sc.NextType.(type) {
		case *tg.AuthCodeTypeSMS, *tg.AuthCodeTypeFragmentSMS:
			hint = "code sent by SMS"
		case *tg.AuthCodeTypeCall:
			hint = "Telegram will call you with the code"
		case *tg.AuthCodeTypeFlashCall:
			hint = "Telegram will flash-call you with the code"
		case *tg.AuthCodeTypeMissedCall:
			hint = "Telegram will call and hang up; the last digits are your code"
		default:
			hint = "code sent in the Telegram app"
		}
		if hash == "" {
			return errors.New("Telegram did not return a code hash")
		}
		return nil
	})
	if runErr != nil {
		return "", w.fail(fmt.Errorf("%s", readableAuthError(runErr)))
	}

	w.mu.Lock()
	w.phone, w.codeHash = p, hash
	w.appID, w.appHash = appID, appHash
	w.mu.Unlock()
	w.setState(LoginStateCodeSent)
	return hint, nil
}

// SignIn submits the code. It returns LoginStatePasswordNeeded when the
// account has 2FA enabled, otherwise LoginStateAuthorized.
func (w *LoginWizard) SignIn(ctx context.Context, code string) (string, error) {
	w.mu.Lock()
	phone, codeHash, appID, appHash := w.phone, w.codeHash, w.appID, w.appHash
	w.mu.Unlock()

	if phone == "" || codeHash == "" {
		return "", w.fail(errors.New("no login in progress: request a code first"))
	}
	code = strings.TrimSpace(code)
	if code == "" {
		return "", w.fail(errors.New("verification code is required"))
	}

	cl := w.client(appID, appHash)
	var needPassword bool
	runErr := cl.Run(ctx, func(runCtx context.Context) error {
		_, err := cl.Auth().SignIn(runCtx, phone, code, codeHash)
		if errors.Is(err, auth.ErrPasswordAuthNeeded) {
			needPassword = true
			return nil
		}
		return err
	})
	if runErr != nil {
		return "", w.fail(fmt.Errorf("%s", readableAuthError(runErr)))
	}

	if needPassword {
		w.setState(LoginStatePasswordNeeded)
		return LoginStatePasswordNeeded, nil
	}
	w.bindStorageChannel(ctx)
	w.setState(LoginStateAuthorized)
	return LoginStateAuthorized, nil
}

// bindStorageChannel runs the normal channel onboarding inside the session
// that just signed in: the restarted process starts with a client but no
// channel binding, and an unbound channel means uploads queue forever.
func (w *LoginWizard) bindStorageChannel(ctx context.Context) {
	w.mu.Lock()
	mgr, provider := w.manager, w.provider
	w.mu.Unlock()
	if mgr == nil && provider != nil {
		mgr = provider(ctx)
		w.SetManager(mgr)
	}
	if mgr == nil {
		return
	}
	if err := mgr.Run(ctx, func(runCtx context.Context) error {
		return mgr.EnsureStorageChannel(runCtx)
	}); err != nil {
		// Not fatal: the account is linked, and the server retries on start.
		fmt.Printf("login: storage channel not bound yet: %v\n", err)
	}
}

// SubmitPassword completes a 2FA-protected login.
func (w *LoginWizard) SubmitPassword(ctx context.Context, password string) (string, error) {
	w.mu.Lock()
	appID, appHash := w.appID, w.appHash
	w.mu.Unlock()

	if password == "" {
		return "", w.fail(errors.New("2FA password is required"))
	}
	if appID == 0 || appHash == "" {
		return "", w.fail(errors.New("no login in progress: request a code first"))
	}

	cl := w.client(appID, appHash)
	runErr := cl.Run(ctx, func(runCtx context.Context) error {
		_, err := cl.Auth().Password(runCtx, password)
		return err
	})
	if runErr != nil {
		return "", w.fail(fmt.Errorf("2FA password rejected: %s", readableAuthError(runErr)))
	}
	w.bindStorageChannel(ctx)
	w.setState(LoginStateAuthorized)
	return LoginStateAuthorized, nil
}

// readableAuthError turns the common Telegram auth errors into something an
// operator can act on, rather than raw RPC text.
func readableAuthError(err error) string {
	switch {
	case tgerr.Is(err, "PHONE_CODE_INVALID"):
		return "wrong verification code"
	case tgerr.Is(err, "PHONE_CODE_EXPIRED"):
		return "verification code expired; request a new one"
	case tgerr.Is(err, "PHONE_NUMBER_INVALID"):
		return "invalid phone number"
	case tgerr.Is(err, "PHONE_NUMBER_BANNED"):
		return "this phone number is banned by Telegram"
	case tgerr.Is(err, "PHONE_NUMBER_UNOCCUPIED"):
		return "no Telegram account uses this number; register it in the app first"
	case tgerr.Is(err, "PASSWORD_HASH_INVALID"):
		return "wrong 2FA password"
	case tgerr.Is(err, "API_ID_INVALID"), tgerr.Is(err, "API_ID_PUBLISHED_FLOOD"):
		return "Telegram rejected the App ID/Hash; check my.telegram.org"
	}
	if rpcErr, ok := tgerr.As(err); ok {
		if rpcErr.Type == "FLOOD_WAIT" || rpcErr.Type == "FLOOD_PREMIUM_WAIT" {
			return fmt.Sprintf("Telegram rate limit: retry in %ds", rpcErr.Argument)
		}
		return rpcErr.Message
	}
	return err.Error()
}
