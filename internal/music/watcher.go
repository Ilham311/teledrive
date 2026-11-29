package music

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/gotd/td/tg"
)

// Watcher handles the 24/7 auto-trigger: a music link appearing in one of
// the instance's Telegram dialogs is queued as a job. It runs inside the
// gotd update handler, so it must be fast and local-only (enqueue; the
// worker does the slow work).
type Watcher struct {
	cfg     Config
	enabled atomic.Bool
	enqueue func(ctx context.Context, url, source string) error
}

// NewWatcher prepares the auto-trigger. enqueue is called once per new
// music URL with source "telegram"; it must return quickly.
func NewWatcher(cfg Config, enqueue func(ctx context.Context, url, source string) error) *Watcher {
	w := &Watcher{cfg: cfg, enqueue: enqueue}
	w.enabled.Store(cfg.AutoWatch)
	return w
}

// Enabled reports whether auto-triggering is on (runtime toggleable).
func (w *Watcher) Enabled() bool { return w.enabled.Load() }

// SetEnabled flips auto-triggering at runtime (the Web UI toggle).
func (w *Watcher) SetEnabled(on bool) { w.enabled.Store(on) }

// HandleUpdate is the registered telegram.UpdateListener.
func (w *Watcher) HandleUpdate(ctx context.Context, u tg.UpdatesClass) error {
	if !w.Enabled() || w.enqueue == nil {
		return nil
	}
	seen := map[int]bool{}
	for _, m := range messagesOf(u) {
		if m == nil || seen[m.ID] {
			continue
		}
		seen[m.ID] = true
		if !w.chatAllowed(m) {
			continue
		}
		// In MTProto the message text doubles as the photo/document caption.
		if strings.TrimSpace(m.Message) == "" {
			continue
		}
		for _, url := range ExtractURLs(m.Message) {
			if ctx.Err() != nil {
				// Shutting down. Returning nil (not the error) matters:
				// gotd redelivers a batch whose listener errors, which
				// would loop until the process exits.
				return nil
			}
			if err := w.enqueue(ctx, url, "telegram"); err != nil {
				slog.Warn("music: telegram enqueue failed", "url", url, "err", err)
				continue
			}
			slog.Info("music: queued from telegram chat", "url", url)
		}
	}
	return nil
}

// chatAllowed applies the optional chat whitelist. An empty list accepts
// every dialog the account can see (the default: "auto as soon as a
// Telegram account is available"). Each chat is matched against every form
// an operator may have pasted: the raw MTProto id, the Bot-API "-100..."
// channel form (string prefix, not arithmetic), and the "-chatID" group
// form.
func (w *Watcher) chatAllowed(m *tg.Message) bool {
	if len(w.cfg.AutoChats) == 0 {
		return true
	}
	candidates := peerIDs(m.PeerID)
	if len(candidates) == 0 {
		return true // peer-less update: nothing to filter against
	}
	for _, allowed := range w.cfg.AutoChats {
		for _, id := range candidates {
			if allowed == id {
				return true
			}
		}
	}
	return false
}

// peerIDs lists the spellings of one peer that an operator might use.
func peerIDs(p tg.PeerClass) []int64 {
	switch v := p.(type) {
	case *tg.PeerChannel:
		prefixed, err := strconv.ParseInt("-100"+strconv.FormatInt(v.ChannelID, 10), 10, 64)
		if err != nil {
			return []int64{v.ChannelID}
		}
		return []int64{v.ChannelID, prefixed}
	case *tg.PeerChat:
		return []int64{v.ChatID, -v.ChatID}
	case *tg.PeerUser:
		return []int64{v.UserID}
	}
	return nil
}

// messagesOf flattens an update batch to the concrete messages it carries
// (new posts in any dialog kind, plus edits).
//
// The batch reaches the handler in every shape MTProto can use, and a shape
// that is not listed is silently dropped — which is exactly how the autopilot
// looks "on" in the dashboard while never firing. `updates.getDifference`
// returns Updates/UpdatesCombined, but a live short update (a private chat
// message, which is how most people share a link) arrives wrapped differently:
//
//   - UpdateShortMessage / UpdateShortChatMessage: gotd converts these to
//     UpdateShort, handled below.
//   - UpdateShortSentMessage: a message THIS account just sent. Its text lives
//     on the update itself, not in a tg.Message, so it needs its own branch.
//   - UpdateShort / UpdateShortChatMessage inside Updates.Updates: already
//     covered by msgOf.
//
// Edits matter too: people paste a bare link, then edit the message to add one.
func messagesOf(u tg.UpdatesClass) []*tg.Message {
	var out []*tg.Message
	add := func(mc tg.MessageClass) {
		switch m := mc.(type) {
		case *tg.Message:
			out = append(out, m)
		case *tg.MessageService:
			// No text to scan; kept out of the list on purpose.
			_ = m
		}
	}
	switch batch := u.(type) {
	case *tg.Updates:
		for _, up := range batch.Updates {
			add(msgOf(up))
		}
	case *tg.UpdatesCombined:
		for _, up := range batch.Updates {
			add(msgOf(up))
		}
	case *tg.UpdateShort:
		add(msgOf(batch.Update))
	case *tg.UpdateShortMessage:
		out = append(out, shortMessage(batch))
	case *tg.UpdateShortChatMessage:
		out = append(out, shortChatMessage(batch))
	}
	return out
}

// shortMessage builds the message a private-chat short update carries. gotd
// normally converts these before the handler sees them, but its conversion is
// only installed on the generated dispatcher path; handling them here as well
// is cheap and removes a whole class of "update arrived, was ignored".
func shortMessage(u *tg.UpdateShortMessage) *tg.Message {
	m := &tg.Message{ID: u.ID, Message: u.Message, Date: u.Date,
		PeerID: &tg.PeerUser{UserID: u.UserID}}
	m.SetOut(u.Out)
	return m
}

func shortChatMessage(u *tg.UpdateShortChatMessage) *tg.Message {
	m := &tg.Message{ID: u.ID, Message: u.Message, Date: u.Date,
		PeerID: &tg.PeerChat{ChatID: u.ChatID}}
	m.SetOut(u.Out)
	return m
}

func msgOf(up tg.UpdateClass) tg.MessageClass {
	switch v := up.(type) {
	case *tg.UpdateNewMessage:
		return v.Message
	case *tg.UpdateNewChannelMessage:
		return v.Message
	case *tg.UpdateEditMessage:
		return v.Message
	case *tg.UpdateEditChannelMessage:
		return v.Message
	}
	return nil
}