package telegram

import (
	"context"
	"fmt"
	"time"

	"github.com/gotd/td/tg"
)

// EachText walks every dialog the account can see and yields the text body of
// its messages, newest first, per dialog.
//
// This is the backlog for the music discovery sweep: a freshly linked account
// has years of links to songs, albums and playlists in chats with itself,
// Saved Messages and groups. The reactive update handler only sees what arrives
// after start-up, so without a walk the "24/7 backup" starts empty.
//
// It streams instead of returning a slice because the caller enqueues as it
// reads and a large account's history does not fit comfortably in memory.
// Errors on one dialog are skipped: a locked chat must not abort the sweep.
func (m *ClientManager) EachText(ctx context.Context, perChat int, out chan<- string) (err error) {
	defer close(out)
	if perChat <= 0 {
		perChat = 200
	}
	if perChat > 1000 {
		perChat = 1000 // MTProto caps a history page at 100 requests on most tiers
	}

	dialogs, err := m.api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      100,
	})
	if err != nil {
		return fmt.Errorf("list dialogs: %w", err)
	}

	var peers []tg.DialogClass
	var chats []tg.ChatClass
	var users []tg.UserClass
	switch d := dialogs.(type) {
	case *tg.MessagesDialogs:
		peers, chats, users = d.Dialogs, d.Chats, d.Users
	case *tg.MessagesDialogsSlice:
		peers, chats, users = d.Dialogs, d.Chats, d.Users
	}

	// Index the raw chat/user objects so a dialog's access hash can be found.
	channelByID := map[int64]*tg.Channel{}
	for _, c := range chats {
		if ch, ok := c.(*tg.Channel); ok {
			channelByID[ch.ID] = ch
		}
	}
	userByID := map[int64]*tg.User{}
	for _, u := range users {
		if usr, ok := u.(*tg.User); ok {
			userByID[usr.ID] = usr
		}
	}

	for _, d := range peers {
		if ctx.Err() != nil {
			return nil
		}
		dlg, ok := d.(*tg.Dialog)
		if !ok {
			continue
		}
		peer := inputPeerOf(dlg.Peer, channelByID, userByID)
		if peer == nil {
			continue
		}
		m.eachHistoryText(ctx, peer, perChat, out)
		// A short pause between dialogs keeps a flood-limited account (many
		// dialogs, big histories) from tripping FLOOD_WAIT mid-sweep.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(150 * time.Millisecond):
		}
	}
	return nil
}

// eachHistoryText pages backwards through one dialog's history.
func (m *ClientManager) eachHistoryText(ctx context.Context, peer tg.InputPeerClass, perChat int, out chan<- string) {
	offsetID := 0
	read := 0
	for read < perChat {
		if ctx.Err() != nil {
			return
		}
		req := &tg.MessagesGetHistoryRequest{
			Peer:     peer,
			OffsetID: offsetID,
			Limit:    100,
		}
		hist, err := m.api.MessagesGetHistory(ctx, req)
		if err != nil {
			return
		}
		var msgs []tg.MessageClass
		switch h := hist.(type) {
		case *tg.MessagesChannelMessages:
			msgs = h.Messages
		case *tg.MessagesMessages:
			msgs = h.Messages
		case *tg.MessagesMessagesSlice:
			msgs = h.Messages
		}
		if len(msgs) == 0 {
			return
		}
		oldest := 0
		for _, mc := range msgs {
			msg, ok := mc.(*tg.Message)
			if !ok {
				continue
			}
			if msg.ID < oldest || oldest == 0 {
				oldest = msg.ID
			}
			// Media captions carry the link too, and MTProto puts the caption in
			// Message for photos and documents.
			if msg.Message == "" {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case out <- msg.Message:
			}
			read++
		}
		if oldest == 0 {
			return
		}
		offsetID = oldest
	}
}

// inputPeerOf converts a dialog peer into a callable InputPeer using the
// access hashes carried by the dialog response.
func inputPeerOf(p tg.PeerClass, channels map[int64]*tg.Channel, users map[int64]*tg.User) tg.InputPeerClass {
	switch v := p.(type) {
	case *tg.PeerChannel:
		if ch, ok := channels[v.ChannelID]; ok {
			hash, _ := ch.GetAccessHash()
			return &tg.InputPeerChannel{ChannelID: ch.ID, AccessHash: hash}
		}
	case *tg.PeerChat:
		return &tg.InputPeerChat{ChatID: v.ChatID}
	case *tg.PeerUser:
		if u, ok := users[v.UserID]; ok {
			hash, _ := u.GetAccessHash()
			return &tg.InputPeerUser{UserID: u.ID, AccessHash: hash}
		}
	}
	return nil
}
