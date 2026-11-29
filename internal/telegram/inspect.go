package telegram

import (
	"context"
	"fmt"

	"github.com/gotd/td/tg"
)

// DocAttribute is one entry of a Telegram document's attribute list, reported
// by name so a caller can see exactly how clients will classify the file.
type DocAttribute struct {
	Type     string
	FileName string
	Title    string
	Performer string
	Duration int
	MimeType string
	Size     int64
}

// InspectDocument returns the attributes Telegram actually stored for a
// document ID. This is the ground truth for "does the mobile app consider this
// playable audio?" — the local file cannot answer it.
func (m *ClientManager) InspectDocument(ctx context.Context, docID, accessHash int64) (*DocAttribute, error) {
	return m.inspectViaChannel(ctx, docID)
}

// inspectViaChannel scans the storage channel history for the document.
func (m *ClientManager) inspectViaChannel(ctx context.Context, docID int64) (*DocAttribute, error) {
	channelID, accessHash, err := m.StorageChannel()
	if err != nil {
		return nil, err
	}
	hist, err := m.api.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
		Peer:  &tg.InputPeerChannel{ChannelID: channelID, AccessHash: accessHash},
		Limit: 100,
	})
	if err != nil {
		return nil, err
	}
	var msgs []tg.MessageClass
	switch h := hist.(type) {
	case *tg.MessagesChannelMessages:
		msgs = h.Messages
	case *tg.MessagesMessages:
		msgs = h.Messages
	}
	for _, mc := range msgs {
		msg, ok := mc.(*tg.Message)
		if !ok {
			continue
		}
		media, ok := msg.Media.(*tg.MessageMediaDocument)
		if !ok {
			continue
		}
		if d, ok := media.Document.(*tg.Document); ok && d.ID == docID {
			return describeDocument(d), nil
		}
	}
	return nil, fmt.Errorf("document %d not found in recent channel history", docID)
}

func describeDocument(d *tg.Document) *DocAttribute {
	out := &DocAttribute{Type: "document", MimeType: d.MimeType, Size: d.Size}
	for _, a := range d.Attributes {
		switch v := a.(type) {
		case *tg.DocumentAttributeAudio:
			out.Type = "audio"
			out.Duration = v.Duration
			if t, ok := v.GetTitle(); ok {
				out.Title = t
			}
			if p, ok := v.GetPerformer(); ok {
				out.Performer = p
			}
		case *tg.DocumentAttributeVideo:
			if out.Type == "document" {
				out.Type = "video"
			} else {
				out.Type += "+video"
			}
		case *tg.DocumentAttributeFilename:
			out.FileName = v.FileName
		}
	}
	return out
}
