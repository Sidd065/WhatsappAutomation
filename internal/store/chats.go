package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"whatsapp-automation/internal/model"
)

// ChatUpdate describes a change to a chat's metadata. Zero values mean
// "leave unchanged".
type ChatUpdate struct {
	JID    string
	AltJID string
	Type   string
	Name   string

	LastMessage   *model.ChatLastMessage
	LastMessageAt time.Time

	IncrementUnread bool
	ResetUnread     bool
	Unread          *int

	Ephemeral *uint32
	ReadOnly  *bool
	Group     *model.GroupSummary
}

type chatRow struct {
	jid, altJID, typ, name string
	lastAt                 int64
	lastMsg                string
	unread                 int
	ephemeral              uint32
	readOnly               int
	groupInfo              string
	updatedAt              int64
}

const chatColumns = `jid, alt_jid, type, name, last_message_at, last_message, unread_count, ephemeral_seconds, read_only, group_info, updated_at`

func scanChatRow(row interface{ Scan(...any) error }) (*chatRow, error) {
	var r chatRow
	err := row.Scan(&r.jid, &r.altJID, &r.typ, &r.name, &r.lastAt, &r.lastMsg, &r.unread, &r.ephemeral, &r.readOnly, &r.groupInfo, &r.updatedAt)
	return &r, err
}

func (r *chatRow) toModel() *model.Chat {
	c := &model.Chat{
		JID:              r.jid,
		AltJID:           r.altJID,
		Type:             r.typ,
		Name:             r.name,
		UnreadCount:      r.unread,
		EphemeralSeconds: r.ephemeral,
		ReadOnly:         r.readOnly == 1,
		UpdatedAt:        fromMS(r.updatedAt),
	}
	if r.lastAt > 0 {
		t := fromMS(r.lastAt)
		c.LastMessageAt = &t
	}
	if r.lastMsg != "" {
		var lm model.ChatLastMessage
		if json.Unmarshal([]byte(r.lastMsg), &lm) == nil {
			c.LastMessage = &lm
		}
	}
	if r.groupInfo != "" {
		var g model.GroupSummary
		if json.Unmarshal([]byte(r.groupInfo), &g) == nil {
			c.Group = &g
		}
	}
	return c
}

// UpsertChat merges u into the stored chat (creating it if needed). It joins
// the transaction in ctx, if any.
func (s *Store) UpsertChat(ctx context.Context, u ChatUpdate) error {
	if u.JID == "" {
		return errors.New("chat jid is required")
	}
	return s.InTx(ctx, func(ctx context.Context) error {
		c := s.conn(ctx)
		r, err := scanChatRow(c.QueryRowContext(ctx, `SELECT `+chatColumns+` FROM chats WHERE jid = ?`, u.JID))
		exists := true
		if errors.Is(err, sql.ErrNoRows) {
			exists = false
			r = &chatRow{jid: u.JID, typ: u.Type}
		} else if err != nil {
			return err
		}

		if u.AltJID != "" && u.AltJID != u.JID {
			r.altJID = u.AltJID
		}
		if u.Type != "" {
			r.typ = u.Type
		}
		if u.Name != "" {
			r.name = u.Name
		}
		if u.LastMessage != nil && ms(u.LastMessageAt) >= r.lastAt {
			r.lastAt = ms(u.LastMessageAt)
			b, _ := json.Marshal(u.LastMessage)
			r.lastMsg = string(b)
		} else if u.LastMessage == nil && !u.LastMessageAt.IsZero() && ms(u.LastMessageAt) > r.lastAt {
			r.lastAt = ms(u.LastMessageAt)
		}
		switch {
		case u.Unread != nil:
			r.unread = *u.Unread
		case u.ResetUnread:
			r.unread = 0
		case u.IncrementUnread:
			r.unread++
		}
		if u.Ephemeral != nil {
			r.ephemeral = *u.Ephemeral
		}
		if u.ReadOnly != nil {
			r.readOnly = boolInt(*u.ReadOnly)
		}
		if u.Group != nil {
			b, _ := json.Marshal(u.Group)
			r.groupInfo = string(b)
		}
		r.updatedAt = time.Now().UnixMilli()

		if exists {
			_, err = c.ExecContext(ctx, `UPDATE chats SET alt_jid = ?, type = ?, name = ?, last_message_at = ?, last_message = ?,
				unread_count = ?, ephemeral_seconds = ?, read_only = ?, group_info = ?, updated_at = ? WHERE jid = ?`,
				r.altJID, r.typ, r.name, r.lastAt, r.lastMsg, r.unread, r.ephemeral, r.readOnly, r.groupInfo, r.updatedAt, r.jid)
		} else {
			_, err = c.ExecContext(ctx, `INSERT INTO chats (`+chatColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				r.jid, r.altJID, r.typ, r.name, r.lastAt, r.lastMsg, r.unread, r.ephemeral, r.readOnly, r.groupInfo, r.updatedAt)
		}
		return err
	})
}

// GetChat looks a chat up by its JID or alternate JID.
func (s *Store) GetChat(ctx context.Context, jid string) (*model.Chat, error) {
	r, err := scanChatRow(s.conn(ctx).QueryRowContext(ctx, `SELECT `+chatColumns+` FROM chats WHERE jid = ? OR alt_jid = ? ORDER BY jid = ? DESC LIMIT 1`, jid, jid, jid))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	return r.toModel(), nil
}

// ListChats returns all chats, most recently active first.
func (s *Store) ListChats(ctx context.Context) ([]*model.Chat, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT `+chatColumns+` FROM chats ORDER BY last_message_at DESC, updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Chat
	for rows.Next() {
		r, err := scanChatRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r.toModel())
	}
	return out, rows.Err()
}

// ResolveChatJID maps an alternate JID (e.g. a LID) to the canonical chat JID
// when the chat is known; otherwise it returns jid unchanged.
func (s *Store) ResolveChatJID(ctx context.Context, jid string) string {
	var canonical string
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT jid FROM chats WHERE alt_jid = ? LIMIT 1`, jid).Scan(&canonical)
	if err != nil || canonical == "" {
		return jid
	}
	return canonical
}

func (s *Store) DeleteChat(ctx context.Context, jid string) error {
	_, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM chats WHERE jid = ?`, jid)
	return err
}
