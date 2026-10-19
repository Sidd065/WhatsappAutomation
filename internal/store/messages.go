package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"whatsapp-automation/internal/model"
)

const messageColumns = `seq, id, chat, sender, from_me, type, text, ts, received_at, expires_at,
	status, edited, revoked, source, media_path, payload`

// InsertMessage stores a content message. It returns false (and no error) if
// a message with the same chat and ID is already stored. On success m.Seq,
// m.Received and m.Expires are filled in.
func (s *Store) InsertMessage(ctx context.Context, m *model.Message) (bool, error) {
	if m.Received.IsZero() {
		m.Received = time.Now()
	}
	m.Expires = m.Received.Add(s.retention)
	payload, err := json.Marshal(m)
	if err != nil {
		return false, err
	}
	res, err := s.conn(ctx).ExecContext(ctx, `
		INSERT INTO messages (id, chat, sender, from_me, type, text, ts, received_at, expires_at,
			status, edited, revoked, source, media_path, payload, raw)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (chat, id) DO NOTHING`,
		m.ID, m.Chat, m.Sender, boolInt(m.FromMe), m.Type, m.Text, ms(m.Timestamp), ms(m.Received), ms(m.Expires),
		m.StatusInt, boolInt(m.Edited), boolInt(m.Revoked), m.Source, m.MediaPath, string(payload), m.RawProto)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	m.Seq, _ = res.LastInsertId()
	return true, nil
}

func scanMessage(row interface{ Scan(...any) error }) (*model.Message, error) {
	var (
		m                             model.Message
		fromMe, edited, revoked       int
		ts, received, expires         int64
		payload, mediaPath, text, typ string
		seq                           int64
		id, chat, sender, src         string
		status                        int
	)
	if err := row.Scan(&seq, &id, &chat, &sender, &fromMe, &typ, &text, &ts, &received, &expires,
		&status, &edited, &revoked, &src, &mediaPath, &payload); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(payload), &m); err != nil {
		return nil, fmt.Errorf("decoding stored message %d: %w", seq, err)
	}
	// Columns are authoritative for mutable fields.
	m.Seq, m.ID, m.Chat, m.Sender, m.FromMe, m.Type, m.Text = seq, id, chat, sender, fromMe == 1, typ, text
	m.Timestamp, m.Received, m.Expires = fromMS(ts), fromMS(received), fromMS(expires)
	m.StatusInt = status
	m.Status = model.StatusName(status)
	m.Edited, m.Revoked = edited == 1, revoked == 1
	m.Source = src
	m.MediaPath = mediaPath
	if m.Media != nil {
		m.Media.Downloaded = mediaPath != ""
		m.Media.URL = "/api/messages/" + id + "/media"
	}
	if m.Revoked {
		m.Text, m.Media, m.Location, m.Contacts, m.Poll, m.Quoted = "", nil, nil, nil, nil, nil
	}
	return &m, nil
}

// GetMessage finds a message by WhatsApp ID, optionally restricted to a chat.
func (s *Store) GetMessage(ctx context.Context, id, chat string) (*model.Message, error) {
	q := `SELECT ` + messageColumns + ` FROM messages WHERE id = ?`
	args := []any{id}
	if chat != "" {
		q += ` AND chat = ?`
		args = append(args, chat)
	}
	q += ` ORDER BY seq DESC LIMIT 1`
	m, err := scanMessage(s.conn(ctx).QueryRowContext(ctx, q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	if err := s.attachReactions(ctx, []*model.Message{m}); err != nil {
		return nil, err
	}
	return m, nil
}

// GetRaw returns the serialized protobuf content of a stored message.
func (s *Store) GetRaw(ctx context.Context, seq int64) ([]byte, error) {
	var raw []byte
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT raw FROM messages WHERE seq = ?`, seq).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return raw, err
}

type MessageFilter struct {
	Chats  []string // any of these chat JIDs
	Sender []string // any of these sender JIDs
	Types  []string
	FromMe *bool
	// Pagination over the internal row order: rows after / before this
	// position (the next_cursor of the previous page).
	AfterSeq  int64
	BeforeSeq int64
	Since     time.Time // message timestamp >= Since
	Until     time.Time // message timestamp < Until
	Query     string    // substring match on text
	Limit     int
	Desc      bool
}

func (s *Store) ListMessages(ctx context.Context, f MessageFilter) ([]*model.Message, bool, error) {
	var where []string
	var args []any
	in := func(col string, vals []string) {
		if len(vals) == 0 {
			return
		}
		where = append(where, col+" IN ("+placeholders(len(vals))+")")
		for _, v := range vals {
			args = append(args, v)
		}
	}
	in("chat", f.Chats)
	in("sender", f.Sender)
	in("type", f.Types)
	if f.FromMe != nil {
		where = append(where, "from_me = ?")
		args = append(args, boolInt(*f.FromMe))
	}
	if f.AfterSeq > 0 {
		where = append(where, "seq > ?")
		args = append(args, f.AfterSeq)
	}
	if f.BeforeSeq > 0 {
		where = append(where, "seq < ?")
		args = append(args, f.BeforeSeq)
	}
	if !f.Since.IsZero() {
		where = append(where, "ts >= ?")
		args = append(args, ms(f.Since))
	}
	if !f.Until.IsZero() {
		where = append(where, "ts < ?")
		args = append(args, ms(f.Until))
	}
	if f.Query != "" {
		where = append(where, "text LIKE ? ESCAPE '\\'")
		args = append(args, "%"+escapeLike(f.Query)+"%")
	}
	q := `SELECT ` + messageColumns + ` FROM messages`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	if f.Desc {
		q += ` ORDER BY seq DESC`
	} else {
		q += ` ORDER BY seq ASC`
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	q += fmt.Sprintf(` LIMIT %d`, limit+1)
	rows, err := s.conn(ctx).QueryContext(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	var out []*model.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			rows.Close()
			return nil, false, err
		}
		out = append(out, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := len(out) > limit
	if hasMore {
		out = out[:limit]
	}
	if err := s.attachReactions(ctx, out); err != nil {
		return nil, false, err
	}
	return out, hasMore, nil
}

// attachReactions fills Reactions from the reactions table.
func (s *Store) attachReactions(ctx context.Context, msgs []*model.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	type key struct{ chat, id string }
	byKey := make(map[key]*model.Message, len(msgs))
	var conds []string
	var args []any
	for _, m := range msgs {
		byKey[key{m.Chat, m.ID}] = m
		conds = append(conds, "(chat = ? AND message_id = ?)")
		args = append(args, m.Chat, m.ID)
	}
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT chat, message_id, sender, emoji, ts FROM reactions
		WHERE `+strings.Join(conds, " OR ")+` ORDER BY ts ASC`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var chat, id string
		var r model.ReactionSummary
		var ts int64
		if err := rows.Scan(&chat, &id, &r.Sender, &r.Emoji, &ts); err != nil {
			return err
		}
		r.At = fromMS(ts)
		if m := byKey[key{chat, id}]; m != nil {
			m.Reactions = append(m.Reactions, r)
		}
	}
	return rows.Err()
}

// PutReaction records sender's current reaction to a message; an empty
// emoji removes it.
func (s *Store) PutReaction(ctx context.Context, chat, messageID, sender, emoji string, at time.Time) error {
	if emoji == "" {
		_, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM reactions WHERE chat = ? AND message_id = ? AND sender = ? AND ts <= ?`,
			chat, messageID, sender, ms(at))
		return err
	}
	_, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO reactions (chat, message_id, sender, emoji, ts, expires_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (chat, message_id, sender) DO UPDATE SET emoji = excluded.emoji, ts = excluded.ts, expires_at = excluded.expires_at
		WHERE excluded.ts >= reactions.ts`,
		chat, messageID, sender, emoji, ms(at), time.Now().Add(s.retention).UnixMilli())
	return err
}

// UpdateStatus raises the delivery status of outgoing messages (it never
// lowers it, since receipts can arrive out of order).
func (s *Store) UpdateStatus(ctx context.Context, chat string, ids []string, status int) error {
	if len(ids) == 0 {
		return nil
	}
	args := []any{status, status}
	q := `UPDATE messages SET status = ? WHERE from_me = 1 AND (status < ? AND status >= 0) AND id IN (` + placeholders(len(ids)) + `)`
	for _, id := range ids {
		args = append(args, id)
	}
	if chat != "" {
		q += ` AND chat = ?`
		args = append(args, chat)
	}
	_, err := s.conn(ctx).ExecContext(ctx, q, args...)
	return err
}

// OutgoingIDs returns which of ids are stored messages we sent in chat.
func (s *Store) OutgoingIDs(ctx context.Context, chat string, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := []any{chat}
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT id FROM messages WHERE chat = ? AND from_me = 1 AND id IN (`+placeholders(len(ids))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// AddReceipt records a per-participant receipt for an outgoing message.
func (s *Store) AddReceipt(ctx context.Context, chat, participant string, ids []string, status int, at time.Time) error {
	for _, id := range ids {
		_, err := s.conn(ctx).ExecContext(ctx, `
			INSERT INTO receipts (message_id, chat, participant, status, ts) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (message_id, participant) DO UPDATE SET status = excluded.status, ts = excluded.ts
			WHERE excluded.status > receipts.status`,
			id, chat, participant, status, ms(at))
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ListReceipts(ctx context.Context, messageID string) ([]model.Receipt, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT participant, status, ts FROM receipts WHERE message_id = ? ORDER BY ts ASC`, messageID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Receipt{}
	for rows.Next() {
		var r model.Receipt
		var status int
		var ts int64
		if err := rows.Scan(&r.Participant, &status, &ts); err != nil {
			return nil, err
		}
		r.Status = model.StatusName(status)
		r.At = fromMS(ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ApplyEdit updates the text (and raw content) of a stored message after an
// edit. Returns false if the target isn't stored.
func (s *Store) ApplyEdit(ctx context.Context, chat, targetID, newText string, newRaw []byte) (bool, error) {
	q := `UPDATE messages SET text = ?, edited = 1`
	args := []any{newText}
	if newRaw != nil {
		q += `, raw = ?`
		args = append(args, newRaw)
	}
	q += ` WHERE chat = ? AND id = ? AND revoked = 0`
	args = append(args, chat, targetID)
	res, err := s.conn(ctx).ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ApplyRevoke marks a stored message as deleted for everyone and drops its
// content and cached media.
func (s *Store) ApplyRevoke(ctx context.Context, chat, targetID string) (bool, error) {
	paths, err := s.collectMediaPaths(ctx, `SELECT media_path FROM messages WHERE chat = ? AND id = ? AND media_path != ''`, chat, targetID)
	if err != nil {
		return false, err
	}
	res, err := s.conn(ctx).ExecContext(ctx, `UPDATE messages SET revoked = 1, text = '', raw = NULL, media_path = '' WHERE chat = ? AND id = ?`, chat, targetID)
	if err != nil {
		return false, err
	}
	s.afterCommit(ctx, func() { s.removeFiles(paths) })
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) SetMediaPath(ctx context.Context, seq int64, path string) error {
	_, err := s.conn(ctx).ExecContext(ctx, `UPDATE messages SET media_path = ? WHERE seq = ?`, path, seq)
	return err
}

// LatestMessageIn returns the newest stored message in a chat, used to
// anchor read receipts and app state patches.
func (s *Store) LatestMessageIn(ctx context.Context, chat string, fromMe *bool) (*model.Message, error) {
	q := `SELECT ` + messageColumns + ` FROM messages WHERE chat = ?`
	args := []any{chat}
	if fromMe != nil {
		q += ` AND from_me = ?`
		args = append(args, boolInt(*fromMe))
	}
	q += ` ORDER BY ts DESC, seq DESC LIMIT 1`
	m, err := scanMessage(s.conn(ctx).QueryRowContext(ctx, q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return m, err
}

// IncomingSince lists incoming messages in a chat newer than t, used to send
// read receipts for everything unread.
func (s *Store) IncomingSince(ctx context.Context, chat string, t time.Time) ([]*model.Message, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT `+messageColumns+` FROM messages
		WHERE chat = ? AND from_me = 0 AND ts >= ? ORDER BY ts ASC LIMIT 1000`, chat, ms(t))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*model.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) Stats(ctx context.Context) (map[string]any, error) {
	var messages, events, consumers int64
	c := s.conn(ctx)
	if err := c.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages`).Scan(&messages); err != nil {
		return nil, err
	}
	if err := c.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&events); err != nil {
		return nil, err
	}
	if err := c.QueryRowContext(ctx, `SELECT COUNT(*) FROM consumers`).Scan(&consumers); err != nil {
		return nil, err
	}
	head, err := s.Head(ctx)
	if err != nil {
		return nil, err
	}
	oldest, err := s.OldestSeq(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"messages":     messages,
		"events":       events,
		"event_head":   head,
		"oldest_event": oldest,
		"consumers":    consumers,
		"retention":    s.retention.String(),
	}, nil
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}
