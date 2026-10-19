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

// NewEvent is an event to append to the log.
type NewEvent struct {
	Type   string
	Chat   string
	Sender string
	FromMe bool
	Data   any
}

// AppendEvent appends to the log, joining the transaction in ctx if any.
// Readers are woken once the transaction commits.
func (s *Store) AppendEvent(ctx context.Context, e NewEvent) (int64, error) {
	payload, err := json.Marshal(e.Data)
	if err != nil {
		return 0, fmt.Errorf("encoding %s event: %w", e.Type, err)
	}
	now := time.Now()
	res, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO events (type, chat, sender, from_me, payload, created_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		e.Type, e.Chat, e.Sender, boolInt(e.FromMe), string(payload), now.UnixMilli(), now.Add(s.retention).UnixMilli())
	if err != nil {
		return 0, err
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	s.afterCommit(ctx, s.notifyAppend)
	return seq, nil
}

// MarkProcessed records that a WhatsApp protocol message (identified by key)
// has been turned into state changes and events. It returns false if the key
// was already processed, i.e. this is a redelivery that must be skipped.
func (s *Store) MarkProcessed(ctx context.Context, key string) (bool, error) {
	res, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO event_dedupe (key, created_at) VALUES (?, ?) ON CONFLICT (key) DO NOTHING`,
		key, time.Now().UnixMilli())
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// Head returns the sequence number of the most recently appended event (it
// keeps increasing even after events are pruned).
func (s *Store) Head(ctx context.Context) (int64, error) {
	var head int64
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT seq FROM sqlite_sequence WHERE name = 'events'`).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return head, err
}

// OldestSeq returns the smallest sequence number still in the log (0 if empty).
func (s *Store) OldestSeq(ctx context.Context) (int64, error) {
	var oldest sql.NullInt64
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT MIN(seq) FROM events`).Scan(&oldest)
	return oldest.Int64, err
}

// EventFilter selects events. Zero values match everything.
type EventFilter struct {
	Types   []string // exact types, prefixes ending in "*", or "*"
	Chats   []string
	Senders []string
	FromMe  *bool
}

func (f EventFilter) where(alias string) (string, []any) {
	col := func(c string) string {
		if alias == "" {
			return c
		}
		return alias + "." + c
	}
	var conds []string
	var args []any
	if len(f.Types) > 0 {
		var ors []string
		var typeArgs []any
		all := false
		for _, t := range f.Types {
			switch {
			case t == "*":
				all = true
			case strings.HasSuffix(t, "*"):
				ors = append(ors, col("type")+` LIKE ? ESCAPE '\'`)
				typeArgs = append(typeArgs, escapeLike(strings.TrimSuffix(t, "*"))+"%")
			default:
				ors = append(ors, col("type")+" = ?")
				typeArgs = append(typeArgs, t)
			}
		}
		if !all {
			conds = append(conds, "("+strings.Join(ors, " OR ")+")")
			args = append(args, typeArgs...)
		}
	}
	in := func(c string, vals []string) {
		if len(vals) == 0 {
			return
		}
		conds = append(conds, col(c)+" IN ("+placeholders(len(vals))+")")
		for _, v := range vals {
			args = append(args, v)
		}
	}
	in("chat", f.Chats)
	in("sender", f.Senders)
	if f.FromMe != nil {
		conds = append(conds, col("from_me")+" = ?")
		args = append(args, boolInt(*f.FromMe))
	}
	if len(conds) == 0 {
		return "1=1", nil
	}
	return strings.Join(conds, " AND "), args
}

const eventColumns = `e.seq, e.type, e.chat, e.sender, e.from_me, e.payload, e.created_at`

func scanEvent(row interface{ Scan(...any) error }, extra ...any) (model.Event, error) {
	var e model.Event
	var fromMe int
	var payload string
	var created int64
	dest := append([]any{&e.ID, &e.Type, &e.Chat, &e.Sender, &fromMe, &payload, &created}, extra...)
	if err := row.Scan(dest...); err != nil {
		return e, err
	}
	e.FromMe = fromMe == 1
	e.Data = json.RawMessage(payload)
	e.Timestamp = fromMS(created)
	return e, nil
}

// ReadResult is a page of the event log.
type ReadResult struct {
	Events []model.Event
	// Next is the position the log has been scanned up to: pass it as the
	// next "after", or acknowledge it. It can be ahead of the last returned
	// event when later events didn't match the filter.
	Next    int64
	HasMore bool
}

// ReadEvents returns up to limit events after `after` that match f.
func (s *Store) ReadEvents(ctx context.Context, after int64, f EventFilter, limit int) (ReadResult, error) {
	if limit <= 0 {
		limit = 100
	}
	// Read the head first: anything appended later has a larger seq, so
	// reporting Next = head can never skip an event.
	head, err := s.Head(ctx)
	if err != nil {
		return ReadResult{}, err
	}
	cond, args := f.where("e")
	q := `SELECT ` + eventColumns + ` FROM events e WHERE e.seq > ? AND e.seq <= ? AND ` + cond +
		fmt.Sprintf(` ORDER BY e.seq LIMIT %d`, limit+1)
	rows, err := s.conn(ctx).QueryContext(ctx, q, append([]any{after, head}, args...)...)
	if err != nil {
		return ReadResult{}, err
	}
	defer rows.Close()
	res := ReadResult{Events: []model.Event{}}
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return ReadResult{}, err
		}
		res.Events = append(res.Events, e)
	}
	if err := rows.Err(); err != nil {
		return ReadResult{}, err
	}
	if len(res.Events) > limit {
		res.Events = res.Events[:limit]
		res.HasMore = true
		res.Next = res.Events[limit-1].ID
	} else {
		res.Next = max(head, after)
	}
	return res, nil
}

// CountEvents counts events after `after` matching f.
func (s *Store) CountEvents(ctx context.Context, after int64, f EventFilter) (int, error) {
	cond, args := f.where("e")
	var n int
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT COUNT(*) FROM events e WHERE e.seq > ? AND `+cond, append([]any{after}, args...)...).Scan(&n)
	return n, err
}

// GetEvent returns one event by sequence number.
func (s *Store) GetEvent(ctx context.Context, seq int64) (model.Event, error) {
	e, err := scanEvent(s.conn(ctx).QueryRowContext(ctx, `SELECT `+eventColumns+` FROM events e WHERE e.seq = ?`, seq))
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

// PruneEvents deletes expired events and, when at least one consumer
// exists, every event all consumers have acknowledged.
func (s *Store) PruneEvents(ctx context.Context) (int, error) {
	total := 0
	err := s.InTx(ctx, func(ctx context.Context) error {
		c := s.conn(ctx)
		res, err := c.ExecContext(ctx, `DELETE FROM events WHERE expires_at < ?`, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		total += int(n)
		var consumers int
		var minCursor sql.NullInt64
		if err := c.QueryRowContext(ctx, `SELECT COUNT(*), MIN(cursor) FROM consumers`).Scan(&consumers, &minCursor); err != nil {
			return err
		}
		if consumers > 0 && minCursor.Valid {
			res, err := c.ExecContext(ctx, `DELETE FROM events WHERE seq <= ?`, minCursor.Int64)
			if err != nil {
				return err
			}
			n, _ := res.RowsAffected()
			total += int(n)
		}
		_, err = c.ExecContext(ctx, `DELETE FROM consumer_leases WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.seq = consumer_leases.seq)`)
		return err
	})
	return total, err
}
