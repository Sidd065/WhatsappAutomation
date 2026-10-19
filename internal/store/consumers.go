package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"whatsapp-automation/internal/model"
)

// Consumer modes.
const (
	ModeCursor = "cursor" // one reader; acknowledges everything up to a position
	ModeLease  = "lease"  // competing workers claim events, ack/nack each one
)

// Consumer kinds.
const (
	KindAPI     = "api"
	KindWebhook = "webhook"
)

const DefaultLeaseTimeout = time.Minute

// ConsumerConfig is the user-settable part of a consumer.
type ConsumerConfig struct {
	Name         string
	Kind         string
	Mode         string
	Filter       EventFilter
	LeaseTimeout time.Duration
}

const consumerColumns = `name, kind, mode, types, chats, senders, from_me, lease_timeout_ms, cursor,
	created_at, updated_at, last_ack_at, last_read_at`

func scanConsumer(row interface{ Scan(...any) error }) (*model.Consumer, error) {
	var c model.Consumer
	var types, chats, senders string
	var fromMe sql.NullInt64
	var leaseMS, created, updated, lastAck, lastRead int64
	if err := row.Scan(&c.Name, &c.Kind, &c.Mode, &types, &chats, &senders, &fromMe, &leaseMS, &c.Cursor,
		&created, &updated, &lastAck, &lastRead); err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(types), &c.Types)
	_ = json.Unmarshal([]byte(chats), &c.Chats)
	_ = json.Unmarshal([]byte(senders), &c.Senders)
	if c.Types == nil {
		c.Types = []string{}
	}
	if fromMe.Valid {
		b := fromMe.Int64 == 1
		c.FromMe = &b
	}
	if c.Mode == ModeLease {
		c.LeaseTimeout = float64(leaseMS) / 1000
	}
	c.CreatedAt, c.UpdatedAt = fromMS(created), fromMS(updated)
	c.LastAckAt, c.LastReadAt = timePtr(lastAck), timePtr(lastRead)
	return &c, nil
}

// FilterOf returns the event filter of a consumer.
func FilterOf(c *model.Consumer) EventFilter {
	return EventFilter{Types: c.Types, Chats: c.Chats, Senders: c.Senders, FromMe: c.FromMe}
}

func jsonList(v []string) string {
	if v == nil {
		v = []string{}
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func nullBool(b *bool) any {
	if b == nil {
		return nil
	}
	return boolInt(*b)
}

// PutConsumer creates a consumer, or updates the filters/mode of an existing
// one (its position is kept). initialCursor is only used on creation: events
// with a larger sequence number are delivered.
func (s *Store) PutConsumer(ctx context.Context, cfg ConsumerConfig, initialCursor int64) (c *model.Consumer, created bool, err error) {
	if cfg.Kind == "" {
		cfg.Kind = KindAPI
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeCursor
	}
	if cfg.LeaseTimeout <= 0 {
		cfg.LeaseTimeout = DefaultLeaseTimeout
	}
	err = s.InTx(ctx, func(ctx context.Context) error {
		existing, err := s.GetConsumer(ctx, cfg.Name)
		now := time.Now().UnixMilli()
		f := cfg.Filter
		switch {
		case errors.Is(err, ErrNotFound):
			created = true
			_, err = s.conn(ctx).ExecContext(ctx, `INSERT INTO consumers (`+consumerColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0)`,
				cfg.Name, cfg.Kind, cfg.Mode, jsonList(f.Types), jsonList(f.Chats), jsonList(f.Senders), nullBool(f.FromMe),
				cfg.LeaseTimeout.Milliseconds(), max(initialCursor, 0), now, now)
			return err
		case err != nil:
			return err
		}
		if existing.Kind != cfg.Kind {
			return fmt.Errorf("consumer %q already exists as a %s consumer", cfg.Name, existing.Kind)
		}
		if existing.Mode != cfg.Mode {
			if _, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM consumer_leases WHERE consumer = ?`, cfg.Name); err != nil {
				return err
			}
		}
		_, err = s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET mode = ?, types = ?, chats = ?, senders = ?, from_me = ?,
			lease_timeout_ms = ?, updated_at = ? WHERE name = ?`,
			cfg.Mode, jsonList(f.Types), jsonList(f.Chats), jsonList(f.Senders), nullBool(f.FromMe),
			cfg.LeaseTimeout.Milliseconds(), now, cfg.Name)
		return err
	})
	if err != nil {
		return nil, false, err
	}
	c, err = s.ConsumerWithStats(ctx, cfg.Name)
	return c, created, err
}

// GetConsumer returns a consumer without computing backlog statistics.
func (s *Store) GetConsumer(ctx context.Context, name string) (*model.Consumer, error) {
	c, err := scanConsumer(s.conn(ctx).QueryRowContext(ctx, `SELECT `+consumerColumns+` FROM consumers WHERE name = ?`, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return c, err
}

// ConsumerWithStats returns a consumer with Pending/InFlight filled in.
func (s *Store) ConsumerWithStats(ctx context.Context, name string) (*model.Consumer, error) {
	c, err := s.GetConsumer(ctx, name)
	if err != nil {
		return nil, err
	}
	return c, s.fillStats(ctx, c)
}

func (s *Store) fillStats(ctx context.Context, c *model.Consumer) error {
	f := FilterOf(c)
	if c.Mode != ModeLease {
		n, err := s.CountEvents(ctx, c.Cursor, f)
		c.Pending = n
		return err
	}
	cond, args := f.where("e")
	q := `SELECT COUNT(*) FROM events e LEFT JOIN consumer_leases l ON l.consumer = ? AND l.seq = e.seq
		WHERE e.seq > ? AND (l.seq IS NULL OR l.acked = 0) AND ` + cond
	if err := s.conn(ctx).QueryRowContext(ctx, q, append([]any{c.Name, c.Cursor}, args...)...).Scan(&c.Pending); err != nil {
		return err
	}
	return s.conn(ctx).QueryRowContext(ctx, `SELECT COUNT(*) FROM consumer_leases WHERE consumer = ? AND acked = 0 AND lease_until > ?`,
		c.Name, time.Now().UnixMilli()).Scan(&c.InFlight)
}

// ListConsumers returns all consumers (with statistics) ordered by name.
func (s *Store) ListConsumers(ctx context.Context) ([]*model.Consumer, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT `+consumerColumns+` FROM consumers ORDER BY name`)
	if err != nil {
		return nil, err
	}
	var out []*model.Consumer
	for rows.Next() {
		c, err := scanConsumer(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, c := range out {
		if err := s.fillStats(ctx, c); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) DeleteConsumer(ctx context.Context, name string) error {
	res, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM consumers WHERE name = ?`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// ReadForConsumer returns the next events for a cursor-mode consumer
// without moving its cursor.
func (s *Store) ReadForConsumer(ctx context.Context, name string, limit int) (*model.Consumer, ReadResult, error) {
	c, err := s.GetConsumer(ctx, name)
	if err != nil {
		return nil, ReadResult{}, err
	}
	res, err := s.ReadEvents(ctx, c.Cursor, FilterOf(c), limit)
	if err != nil {
		return nil, ReadResult{}, err
	}
	_, _ = s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET last_read_at = ? WHERE name = ?`, time.Now().UnixMilli(), name)
	return c, res, nil
}

// AckCursor acknowledges everything up to upTo for a cursor-mode consumer.
// The cursor only moves forward and never past the log head.
func (s *Store) AckCursor(ctx context.Context, name string, upTo int64) (int64, error) {
	var cursor int64
	err := s.InTx(ctx, func(ctx context.Context) error {
		c, err := s.GetConsumer(ctx, name)
		if err != nil {
			return err
		}
		head, err := s.Head(ctx)
		if err != nil {
			return err
		}
		cursor = max(c.Cursor, min(upTo, head))
		_, err = s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET cursor = ?, last_ack_at = ? WHERE name = ?`,
			cursor, time.Now().UnixMilli(), name)
		return err
	})
	return cursor, err
}

// SetCursor moves a consumer to an explicit position (also backwards, for
// replays) and drops its outstanding leases.
func (s *Store) SetCursor(ctx context.Context, name string, cursor int64) error {
	return s.InTx(ctx, func(ctx context.Context) error {
		res, err := s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET cursor = ?, updated_at = ? WHERE name = ?`,
			max(cursor, 0), time.Now().UnixMilli(), name)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		_, err = s.conn(ctx).ExecContext(ctx, `DELETE FROM consumer_leases WHERE consumer = ?`, name)
		return err
	})
}

// ---------------------------------------------------------------------------
// Lease mode

var ErrNotLeaseConsumer = errors.New("consumer is not in lease mode")

// Claim leases up to limit events that are neither acknowledged nor leased
// by another worker (expired leases are claimable again). leaseTimeout of 0
// uses the consumer's default.
func (s *Store) Claim(ctx context.Context, name string, limit int, leaseTimeout time.Duration) ([]model.Event, error) {
	if limit <= 0 {
		limit = 10
	}
	var out []model.Event
	err := s.InTx(ctx, func(ctx context.Context) error {
		c, err := s.GetConsumer(ctx, name)
		if err != nil {
			return err
		}
		if c.Mode != ModeLease {
			return ErrNotLeaseConsumer
		}
		if leaseTimeout <= 0 {
			leaseTimeout = time.Duration(c.LeaseTimeout * float64(time.Second))
		}
		if err := s.advanceLeaseCursor(ctx, c); err != nil {
			return err
		}
		head, err := s.Head(ctx)
		if err != nil {
			return err
		}
		now := time.Now()
		cond, args := FilterOf(c).where("e")
		q := `SELECT ` + eventColumns + `, COALESCE(l.attempts, 0) FROM events e
			LEFT JOIN consumer_leases l ON l.consumer = ? AND l.seq = e.seq
			WHERE e.seq > ? AND e.seq <= ? AND (l.seq IS NULL OR (l.acked = 0 AND l.lease_until <= ?)) AND ` + cond +
			fmt.Sprintf(` ORDER BY e.seq LIMIT %d`, limit)
		rows, err := s.conn(ctx).QueryContext(ctx, q, append([]any{name, c.Cursor, head, now.UnixMilli()}, args...)...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var attempts int
			e, err := scanEvent(rows, &attempts)
			if err != nil {
				rows.Close()
				return err
			}
			e.Attempt = attempts + 1
			out = append(out, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		until := now.Add(leaseTimeout)
		for i := range out {
			out[i].LeaseExpiresAt = &until
			if _, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO consumer_leases (consumer, seq, acked, lease_until, attempts)
				VALUES (?, ?, 0, ?, 1)
				ON CONFLICT (consumer, seq) DO UPDATE SET lease_until = excluded.lease_until, attempts = consumer_leases.attempts + 1`,
				name, out[i].ID, until.UnixMilli()); err != nil {
				return err
			}
		}
		_, err = s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET last_read_at = ? WHERE name = ?`, now.UnixMilli(), name)
		return err
	})
	if out == nil {
		out = []model.Event{}
	}
	return out, err
}

// AckLeased acknowledges individual events of a lease-mode consumer and
// advances its cursor past every event that is now acknowledged.
func (s *Store) AckLeased(ctx context.Context, name string, seqs []int64) (acked int, cursor int64, err error) {
	err = s.InTx(ctx, func(ctx context.Context) error {
		c, err := s.GetConsumer(ctx, name)
		if err != nil {
			return err
		}
		if c.Mode != ModeLease {
			return ErrNotLeaseConsumer
		}
		for _, seq := range seqs {
			res, err := s.conn(ctx).ExecContext(ctx, `UPDATE consumer_leases SET acked = 1 WHERE consumer = ? AND seq = ? AND acked = 0`, name, seq)
			if err != nil {
				return err
			}
			n, _ := res.RowsAffected()
			acked += int(n)
		}
		if _, err := s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET last_ack_at = ? WHERE name = ?`, time.Now().UnixMilli(), name); err != nil {
			return err
		}
		if err := s.advanceLeaseCursor(ctx, c); err != nil {
			return err
		}
		cursor = c.Cursor
		return nil
	})
	return acked, cursor, err
}

// Nack releases leased events so they are redelivered after delay.
func (s *Store) Nack(ctx context.Context, name string, seqs []int64, delay time.Duration) (int, error) {
	released := 0
	err := s.InTx(ctx, func(ctx context.Context) error {
		c, err := s.GetConsumer(ctx, name)
		if err != nil {
			return err
		}
		if c.Mode != ModeLease {
			return ErrNotLeaseConsumer
		}
		until := time.Now().Add(delay).UnixMilli()
		for _, seq := range seqs {
			res, err := s.conn(ctx).ExecContext(ctx, `UPDATE consumer_leases SET lease_until = ? WHERE consumer = ? AND seq = ? AND acked = 0`, until, name, seq)
			if err != nil {
				return err
			}
			n, _ := res.RowsAffected()
			released += int(n)
		}
		return nil
	})
	if err == nil && released > 0 {
		s.notifyAppend() // wake waiting claimers
	}
	return released, err
}

// advanceLeaseCursor moves a lease consumer's cursor to just before its
// oldest matching event that isn't acknowledged yet, and drops lease rows
// that fall behind it. c.Cursor is updated in place.
func (s *Store) advanceLeaseCursor(ctx context.Context, c *model.Consumer) error {
	head, err := s.Head(ctx)
	if err != nil {
		return err
	}
	cond, args := FilterOf(c).where("e")
	var oldest sql.NullInt64
	q := `SELECT MIN(e.seq) FROM events e LEFT JOIN consumer_leases l ON l.consumer = ? AND l.seq = e.seq
		WHERE e.seq > ? AND e.seq <= ? AND (l.seq IS NULL OR l.acked = 0) AND ` + cond
	if err := s.conn(ctx).QueryRowContext(ctx, q, append([]any{c.Name, c.Cursor, head}, args...)...).Scan(&oldest); err != nil {
		return err
	}
	next := head
	if oldest.Valid {
		next = oldest.Int64 - 1
	}
	if next <= c.Cursor {
		return nil
	}
	if _, err := s.conn(ctx).ExecContext(ctx, `UPDATE consumers SET cursor = ? WHERE name = ?`, next, c.Name); err != nil {
		return err
	}
	if _, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM consumer_leases WHERE consumer = ? AND seq <= ?`, c.Name, next); err != nil {
		return err
	}
	c.Cursor = next
	return nil
}
