package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

type Poll struct {
	ID         string    `json:"id"`
	Chat       string    `json:"chat"`
	Sender     string    `json:"sender"`
	Question   string    `json:"question"`
	Options    []string  `json:"options"`
	Selectable int       `json:"selectable_count"`
	CreatedAt  time.Time `json:"created_at"`
}

type PollVoteRow struct {
	Voter   string    `json:"voter"`
	Options []string  `json:"options"`
	At      time.Time `json:"at"`
}

func (s *Store) PutPoll(ctx context.Context, p Poll) error {
	opts, _ := json.Marshal(p.Options)
	created := p.CreatedAt
	if created.IsZero() {
		created = time.Now()
	}
	retention := pollRetention
	if s.retention > retention {
		retention = s.retention
	}
	_, err := s.conn(ctx).ExecContext(ctx, `
		INSERT INTO polls (id, chat, sender, question, options, selectable, created_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO NOTHING`,
		p.ID, p.Chat, p.Sender, p.Question, string(opts), p.Selectable, ms(created), ms(time.Now().Add(retention)))
	return err
}

func (s *Store) GetPoll(ctx context.Context, id string) (*Poll, error) {
	var p Poll
	var opts string
	var created int64
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT id, chat, sender, question, options, selectable, created_at FROM polls WHERE id = ?`, id).
		Scan(&p.ID, &p.Chat, &p.Sender, &p.Question, &opts, &p.Selectable, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(opts), &p.Options)
	p.CreatedAt = fromMS(created)
	return &p, nil
}

// PutVote stores a voter's current selection (a new vote replaces the old one;
// an empty selection means the vote was withdrawn).
func (s *Store) PutVote(ctx context.Context, pollID, voter string, options []string, at time.Time) error {
	if options == nil {
		options = []string{}
	}
	opts, _ := json.Marshal(options)
	_, err := s.conn(ctx).ExecContext(ctx, `
		INSERT INTO poll_votes (poll_id, voter, options, ts) VALUES (?, ?, ?, ?)
		ON CONFLICT (poll_id, voter) DO UPDATE SET options = excluded.options, ts = excluded.ts
		WHERE excluded.ts >= poll_votes.ts`,
		pollID, voter, string(opts), ms(at))
	return err
}

func (s *Store) ListVotes(ctx context.Context, pollID string) ([]PollVoteRow, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT voter, options, ts FROM poll_votes WHERE poll_id = ? ORDER BY ts ASC`, pollID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PollVoteRow{}
	for rows.Next() {
		var v PollVoteRow
		var opts string
		var ts int64
		if err := rows.Scan(&v.Voter, &opts, &ts); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(opts), &v.Options)
		v.At = fromMS(ts)
		out = append(out, v)
	}
	return out, rows.Err()
}
