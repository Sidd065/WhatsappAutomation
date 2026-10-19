// Package store persists the durable event log, its consumers, and the state
// tables (messages, chats, reactions, receipts, polls, webhooks) in a local
// SQLite database.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rs/zerolog"
	_ "modernc.org/sqlite"
)

var ErrNotFound = errors.New("not found")

type Store struct {
	db        *sql.DB
	log       zerolog.Logger
	retention time.Duration
	mediaDir  string

	// appended is closed (and replaced) whenever events are committed, waking
	// long-pollers, SSE streams and webhook workers.
	appendMu sync.Mutex
	appended chan struct{}
}

// pollRetention is how long poll definitions are kept so late votes can still
// be matched to option names.
const pollRetention = 30 * 24 * time.Hour

func Open(path, mediaDir string, retention time.Duration, log zerolog.Logger) (*Store, error) {
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(15000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// A single connection serializes access, which sidesteps SQLITE_BUSY under
	// concurrent writers and makes every transaction's view consistent with
	// the order events are appended in. Store calls inside InTx reuse the
	// transaction through the context, so they never wait on themselves.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, log: log, retention: retention, mediaDir: mediaDir, appended: make(chan struct{})}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrating app db: %w", err)
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Retention() time.Duration { return s.retention }

// ---------------------------------------------------------------------------
// Transactions

type txKey struct{}

type txState struct {
	tx          *sql.Tx
	afterCommit []func()
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// conn returns the transaction carried by ctx, or the database.
func (s *Store) conn(ctx context.Context) execer {
	if st, ok := ctx.Value(txKey{}).(*txState); ok {
		return st.tx
	}
	return s.db
}

// InTx runs fn in a transaction. Every store call made with the context
// passed to fn joins the transaction; nested InTx calls reuse it. Work that
// must only happen once the data is durable (waking event readers, deleting
// files) is deferred until commit.
func (s *Store) InTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := ctx.Value(txKey{}).(*txState); ok {
		return fn(ctx)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st := &txState{tx: tx}
	if err := fn(context.WithValue(ctx, txKey{}, st)); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, f := range st.afterCommit {
		f()
	}
	return nil
}

// afterCommit runs f once the transaction in ctx commits (or immediately
// when there is none).
func (s *Store) afterCommit(ctx context.Context, f func()) {
	if st, ok := ctx.Value(txKey{}).(*txState); ok {
		st.afterCommit = append(st.afterCommit, f)
		return
	}
	f()
}

// AppendSignal returns a channel that is closed the next time events are
// committed. Grab it before reading the log to avoid missing a wakeup.
func (s *Store) AppendSignal() <-chan struct{} {
	s.appendMu.Lock()
	defer s.appendMu.Unlock()
	return s.appended
}

func (s *Store) notifyAppend() {
	s.appendMu.Lock()
	close(s.appended)
	s.appended = make(chan struct{})
	s.appendMu.Unlock()
}

// ---------------------------------------------------------------------------
// Schema

var migrations = []string{
	// v1: initial schema (message table doubled as the inbound queue).
	`
CREATE TABLE messages (
	seq         INTEGER PRIMARY KEY AUTOINCREMENT,
	id          TEXT NOT NULL,
	chat        TEXT NOT NULL,
	sender      TEXT NOT NULL,
	from_me     INTEGER NOT NULL DEFAULT 0,
	type        TEXT NOT NULL,
	text        TEXT NOT NULL DEFAULT '',
	target_id   TEXT NOT NULL DEFAULT '',
	ts          INTEGER NOT NULL,
	received_at INTEGER NOT NULL,
	expires_at  INTEGER NOT NULL,
	status      INTEGER NOT NULL DEFAULT 0,
	edited      INTEGER NOT NULL DEFAULT 0,
	revoked     INTEGER NOT NULL DEFAULT 0,
	source      TEXT NOT NULL,
	media_path  TEXT NOT NULL DEFAULT '',
	payload     TEXT NOT NULL,
	raw         BLOB
);
CREATE UNIQUE INDEX idx_messages_chat_id ON messages(chat, id);
CREATE INDEX idx_messages_id ON messages(id);
CREATE INDEX idx_messages_chat_seq ON messages(chat, seq);
CREATE INDEX idx_messages_expires ON messages(expires_at);
CREATE INDEX idx_messages_target ON messages(target_id) WHERE target_id != '';

CREATE TABLE receipts (
	message_id  TEXT NOT NULL,
	chat        TEXT NOT NULL,
	participant TEXT NOT NULL,
	status      INTEGER NOT NULL,
	ts          INTEGER NOT NULL,
	PRIMARY KEY (message_id, participant)
);

CREATE TABLE chats (
	jid               TEXT PRIMARY KEY,
	alt_jid           TEXT NOT NULL DEFAULT '',
	type              TEXT NOT NULL,
	name              TEXT NOT NULL DEFAULT '',
	last_message_at   INTEGER NOT NULL DEFAULT 0,
	last_message      TEXT NOT NULL DEFAULT '',
	unread_count      INTEGER NOT NULL DEFAULT 0,
	ephemeral_seconds INTEGER NOT NULL DEFAULT 0,
	read_only         INTEGER NOT NULL DEFAULT 0,
	group_info        TEXT NOT NULL DEFAULT '',
	updated_at        INTEGER NOT NULL
);
CREATE INDEX idx_chats_last ON chats(last_message_at);
CREATE INDEX idx_chats_alt ON chats(alt_jid) WHERE alt_jid != '';

CREATE TABLE polls (
	id         TEXT PRIMARY KEY,
	chat       TEXT NOT NULL,
	sender     TEXT NOT NULL,
	question   TEXT NOT NULL,
	options    TEXT NOT NULL,
	selectable INTEGER NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
);

CREATE TABLE poll_votes (
	poll_id TEXT NOT NULL,
	voter   TEXT NOT NULL,
	options TEXT NOT NULL,
	ts      INTEGER NOT NULL,
	PRIMARY KEY (poll_id, voter)
);

CREATE TABLE webhooks (
	id         TEXT PRIMARY KEY,
	url        TEXT NOT NULL,
	events     TEXT NOT NULL,
	secret     TEXT NOT NULL DEFAULT '',
	enabled    INTEGER NOT NULL DEFAULT 1,
	created_at INTEGER NOT NULL
);

CREATE TABLE idempotency (
	key        TEXT PRIMARY KEY,
	status     INTEGER NOT NULL,
	response   BLOB NOT NULL,
	created_at INTEGER NOT NULL
);
`,
	// v2: durable event log with named consumers. Reactions, edits,
	// deletions, votes and group changes stop being message rows and become
	// events that update state. Pre-release data is discarded.
	`
DROP TABLE messages;
DROP TABLE receipts;
DROP TABLE polls;
DROP TABLE poll_votes;
DROP TABLE webhooks;
DROP TABLE idempotency;
DELETE FROM chats;

CREATE TABLE messages (
	seq         INTEGER PRIMARY KEY AUTOINCREMENT,
	id          TEXT NOT NULL,
	chat        TEXT NOT NULL,
	sender      TEXT NOT NULL,
	from_me     INTEGER NOT NULL DEFAULT 0,
	type        TEXT NOT NULL,
	text        TEXT NOT NULL DEFAULT '',
	ts          INTEGER NOT NULL,
	received_at INTEGER NOT NULL,
	expires_at  INTEGER NOT NULL,
	status      INTEGER NOT NULL DEFAULT 0,
	edited      INTEGER NOT NULL DEFAULT 0,
	revoked     INTEGER NOT NULL DEFAULT 0,
	source      TEXT NOT NULL,
	media_path  TEXT NOT NULL DEFAULT '',
	payload     TEXT NOT NULL,
	raw         BLOB
);
CREATE UNIQUE INDEX idx_messages_chat_id ON messages(chat, id);
CREATE INDEX idx_messages_id ON messages(id);
CREATE INDEX idx_messages_chat_seq ON messages(chat, seq);
CREATE INDEX idx_messages_expires ON messages(expires_at);

CREATE TABLE reactions (
	chat       TEXT NOT NULL,
	message_id TEXT NOT NULL,
	sender     TEXT NOT NULL,
	emoji      TEXT NOT NULL,
	ts         INTEGER NOT NULL,
	expires_at INTEGER NOT NULL,
	PRIMARY KEY (chat, message_id, sender)
);
CREATE INDEX idx_reactions_expires ON reactions(expires_at);

CREATE TABLE receipts (
	message_id  TEXT NOT NULL,
	chat        TEXT NOT NULL,
	participant TEXT NOT NULL,
	status      INTEGER NOT NULL,
	ts          INTEGER NOT NULL,
	PRIMARY KEY (message_id, participant)
);

CREATE TABLE polls (
	id         TEXT PRIMARY KEY,
	chat       TEXT NOT NULL,
	sender     TEXT NOT NULL,
	question   TEXT NOT NULL,
	options    TEXT NOT NULL,
	selectable INTEGER NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
);

CREATE TABLE poll_votes (
	poll_id TEXT NOT NULL,
	voter   TEXT NOT NULL,
	options TEXT NOT NULL,
	ts      INTEGER NOT NULL,
	PRIMARY KEY (poll_id, voter)
);

CREATE TABLE events (
	seq        INTEGER PRIMARY KEY AUTOINCREMENT,
	type       TEXT NOT NULL,
	chat       TEXT NOT NULL DEFAULT '',
	sender     TEXT NOT NULL DEFAULT '',
	from_me    INTEGER NOT NULL DEFAULT 0,
	payload    TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
);
CREATE INDEX idx_events_expires ON events(expires_at);
CREATE INDEX idx_events_chat ON events(chat, seq);

-- WhatsApp protocol messages already turned into events, so redeliveries
-- don't append duplicates.
CREATE TABLE event_dedupe (
	key        TEXT PRIMARY KEY,
	created_at INTEGER NOT NULL
);

CREATE TABLE consumers (
	name             TEXT PRIMARY KEY,
	kind             TEXT NOT NULL DEFAULT 'api',
	mode             TEXT NOT NULL DEFAULT 'cursor',
	types            TEXT NOT NULL DEFAULT '[]',
	chats            TEXT NOT NULL DEFAULT '[]',
	senders          TEXT NOT NULL DEFAULT '[]',
	from_me          INTEGER,
	lease_timeout_ms INTEGER NOT NULL DEFAULT 60000,
	cursor           INTEGER NOT NULL DEFAULT 0,
	created_at       INTEGER NOT NULL,
	updated_at       INTEGER NOT NULL,
	last_ack_at      INTEGER NOT NULL DEFAULT 0,
	last_read_at     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE consumer_leases (
	consumer    TEXT NOT NULL REFERENCES consumers(name) ON DELETE CASCADE,
	seq         INTEGER NOT NULL,
	acked       INTEGER NOT NULL DEFAULT 0,
	lease_until INTEGER NOT NULL DEFAULT 0,
	attempts    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (consumer, seq)
);

-- A webhook's filters and cursor live in its consumer ("webhook:<id>").
CREATE TABLE webhooks (
	id                   TEXT PRIMARY KEY,
	url                  TEXT NOT NULL,
	secret               TEXT NOT NULL DEFAULT '',
	enabled              INTEGER NOT NULL DEFAULT 1,
	from_env             INTEGER NOT NULL DEFAULT 0,
	created_at           INTEGER NOT NULL,
	consecutive_failures INTEGER NOT NULL DEFAULT 0,
	failing_seq          INTEGER NOT NULL DEFAULT 0,
	last_status          INTEGER NOT NULL DEFAULT 0,
	last_error           TEXT NOT NULL DEFAULT '',
	last_attempt_at      INTEGER NOT NULL DEFAULT 0,
	last_success_at      INTEGER NOT NULL DEFAULT 0,
	next_retry_at        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE idempotency (
	key        TEXT PRIMARY KEY,
	status     INTEGER NOT NULL,
	response   BLOB NOT NULL,
	created_at INTEGER NOT NULL
);
`,
}

func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)`); err != nil {
		return err
	}
	var version int
	err := s.db.QueryRowContext(ctx, `SELECT version FROM schema_version`).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := s.db.ExecContext(ctx, `INSERT INTO schema_version (version) VALUES (0)`); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	for i := version; i < len(migrations); i++ {
		err := s.InTx(ctx, func(ctx context.Context) error {
			if _, err := s.conn(ctx).ExecContext(ctx, migrations[i]); err != nil {
				return fmt.Errorf("migration %d: %w", i+1, err)
			}
			_, err := s.conn(ctx).ExecContext(ctx, `UPDATE schema_version SET version = ?`, i+1)
			return err
		})
		if err != nil {
			return err
		}
		if i > 0 {
			s.log.Info().Int("version", i+1).Msg("Upgraded app database schema")
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Retention

// RunJanitor prunes expired state and events every interval until ctx ends.
func (s *Store) RunJanitor(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if res, err := s.Prune(ctx); err != nil {
			s.log.Error().Err(err).Msg("Pruning expired data failed")
		} else if res.Messages > 0 || res.Events > 0 {
			s.log.Info().Int("messages", res.Messages).Int("events", res.Events).Msg("Pruned expired data")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type PruneResult struct {
	Messages int
	Events   int
}

// Prune deletes expired messages (with media), reactions, receipts, polls,
// dedupe keys and idempotency records, and prunes the event log (see
// PruneEvents).
func (s *Store) Prune(ctx context.Context) (PruneResult, error) {
	var res PruneResult
	now := time.Now().UnixMilli()
	paths, err := s.collectMediaPaths(ctx, `SELECT media_path FROM messages WHERE expires_at < ? AND media_path != ''`, now)
	if err != nil {
		return res, err
	}
	r, err := s.db.ExecContext(ctx, `DELETE FROM messages WHERE expires_at < ?`, now)
	if err != nil {
		return res, err
	}
	n, _ := r.RowsAffected()
	res.Messages = int(n)
	s.removeFiles(paths)
	cutoff := now - s.retention.Milliseconds()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`DELETE FROM receipts WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.id = receipts.message_id)`, nil},
		{`DELETE FROM reactions WHERE expires_at < ?`, []any{now}},
		{`DELETE FROM polls WHERE expires_at < ?`, []any{now}},
		{`DELETE FROM poll_votes WHERE NOT EXISTS (SELECT 1 FROM polls p WHERE p.id = poll_votes.poll_id)`, nil},
		{`DELETE FROM event_dedupe WHERE created_at < ?`, []any{cutoff}},
		{`DELETE FROM idempotency WHERE created_at < ?`, []any{cutoff}},
	} {
		if _, err := s.db.ExecContext(ctx, q.sql, q.args...); err != nil {
			return res, err
		}
	}
	if res.Events, err = s.PruneEvents(ctx); err != nil {
		return res, err
	}
	s.sweepMediaDir()
	return res, nil
}

func (s *Store) collectMediaPaths(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		paths = append(paths, p)
	}
	return paths, rows.Err()
}

func (s *Store) removeFiles(paths []string) {
	for _, p := range paths {
		if err := os.Remove(filepath.Join(s.mediaDir, filepath.Base(p))); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.log.Warn().Err(err).Str("path", p).Msg("Removing media file failed")
		}
	}
}

// sweepMediaDir removes cached media files older than the retention window
// that are no longer referenced (e.g. left behind by a crash).
func (s *Store) sweepMediaDir() {
	entries, err := os.ReadDir(s.mediaDir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-s.retention - time.Hour)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil || info.ModTime().After(cutoff) {
			continue
		}
		_ = os.Remove(filepath.Join(s.mediaDir, e.Name()))
	}
}

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func fromMS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}

func timePtr(v int64) *time.Time {
	if v == 0 {
		return nil
	}
	t := time.UnixMilli(v)
	return &t
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// GetIdempotent returns a previously stored response for an idempotency key.
func (s *Store) GetIdempotent(ctx context.Context, key string) (int, []byte, bool, error) {
	var status int
	var body []byte
	err := s.conn(ctx).QueryRowContext(ctx, `SELECT status, response FROM idempotency WHERE key = ?`, key).Scan(&status, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	return status, body, err == nil, err
}

func (s *Store) PutIdempotent(ctx context.Context, key string, status int, body []byte) error {
	_, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO idempotency (key, status, response, created_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (key) DO NOTHING`, key, status, body, time.Now().UnixMilli())
	return err
}
