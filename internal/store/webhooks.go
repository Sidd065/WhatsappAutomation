package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"whatsapp-automation/internal/model"
)

// EnvWebhookID is the webhook configured through WA_WEBHOOK_URL.
const EnvWebhookID = "env"

// WebhookConsumer is the name of the consumer that tracks a webhook's position.
func WebhookConsumer(id string) string { return "webhook:" + id }

const webhookColumns = `w.id, w.url, w.secret, w.enabled, w.from_env, w.created_at, w.consecutive_failures, w.failing_seq,
	w.last_status, w.last_error, w.last_attempt_at, w.last_success_at, w.next_retry_at`

func (s *Store) scanWebhook(ctx context.Context, row interface{ Scan(...any) error }) (*model.Webhook, error) {
	var w model.Webhook
	var enabled, fromEnv int
	var created, lastAttempt, lastSuccess, nextRetry int64
	st := &w.Status
	if err := row.Scan(&w.ID, &w.URL, &w.Secret, &enabled, &fromEnv, &created, &st.ConsecutiveFailures, &st.FailingEventID,
		&st.LastStatusCode, &st.LastError, &lastAttempt, &lastSuccess, &nextRetry); err != nil {
		return nil, err
	}
	w.Enabled, w.FromEnv, w.HasSecret = enabled == 1, fromEnv == 1, w.Secret != ""
	w.CreatedAt = fromMS(created)
	st.LastAttemptAt, st.LastSuccessAt, st.NextRetryAt = timePtr(lastAttempt), timePtr(lastSuccess), timePtr(nextRetry)
	if st.ConsecutiveFailures == 0 {
		st.FailingEventID, st.NextRetryAt = 0, nil
	}
	return &w, nil
}

// fillWebhook adds the filters, cursor and backlog from the webhook's consumer.
func (s *Store) fillWebhook(ctx context.Context, w *model.Webhook) error {
	c, err := s.GetConsumer(ctx, WebhookConsumer(w.ID))
	if err != nil {
		return err
	}
	w.Events, w.Chats, w.Senders, w.FromMe = c.Types, c.Chats, c.Senders, c.FromMe
	w.Status.Cursor = c.Cursor
	if w.Status.Pending, err = s.CountEvents(ctx, c.Cursor, FilterOf(c)); err != nil {
		return err
	}
	switch {
	case !w.Enabled:
		w.Status.State = "disabled"
	case w.Status.ConsecutiveFailures > 0:
		w.Status.State = "retrying"
	case w.Status.Pending == 0:
		w.Status.State = "idle"
	default:
		w.Status.State = "delivering"
	}
	return nil
}

func (s *Store) GetWebhook(ctx context.Context, id string) (*model.Webhook, error) {
	w, err := s.scanWebhook(ctx, s.conn(ctx).QueryRowContext(ctx, `SELECT `+webhookColumns+` FROM webhooks w WHERE w.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	return w, s.fillWebhook(ctx, w)
}

func (s *Store) ListWebhooks(ctx context.Context) ([]*model.Webhook, error) {
	rows, err := s.conn(ctx).QueryContext(ctx, `SELECT `+webhookColumns+` FROM webhooks w ORDER BY w.created_at`)
	if err != nil {
		return nil, err
	}
	var out []*model.Webhook
	for rows.Next() {
		w, err := s.scanWebhook(ctx, rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, w)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, w := range out {
		if err := s.fillWebhook(ctx, w); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CreateWebhook stores a webhook and its consumer. Events after
// initialCursor will be delivered.
func (s *Store) CreateWebhook(ctx context.Context, w *model.Webhook, initialCursor int64) error {
	if w.ID == "" {
		b := make([]byte, 8)
		_, _ = rand.Read(b)
		w.ID = "wh_" + hex.EncodeToString(b)
	}
	w.CreatedAt = time.Now()
	return s.InTx(ctx, func(ctx context.Context) error {
		if _, err := s.conn(ctx).ExecContext(ctx, `INSERT INTO webhooks (id, url, secret, enabled, from_env, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
			w.ID, w.URL, w.Secret, boolInt(w.Enabled), boolInt(w.FromEnv), ms(w.CreatedAt)); err != nil {
			return err
		}
		_, _, err := s.PutConsumer(ctx, webhookConsumerConfig(w), initialCursor)
		return err
	})
}

func webhookConsumerConfig(w *model.Webhook) ConsumerConfig {
	return ConsumerConfig{
		Name: WebhookConsumer(w.ID), Kind: KindWebhook, Mode: ModeCursor,
		Filter: EventFilter{Types: w.Events, Chats: w.Chats, Senders: w.Senders, FromMe: w.FromMe},
	}
}

// UpdateWebhook saves URL, secret, enabled flag and filters.
func (s *Store) UpdateWebhook(ctx context.Context, w *model.Webhook) error {
	return s.InTx(ctx, func(ctx context.Context) error {
		res, err := s.conn(ctx).ExecContext(ctx, `UPDATE webhooks SET url = ?, secret = ?, enabled = ? WHERE id = ?`,
			w.URL, w.Secret, boolInt(w.Enabled), w.ID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		_, _, err = s.PutConsumer(ctx, webhookConsumerConfig(w), 0)
		return err
	})
}

func (s *Store) DeleteWebhook(ctx context.Context, id string) error {
	return s.InTx(ctx, func(ctx context.Context) error {
		res, err := s.conn(ctx).ExecContext(ctx, `DELETE FROM webhooks WHERE id = ?`, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		err = s.DeleteConsumer(ctx, WebhookConsumer(id))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return err
	})
}

// WebhookDelivered records a successful delivery of event seq and moves the
// webhook's cursor past it.
func (s *Store) WebhookDelivered(ctx context.Context, id string, seq int64, status int) error {
	return s.InTx(ctx, func(ctx context.Context) error {
		now := time.Now().UnixMilli()
		if _, err := s.conn(ctx).ExecContext(ctx, `UPDATE webhooks SET consecutive_failures = 0, failing_seq = 0, last_status = ?,
			last_error = '', last_attempt_at = ?, last_success_at = ?, next_retry_at = 0 WHERE id = ?`, status, now, now, id); err != nil {
			return err
		}
		_, err := s.AckCursor(ctx, WebhookConsumer(id), seq)
		return err
	})
}

// WebhookFailed records a failed delivery attempt of event seq.
func (s *Store) WebhookFailed(ctx context.Context, id string, seq int64, status int, msg string, failures int, nextRetry time.Time) error {
	_, err := s.conn(ctx).ExecContext(ctx, `UPDATE webhooks SET consecutive_failures = ?, failing_seq = ?, last_status = ?,
		last_error = ?, last_attempt_at = ?, next_retry_at = ? WHERE id = ?`,
		failures, seq, status, msg, time.Now().UnixMilli(), ms(nextRetry), id)
	return err
}

// ResetWebhookFailures clears the retry state (e.g. after a replay).
func (s *Store) ResetWebhookFailures(ctx context.Context, id string) error {
	_, err := s.conn(ctx).ExecContext(ctx, `UPDATE webhooks SET consecutive_failures = 0, failing_seq = 0, next_retry_at = 0 WHERE id = ?`, id)
	return err
}

// SyncEnvWebhook creates/updates the webhook configured through the
// environment, or removes it when url is empty.
func (s *Store) SyncEnvWebhook(ctx context.Context, url, secret string, types []string) error {
	existing, err := s.GetWebhook(ctx, EnvWebhookID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if url == "" {
		if existing != nil {
			return s.DeleteWebhook(ctx, EnvWebhookID)
		}
		return nil
	}
	w := &model.Webhook{ID: EnvWebhookID, URL: url, Secret: secret, Events: types, Enabled: true, FromEnv: true}
	if existing == nil {
		head, err := s.Head(ctx)
		if err != nil {
			return err
		}
		return s.CreateWebhook(ctx, w, head)
	}
	w.Chats, w.Senders, w.FromMe = existing.Chats, existing.Senders, existing.FromMe
	return s.UpdateWebhook(ctx, w)
}
