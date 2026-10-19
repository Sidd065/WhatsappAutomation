// Package webhook delivers the event log to registered HTTP endpoints.
//
// Every webhook is a consumer of the durable log with a persisted cursor: a
// worker delivers its matching events one at a time, in order, and only
// moves the cursor once the endpoint accepted the event. Failed deliveries
// are retried with capped backoff for as long as the event stays in the log
// (the retention window), across restarts.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

// backoff between retries of the same event; the last value repeats.
var backoff = []time.Duration{2 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute}

// idleRecheck bounds how long an idle worker waits before re-reading its
// state, as a safety net next to the append signal.
const idleRecheck = 30 * time.Second

type Dispatcher struct {
	cfg   *config.Config
	store *store.Store
	log   zerolog.Logger
	httpc *http.Client

	mu      sync.Mutex
	ctx     context.Context
	workers map[string]*worker
}

type worker struct {
	cancel context.CancelFunc
	wake   chan struct{}
	done   chan struct{}
}

func (w *worker) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func New(cfg *config.Config, st *store.Store, log zerolog.Logger) *Dispatcher {
	return &Dispatcher{
		cfg: cfg, store: st, log: log,
		httpc:   &http.Client{Timeout: cfg.WebhookTimeout},
		workers: map[string]*worker{},
	}
}

// Start syncs the webhook from the environment and starts one worker per
// enabled webhook. Workers stop when ctx ends.
func (d *Dispatcher) Start(ctx context.Context) error {
	d.mu.Lock()
	d.ctx = ctx
	d.mu.Unlock()
	if err := d.store.SyncEnvWebhook(ctx, d.cfg.WebhookURL, d.cfg.WebhookSecret, d.cfg.WebhookEvents); err != nil {
		return fmt.Errorf("syncing WA_WEBHOOK_URL webhook: %w", err)
	}
	return d.Reload(ctx)
}

// Reload starts and stops workers to match the stored webhooks, and wakes
// existing workers so they pick up configuration changes.
func (d *Dispatcher) Reload(ctx context.Context) error {
	hooks, err := d.store.ListWebhooks(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	keep := map[string]bool{}
	for _, h := range hooks {
		if !h.Enabled {
			continue
		}
		keep[h.ID] = true
		if w, ok := d.workers[h.ID]; ok {
			w.poke()
			continue
		}
		wctx, cancel := context.WithCancel(d.ctx)
		w := &worker{cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{})}
		d.workers[h.ID] = w
		go d.run(wctx, h.ID, w)
	}
	for id, w := range d.workers {
		if !keep[id] {
			w.cancel()
			delete(d.workers, id)
		}
	}
	return nil
}

// Wake makes a webhook's worker re-read its state now (e.g. after a replay).
func (d *Dispatcher) Wake(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if w := d.workers[id]; w != nil {
		w.poke()
	}
}

// Stop cancels all workers and waits for them to finish.
func (d *Dispatcher) Stop() {
	d.mu.Lock()
	workers := d.workers
	d.workers = map[string]*worker{}
	d.mu.Unlock()
	for _, w := range workers {
		w.cancel()
	}
	for _, w := range workers {
		<-w.done
	}
}

func (d *Dispatcher) run(ctx context.Context, id string, w *worker) {
	defer close(w.done)
	consumer := store.WebhookConsumer(id)
	log := d.log.With().Str("webhook", id).Logger()
	lastFailedSeq := int64(0)
	for ctx.Err() == nil {
		hook, err := d.store.GetWebhook(ctx, id)
		if errors.Is(err, store.ErrNotFound) {
			return
		} else if err != nil {
			log.Error().Err(err).Msg("Loading webhook failed")
			sleep(ctx, 5*time.Second, w.wake)
			continue
		}
		if !hook.Enabled {
			return
		}
		signal := d.store.AppendSignal()
		_, page, err := d.store.ReadForConsumer(ctx, consumer, 1)
		if err != nil {
			if ctx.Err() == nil {
				log.Error().Err(err).Msg("Reading event log failed")
				sleep(ctx, 5*time.Second, w.wake)
			}
			continue
		}
		if len(page.Events) == 0 {
			// Caught up: move past events that didn't match the filters so
			// they don't hold back pruning, then wait for new ones.
			if page.Next > hook.Status.Cursor {
				if _, err := d.store.AckCursor(ctx, consumer, page.Next); err != nil {
					log.Error().Err(err).Msg("Advancing webhook cursor failed")
				}
			}
			select {
			case <-ctx.Done():
			case <-signal:
			case <-w.wake:
			case <-time.After(idleRecheck):
			}
			continue
		}
		ev := page.Events[0]
		st := hook.Status
		attempt := 1
		if st.ConsecutiveFailures > 0 {
			if st.FailingEventID == ev.ID {
				attempt = st.ConsecutiveFailures + 1
				// Honor the persisted schedule, e.g. right after a restart.
				if st.NextRetryAt != nil && time.Until(*st.NextRetryAt) > 0 {
					sleep(ctx, time.Until(*st.NextRetryAt), w.wake)
					continue
				}
			} else if st.FailingEventID != 0 && st.FailingEventID != lastFailedSeq {
				log.Warn().Int64("event", st.FailingEventID).Msg("Event left the log before it could be delivered")
			}
		}
		status, err := d.deliver(ctx, hook, ev, attempt)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			if attempt > 1 {
				log.Info().Int64("event", ev.ID).Int("attempts", attempt).Msg("Webhook delivery succeeded after retries")
			}
			if err := d.store.WebhookDelivered(ctx, id, ev.ID, status); err != nil {
				log.Error().Err(err).Msg("Recording webhook delivery failed")
				sleep(ctx, 5*time.Second, w.wake)
			}
			continue
		}
		delay := backoff[min(attempt-1, len(backoff)-1)]
		if err := d.store.WebhookFailed(ctx, id, ev.ID, status, err.Error(), attempt, time.Now().Add(delay)); err != nil {
			log.Error().Err(err).Msg("Recording webhook failure failed")
		}
		lastFailedSeq = ev.ID
		lvl := log.Debug()
		if attempt == 1 || attempt%10 == 0 {
			lvl = log.Warn()
		}
		lvl.Err(err).Int64("event", ev.ID).Int("attempt", attempt).Str("retry_in", delay.String()).Msg("Webhook delivery failed; will retry")
		sleep(ctx, delay, w.wake)
	}
}

// sleep waits for d, or until woken or cancelled.
func sleep(ctx context.Context, d time.Duration, wake <-chan struct{}) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-wake:
	case <-t.C:
	}
}

// deliver performs one POST. Any non-2xx response counts as a failure.
func (d *Dispatcher) deliver(ctx context.Context, hook *model.Webhook, ev model.Event, attempt int) (int, error) {
	body, err := json.Marshal(ev)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "whatsapp-automation-webhook/2.0")
	req.Header.Set("X-Webhook-ID", hook.ID)
	if ev.ID > 0 {
		req.Header.Set("X-Event-ID", strconv.FormatInt(ev.ID, 10))
	}
	req.Header.Set("X-Event-Type", ev.Type)
	req.Header.Set("X-Delivery-Attempt", strconv.Itoa(attempt))
	req.Header.Set("X-Timestamp", ts)
	if hook.Secret != "" {
		req.Header.Set("X-Signature-256", "sha256="+Sign(hook.Secret, ts, body))
	}
	resp, err := d.httpc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// Sign computes the hex HMAC-SHA256 of "<timestamp>.<body>": receivers
// recompute it from the X-Timestamp header and the raw body.
func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Test sends a synthetic event (not part of the log) to a webhook now.
func (d *Dispatcher) Test(ctx context.Context, hook *model.Webhook) (int, error) {
	data, _ := json.Marshal(map[string]string{"message": "This is a test delivery from the WhatsApp automation server."})
	return d.deliver(ctx, hook, model.Event{Type: "webhook.test", Timestamp: time.Now(), Data: data}, 1)
}
