package webhook

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

func init() {
	// Keep retries fast in tests.
	backoff = []time.Duration{20 * time.Millisecond, 40 * time.Millisecond}
}

func openStore(t *testing.T, dir string) *store.Store {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "media"), 0o700); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(filepath.Join(dir, "app.db"), filepath.Join(dir, "media"), time.Hour, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func newDispatcher(st *store.Store) *Dispatcher {
	cfg := &config.Config{WebhookTimeout: 2 * time.Second, WebhookEvents: []string{"*"}}
	return New(cfg, st, zerolog.Nop())
}

// receiver records deliveries; fail controls whether it rejects them.
type receiver struct {
	t      *testing.T
	secret string
	mu     sync.Mutex
	got    []int64
	fail   atomic.Bool
	calls  atomic.Int32
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rc.calls.Add(1)
	body, _ := io.ReadAll(r.Body)
	if rc.fail.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if rc.secret != "" {
		if want := "sha256=" + Sign(rc.secret, r.Header.Get("X-Timestamp"), body); r.Header.Get("X-Signature-256") != want {
			rc.t.Errorf("bad signature")
		}
	}
	var ev model.Event
	if err := json.Unmarshal(body, &ev); err != nil {
		rc.t.Errorf("bad body: %v", err)
	}
	if r.Header.Get("X-Event-ID") != strconv.FormatInt(ev.ID, 10) || r.Header.Get("X-Event-Type") != ev.Type {
		rc.t.Errorf("headers don't match the event: %v", r.Header)
	}
	rc.mu.Lock()
	rc.got = append(rc.got, ev.ID)
	rc.mu.Unlock()
}

func (rc *receiver) ids() []int64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return append([]int64(nil), rc.got...)
}

func appendEvents(t *testing.T, st *store.Store, types ...string) {
	t.Helper()
	for _, typ := range types {
		if _, err := st.AppendEvent(context.Background(), store.NewEvent{Type: typ, Chat: "c", Data: map[string]string{"x": "y"}}); err != nil {
			t.Fatal(err)
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestOrderedFilteredDelivery(t *testing.T) {
	rc := &receiver{t: t, secret: "s3cret"}
	srv := httptest.NewServer(rc)
	defer srv.Close()
	st := openStore(t, t.TempDir())
	defer st.Close()
	ctx := context.Background()
	if err := st.CreateWebhook(ctx, &model.Webhook{URL: srv.URL, Secret: "s3cret", Enabled: true, Events: []string{"message.*"}}, 0); err != nil {
		t.Fatal(err)
	}
	d := newDispatcher(st)
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Stop()
	appendEvents(t, st, "message.received", "receipt.updated", "message.sent", "receipt.updated", "message.received")
	waitFor(t, "3 deliveries", func() bool { return len(rc.ids()) == 3 })
	got := rc.ids()
	if got[0] != 1 || got[1] != 3 || got[2] != 5 {
		t.Fatalf("delivered %v, want [1 3 5]", got)
	}
	hooks, _ := st.ListWebhooks(ctx)
	waitFor(t, "cursor at head", func() bool {
		hooks, _ = st.ListWebhooks(ctx)
		return hooks[0].Status.Cursor == 5
	})
	if s := hooks[0].Status; s.State != "idle" || s.Pending != 0 || s.LastSuccessAt == nil || s.ConsecutiveFailures != 0 {
		t.Fatalf("status after delivery: %+v", s)
	}
}

// TestDeliverySurvivesRestart: a webhook that is down keeps its position and
// retry state across a restart, and the new dispatcher delivers everything
// in order once the endpoint recovers, without resending delivered events.
func TestDeliverySurvivesRestart(t *testing.T) {
	rc := &receiver{t: t}
	srv := httptest.NewServer(rc)
	defer srv.Close()
	dir := t.TempDir()
	ctx := context.Background()

	st := openStore(t, dir)
	if err := st.CreateWebhook(ctx, &model.Webhook{ID: "wh1", URL: srv.URL, Enabled: true, Events: []string{"*"}}, 0); err != nil {
		t.Fatal(err)
	}
	d := newDispatcher(st)
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	appendEvents(t, st, "message.received")
	waitFor(t, "first delivery", func() bool { return len(rc.ids()) == 1 })

	// The endpoint goes down; new events pile up and fail.
	rc.fail.Store(true)
	appendEvents(t, st, "message.received", "message.sent")
	waitFor(t, "failures recorded", func() bool {
		w, _ := st.GetWebhook(ctx, "wh1")
		return w.Status.ConsecutiveFailures >= 2
	})
	w, _ := st.GetWebhook(ctx, "wh1")
	if w.Status.State != "retrying" || w.Status.FailingEventID != 2 || w.Status.LastStatusCode != 503 || w.Status.Pending != 2 || w.Status.LastError == "" {
		t.Fatalf("failure state: %+v", w.Status)
	}

	// "Restart": stop everything and reopen the database.
	d.Stop()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = openStore(t, dir)
	defer st.Close()
	w, _ = st.GetWebhook(ctx, "wh1")
	if w.Status.Cursor != 1 || w.Status.ConsecutiveFailures < 2 {
		t.Fatalf("state after reopening: %+v", w.Status)
	}
	rc.fail.Store(false)
	d = newDispatcher(st)
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Stop()
	waitFor(t, "backlog delivered", func() bool { return len(rc.ids()) == 3 })
	if got := rc.ids(); got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("deliveries %v, want [1 2 3] (in order, event 1 not resent)", got)
	}
	waitFor(t, "healthy status", func() bool {
		w, _ = st.GetWebhook(ctx, "wh1")
		return w.Status.ConsecutiveFailures == 0 && w.Status.Cursor == 3
	})
}

func TestReplayAndDisable(t *testing.T) {
	rc := &receiver{t: t}
	srv := httptest.NewServer(rc)
	defer srv.Close()
	st := openStore(t, t.TempDir())
	defer st.Close()
	ctx := context.Background()
	hook := &model.Webhook{ID: "wh2", URL: srv.URL, Enabled: true, Events: []string{"*"}}
	if err := st.CreateWebhook(ctx, hook, 0); err != nil {
		t.Fatal(err)
	}
	d := newDispatcher(st)
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Stop()
	appendEvents(t, st, "a.x", "a.x")
	waitFor(t, "initial deliveries", func() bool { return len(rc.ids()) == 2 })

	// Replay from event 1.
	if err := st.SetCursor(ctx, store.WebhookConsumer("wh2"), 0); err != nil {
		t.Fatal(err)
	}
	d.Wake("wh2")
	waitFor(t, "replayed deliveries", func() bool { return len(rc.ids()) == 4 })

	// Disabled webhooks stop receiving events.
	hook.Enabled = false
	if err := st.UpdateWebhook(ctx, hook); err != nil {
		t.Fatal(err)
	}
	if err := d.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	appendEvents(t, st, "a.x")
	time.Sleep(150 * time.Millisecond)
	if n := len(rc.ids()); n != 4 {
		t.Fatalf("disabled webhook received an event (%d deliveries)", n)
	}
	if w, _ := st.GetWebhook(ctx, "wh2"); w.Status.State != "disabled" || w.Status.Pending != 1 {
		t.Fatalf("disabled status: %+v", w.Status)
	}
}

func TestEnvWebhookSync(t *testing.T) {
	st := openStore(t, t.TempDir())
	defer st.Close()
	ctx := context.Background()
	appendEvents(t, st, "message.received") // before the env webhook exists
	if err := st.SyncEnvWebhook(ctx, "http://127.0.0.1:1/hook", "sec", []string{"message.*"}); err != nil {
		t.Fatal(err)
	}
	w, err := st.GetWebhook(ctx, store.EnvWebhookID)
	if err != nil || !w.FromEnv || w.Status.Cursor != 1 || w.Events[0] != "message.*" || !w.HasSecret {
		t.Fatalf("env webhook: %+v %v", w, err)
	}
	if err := st.SyncEnvWebhook(ctx, "", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetWebhook(ctx, store.EnvWebhookID); err == nil {
		t.Fatal("env webhook should be removed when WA_WEBHOOK_URL is unset")
	}
	if _, err := st.GetConsumer(ctx, store.WebhookConsumer(store.EnvWebhookID)); err == nil {
		t.Fatal("its consumer should be removed too")
	}
}
