package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/events"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
	"whatsapp-automation/internal/webhook"
)

// newTestServer builds a server with real (unpaired) dependencies in a temp dir.
func newTestServer(t *testing.T) (*Server, http.Handler) {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{
		DataDir: dir, APIKey: "test-key", DeviceName: "test", MessageRetention: time.Hour,
		MaxUploadSize: 1 << 20, FetchTimeout: time.Second, FFmpegPath: "ffmpeg",
		WebhookTimeout: time.Second, PresenceOnConnect: "none", NumberCheckCache: time.Hour,
	}
	if err := os.MkdirAll(cfg.MediaDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	log := zerolog.Nop()
	st, err := store.Open(cfg.AppDBPath(), cfg.MediaDir(), cfg.MessageRetention, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	mgr, err := wa.NewManager(context.Background(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	hub := events.NewHub()
	media := wa.NewMediaService(mgr, st, cfg, log)
	proc := wa.NewProcessor(mgr, cfg, st, hub, media, log)
	sender := wa.NewSender(mgr, proc, media, st, hub, cfg, log)
	hooks := webhook.New(cfg, st, log)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); hooks.Stop() })
	if err := hooks.Start(ctx); err != nil {
		t.Fatal(err)
	}
	s := NewServer(Deps{Config: cfg, Log: log, Manager: mgr, Processor: proc, Sender: sender, Media: media, Store: st, Hub: hub, Webhooks: hooks})
	return s, s.Handler()
}

var auth = []string{"Authorization", "Bearer test-key"}

func do(t *testing.T, h http.Handler, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decoding %s: %v", rec.Body, err)
	}
	return v
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var resp struct {
		Error struct{ Code string } `json:"error"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	return resp.Error.Code
}

func appendEvent(t *testing.T, s *Server, typ, chat string) int64 {
	t.Helper()
	seq, err := s.store.AppendEvent(context.Background(), store.NewEvent{Type: typ, Chat: chat, Sender: chat, Data: map[string]string{"k": "v"}})
	if err != nil {
		t.Fatal(err)
	}
	return seq
}

func TestAuth(t *testing.T) {
	_, h := newTestServer(t)
	if rec := do(t, h, "GET", "/healthz", ""); rec.Code != 200 {
		t.Fatalf("healthz should be public: %d", rec.Code)
	}
	for _, path := range []string{"/api/session", "/openapi.yaml"} {
		if rec := do(t, h, "GET", path, ""); rec.Code != 401 || errCode(t, rec) != "unauthorized" {
			t.Fatalf("%s without key: %d", path, rec.Code)
		}
	}
	for _, path := range []string{"/", "/pair", "/docs"} {
		if rec := do(t, h, "GET", path, ""); rec.Code != 401 || !strings.Contains(rec.Body.String(), "API key required") {
			t.Fatalf("%s without key should render an HTML hint: %d", path, rec.Code)
		}
	}
	if rec := do(t, h, "GET", "/api/session", "", "Authorization", "Bearer wrong"); rec.Code != 401 {
		t.Fatalf("wrong key: %d", rec.Code)
	}
	for _, hdr := range [][]string{auth, {"X-API-Key", "test-key"}} {
		if rec := do(t, h, "GET", "/api/session", "", hdr...); rec.Code != 200 {
			t.Fatalf("valid key via %s: %d %s", hdr[0], rec.Code, rec.Body)
		}
	}
	for _, path := range []string{"/api/session?api_key=test-key", "/docs?key=test-key", "/openapi.yaml?key=test-key"} {
		if rec := do(t, h, "GET", path, ""); rec.Code != 200 {
			t.Fatalf("%s: %d", path, rec.Code)
		}
	}
	if rec := do(t, h, "GET", "/healthz", ""); rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("security headers missing")
	}
}

func TestNotLoggedInErrors(t *testing.T) {
	_, h := newTestServer(t)
	rec := do(t, h, "POST", "/api/send/text", `{"to":"919876543210","text":"hi"}`, auth...)
	if rec.Code != http.StatusConflict || errCode(t, rec) != "not_logged_in" {
		t.Fatalf("send while logged out: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, h, "POST", "/api/send/text", `{"to":"919876543210","txt":"typo"}`, auth...)
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "unknown field") {
		t.Fatalf("unknown field should be rejected: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, h, "POST", "/api/send/text", `{"to":"abc","text":"hi"}`, auth...)
	if rec.Code != 400 {
		t.Fatalf("bad recipient: %d %s", rec.Code, rec.Body)
	}
}

func TestMessageQueries(t *testing.T) {
	s, h := newTestServer(t)
	ctx := context.Background()
	for i, id := range []string{"M1", "M2", "M3"} {
		m := &model.Message{ID: id, Chat: "919800000001@s.whatsapp.net", ChatType: model.ChatUser, Sender: "919800000001@s.whatsapp.net",
			Type: model.TypeText, Text: "msg " + id, Timestamp: time.Now().Add(time.Duration(i) * time.Second), Source: model.SourceLive}
		if _, err := s.store.InsertMessage(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	rec := do(t, h, "GET", "/api/messages?limit=2", "", auth...)
	list := decode[messageList](t, rec)
	if list.Count != 2 || !list.HasMore || list.Messages[0].ID != "M3" || list.Order != "desc" {
		t.Fatalf("newest first: %s", rec.Body)
	}
	if strings.Contains(rec.Body.String(), `"seq"`) {
		t.Fatal("message rows must not expose seq (event ids are the only seqs)")
	}
	rec = do(t, h, "GET", "/api/messages?cursor="+strconv.FormatInt(list.NextCursor, 10), "", auth...)
	list = decode[messageList](t, rec)
	if list.Count != 1 || list.Messages[0].ID != "M1" || list.HasMore {
		t.Fatalf("cursor page: %s", rec.Body)
	}
	rec = do(t, h, "GET", "/api/chats/919800000001/messages?order=asc", "", auth...)
	list = decode[messageList](t, rec)
	if list.Count != 3 || list.Messages[0].ID != "M1" {
		t.Fatalf("chat messages: %s", rec.Body)
	}
	if rec := do(t, h, "GET", "/api/messages/nope", "", auth...); rec.Code != 404 || errCode(t, rec) != "message_not_found" {
		t.Fatalf("missing message: %d", rec.Code)
	}
}

func TestConsumersAndEvents(t *testing.T) {
	s, h := newTestServer(t)
	appendEvent(t, s, "message.received", "919800000001@s.whatsapp.net") // before the consumer exists

	for _, c := range []struct {
		body string
		want int
	}{
		{`{"name":"bad name!"}`, 400},
		{`{"name":"bot","types":["mesage.received"]}`, 400},
		{`{"name":"bot","mode":"fifo"}`, 400},
		{`{"name":"bot","start":"yesterday"}`, 400},
		{`{"name":"bot","types":["message.*"],"from_me":false}`, 201},
		{`{"name":"bot","types":["message.received"],"from_me":false}`, 200}, // update keeps position
	} {
		if rec := do(t, h, "POST", "/api/consumers", c.body, auth...); rec.Code != c.want {
			t.Fatalf("POST /api/consumers %s: %d %s", c.body, rec.Code, rec.Body)
		}
	}
	c := decode[model.Consumer](t, do(t, h, "GET", "/api/consumers/bot", "", auth...))
	if c.Cursor != 1 || c.Types[0] != "message.received" || c.FromMe == nil || *c.FromMe {
		t.Fatalf("consumer: %+v", c)
	}

	appendEvent(t, s, "message.received", "919800000001@s.whatsapp.net") // 2
	appendEvent(t, s, "receipt.updated", "919800000001@s.whatsapp.net")  // 3
	page := decode[eventPage](t, do(t, h, "GET", "/api/events?consumer=bot", "", auth...))
	if len(page.Events) != 1 || page.Events[0].ID != 2 || page.NextCursor != 3 || page.Consumer != "bot" {
		t.Fatalf("consumer read: %+v", page)
	}
	ack := do(t, h, "POST", "/api/events/ack", `{"consumer":"bot","up_to_seq":3}`, auth...)
	if ack.Code != 200 || !strings.Contains(ack.Body.String(), `"cursor":3`) {
		t.Fatalf("ack: %d %s", ack.Code, ack.Body)
	}
	if rec := do(t, h, "POST", "/api/events/ack", `{"consumer":"bot","ids":[2]}`, auth...); rec.Code != 400 {
		t.Fatalf("ids on a cursor consumer: %d", rec.Code)
	}

	// Long-poll: the request returns as soon as a matching event is appended.
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- do(t, h, "GET", "/api/events?consumer=bot&wait=10s", "", auth...) }()
	time.Sleep(150 * time.Millisecond)
	appendEvent(t, s, "receipt.updated", "x") // doesn't match; keeps waiting
	time.Sleep(100 * time.Millisecond)
	seq := appendEvent(t, s, "message.received", "919800000002@s.whatsapp.net")
	select {
	case rec := <-done:
		page := decode[eventPage](t, rec)
		if len(page.Events) != 1 || page.Events[0].ID != seq {
			t.Fatalf("long-poll result: %s", rec.Body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long-poll did not return after an append")
	}
	// Unacknowledged events come back immediately on the next read.
	start := time.Now()
	page = decode[eventPage](t, do(t, h, "GET", "/api/events?consumer=bot&wait=0.3", "", auth...))
	if len(page.Events) != 1 || time.Since(start) > 2*time.Second {
		t.Fatalf("unacked event should be returned immediately: %+v", page)
	}
	if rec := do(t, h, "GET", "/api/events?consumer=bot&wait=10m", "", auth...); rec.Code != 400 {
		t.Fatalf("wait above the cap: %d", rec.Code)
	}

	// Ad-hoc reads with filters.
	page = decode[eventPage](t, do(t, h, "GET", "/api/events?after=0&types=receipt.updated", "", auth...))
	if len(page.Events) != 2 {
		t.Fatalf("ad-hoc filtered read: %+v", page)
	}
	if rec := do(t, h, "GET", "/api/events/2", "", auth...); rec.Code != 200 || decode[model.Event](t, rec).ID != 2 {
		t.Fatalf("get event: %d %s", rec.Code, rec.Body)
	}

	list := decode[struct {
		Consumers []model.Consumer `json:"consumers"`
		Head      int64            `json:"head"`
	}](t, do(t, h, "GET", "/api/consumers", "", auth...))
	if len(list.Consumers) != 1 || list.Head != seq || list.Consumers[0].Pending != 1 {
		t.Fatalf("consumer list: %+v", list)
	}
	if rec := do(t, h, "DELETE", "/api/consumers/bot", "", auth...); rec.Code != 200 {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/api/events?consumer=bot", "", auth...); rec.Code != 404 {
		t.Fatalf("read after delete: %d", rec.Code)
	}
}

func TestLeaseAPI(t *testing.T) {
	s, h := newTestServer(t)
	if rec := do(t, h, "POST", "/api/consumers", `{"name":"workers","mode":"lease","lease_timeout":"30s","start":"earliest"}`, auth...); rec.Code != 201 {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	appendEvent(t, s, "message.received", "a")
	appendEvent(t, s, "message.received", "b")
	if rec := do(t, h, "GET", "/api/events?consumer=workers", "", auth...); rec.Code != 400 {
		t.Fatalf("lease consumers must claim: %d", rec.Code)
	}
	type claimed struct {
		Events []model.Event `json:"events"`
	}
	claim := func() []model.Event {
		rec := do(t, h, "POST", "/api/events/claim", `{"consumer":"workers","limit":1}`, auth...)
		if rec.Code != 200 {
			t.Fatalf("claim: %d %s", rec.Code, rec.Body)
		}
		return decode[claimed](t, rec).Events
	}
	a, b := claim(), claim()
	if len(a) != 1 || len(b) != 1 || a[0].ID == b[0].ID || a[0].LeaseExpiresAt == nil {
		t.Fatalf("competing claims: %+v %+v", a, b)
	}
	if rec := do(t, h, "POST", "/api/events/nack", `{"consumer":"workers","ids":[`+strconv.FormatInt(b[0].ID, 10)+`]}`, auth...); rec.Code != 200 {
		t.Fatalf("nack: %d %s", rec.Code, rec.Body)
	}
	again := claim()
	if len(again) != 1 || again[0].ID != b[0].ID || again[0].Attempt != 2 {
		t.Fatalf("redelivery after nack: %+v", again)
	}
	rec := do(t, h, "POST", "/api/events/ack", `{"consumer":"workers","ids":[1,2]}`, auth...)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"cursor":2`) {
		t.Fatalf("ack: %d %s", rec.Code, rec.Body)
	}
	// Claims long-poll too.
	done := make(chan []model.Event)
	go func() {
		done <- decode[claimed](t, do(t, h, "POST", "/api/events/claim", `{"consumer":"workers","wait":"5s"}`, auth...)).Events
	}()
	time.Sleep(150 * time.Millisecond)
	seq := appendEvent(t, s, "message.received", "c")
	select {
	case evs := <-done:
		if len(evs) != 1 || evs[0].ID != seq {
			t.Fatalf("long-poll claim: %+v", evs)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("claim did not return after an append")
	}
}

func TestEventStreamResume(t *testing.T) {
	s, h := newTestServer(t)
	srv := httptest.NewServer(h)
	defer srv.Close()
	appendEvent(t, s, "message.received", "a") // 1
	appendEvent(t, s, "receipt.updated", "a")  // 2
	appendEvent(t, s, "message.sent", "a")     // 3

	req, _ := http.NewRequest("GET", srv.URL+"/api/events/stream?types=message.*", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Last-Event-ID", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	ids := make(chan string, 10)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if line := sc.Text(); strings.HasPrefix(line, "id: ") {
				ids <- strings.TrimPrefix(line, "id: ")
			}
		}
	}()
	next := func() string {
		select {
		case id := <-ids:
			return id
		case <-time.After(5 * time.Second):
			t.Fatal("no event on the stream")
			return ""
		}
	}
	if got := next(); got != "3" {
		t.Fatalf("resume after 1 with a message.* filter should yield 3 first, got %s", got)
	}
	appendEvent(t, s, "message.received", "a") // 4, live
	if got := next(); got != "4" {
		t.Fatalf("live event: got %s", got)
	}
}

func TestWebhookAPI(t *testing.T) {
	s, h := newTestServer(t)
	if rec := do(t, h, "POST", "/api/webhooks", `{"url":"ftp://x"}`, auth...); rec.Code != 400 {
		t.Fatalf("bad url accepted: %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/api/webhooks", `{"url":"http://localhost:1/x","events":["mesage.received"]}`, auth...); rec.Code != 400 {
		t.Fatalf("bad event accepted: %d", rec.Code)
	}
	rec := do(t, h, "POST", "/api/webhooks", `{"url":"http://127.0.0.1:1/x","events":["message.*"],"secret":"s","enabled":false}`, auth...)
	if rec.Code != 201 || strings.Contains(rec.Body.String(), `"secret"`) {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	hook := decode[model.Webhook](t, rec)
	if !hook.HasSecret || hook.Status.State != "disabled" {
		t.Fatalf("created webhook: %+v", hook)
	}
	appendEvent(t, s, "message.received", "a")
	appendEvent(t, s, "message.received", "a")
	rec = do(t, h, "PATCH", "/api/webhooks/"+hook.ID, `{"chats":["919800000009"]}`, auth...)
	if rec.Code != 200 || decode[model.Webhook](t, rec).Chats[0] != "919800000009@s.whatsapp.net" {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, h, "POST", "/api/webhooks/"+hook.ID+"/replay", `{"from_seq":1}`, auth...)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"cursor":0`) {
		t.Fatalf("replay: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/api/webhooks/"+hook.ID+"/replay", `{}`, auth...); rec.Code != 400 {
		t.Fatalf("replay without from_seq: %d", rec.Code)
	}
	// Webhook consumers can't be driven through the consumer API.
	if rec := do(t, h, "POST", "/api/events/ack", `{"consumer":"webhook:`+hook.ID+`","up_to_seq":2}`, auth...); rec.Code != 400 {
		t.Fatalf("ack on a webhook consumer: %d", rec.Code)
	}
	if rec := do(t, h, "DELETE", "/api/webhooks/"+hook.ID, "", auth...); rec.Code != 200 {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/api/webhooks/"+hook.ID, "", auth...); rec.Code != 404 {
		t.Fatalf("deleted webhook still found: %d", rec.Code)
	}
}

func TestMultipartDecode(t *testing.T) {
	s, _ := newTestServer(t)
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("to", "919876543210")
	_ = mw.WriteField("caption", "hello")
	_ = mw.WriteField("view_once", "true")
	_ = mw.WriteField("mentions", "111,222")
	fw, _ := mw.CreateFormFile("file", "pic.png")
	_, _ = fw.Write([]byte("PNGDATA"))
	_ = mw.Close()
	req := httptest.NewRequest("POST", "/api/send/image", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	var dst sendMediaReq
	file, err := s.decodeSend(req, &dst)
	if err != nil {
		t.Fatal(err)
	}
	if dst.To != "919876543210" || dst.Caption != "hello" || !dst.ViewOnce || len(dst.Mentions) != 2 {
		t.Fatalf("fields: %+v", dst)
	}
	if file == nil || file.name != "pic.png" || string(file.data) != "PNGDATA" {
		t.Fatalf("file: %+v", file)
	}
}

func TestIdempotencyReplay(t *testing.T) {
	s, _ := newTestServer(t)
	calls := 0
	h := s.wrap(s.idempotent(func(w http.ResponseWriter, r *http.Request) error {
		calls++
		return writeJSON(w, 200, map[string]any{"n": calls})
	}))
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest("POST", "/api/send/text", nil)
		req.Header.Set("Idempotency-Key", "abc")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if !strings.Contains(rec.Body.String(), `"n":1`) {
			t.Fatalf("attempt %d: %s", i, rec.Body)
		}
		if i == 1 && rec.Header().Get("Idempotent-Replayed") != "true" {
			t.Fatal("replay header missing")
		}
	}
	if calls != 1 {
		t.Fatalf("handler ran %d times", calls)
	}
}

func TestHelpers(t *testing.T) {
	for in, want := range map[string]string{
		"https://chat.whatsapp.com/AbC123?x=1": "AbC123",
		"chat.whatsapp.com/AbC123":             "AbC123",
		"AbC123":                               "AbC123",
	} {
		if got := inviteCode(in); got != want {
			t.Errorf("inviteCode(%q) = %q", in, got)
		}
	}
	if _, err := timeParam("2026-01-02T03:04:05Z", "since"); err != nil {
		t.Error(err)
	}
	if ts, err := timeParam("15m", "since"); err != nil || time.Since(ts) < 14*time.Minute {
		t.Errorf("relative duration: %v %v", ts, err)
	}
	if _, err := timeParam("yesterday", "since"); err == nil {
		t.Error("invalid time accepted")
	}
	if d, err := parseLongDuration("7d"); err != nil || d != 7*24*time.Hour {
		t.Errorf("parseLongDuration: %v %v", d, err)
	}
	if d, err := parseWait("30"); err != nil || d != 30*time.Second {
		t.Errorf("parseWait: %v %v", d, err)
	}
}
