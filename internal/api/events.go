package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"whatsapp-automation/internal/events"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
)

// maxWait stays below Cloudflare's 100 s limit for an origin to start
// responding, so long-polls work through the tunnel.
const maxWait = 90 * time.Second

// parseWait parses a long-poll duration ("30s", "2m" or plain seconds).
func parseWait(v string) (time.Duration, error) {
	if v == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		secs, err2 := strconv.ParseFloat(v, 64)
		if err2 != nil {
			return 0, errBadRequest("wait must be a duration like 30s (max %s)", maxWait)
		}
		d = time.Duration(secs * float64(time.Second))
	}
	if d < 0 || d > maxWait {
		return 0, errBadRequest("wait must be between 0 and %s", maxWait)
	}
	return d, nil
}

// waitForEvents calls read until it returns events, the wait elapses or the
// client goes away. tick additionally re-reads periodically (lease expiry).
func (s *Server) waitForEvents(ctx context.Context, wait, tick time.Duration, read func() (int, error)) error {
	deadline := time.Now().Add(wait)
	for {
		signal := s.store.AppendSignal()
		n, err := read()
		if err != nil || n > 0 || wait == 0 {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		if tick > 0 && tick < remaining {
			remaining = tick
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-signal:
		case <-timer.C:
		}
		timer.Stop()
		if time.Now().After(deadline) {
			_, err := read()
			return err
		}
	}
}

// eventFilterFromQuery reads ad-hoc filters (types, chat, sender, from_me).
func (s *Server) eventFilterFromQuery(r *http.Request) (store.EventFilter, error) {
	q := r.URL.Query()
	f := store.EventFilter{Types: splitParam(q["types"])}
	if err := events.ValidateFilter(f.Types, false); err != nil {
		return f, errBadRequest("%v", err)
	}
	var err error
	if f.Chats, err = s.chatList(r, splitParam(q["chat"])); err != nil {
		return f, err
	}
	if f.Senders, err = senderList(splitParam(q["sender"])); err != nil {
		return f, err
	}
	if f.FromMe, err = boolQuery(r, "from_me"); err != nil {
		return f, err
	}
	return f, nil
}

func (s *Server) chatList(r *http.Request, vals []string) ([]string, error) {
	var out []string
	for _, v := range vals {
		jid, err := s.chatParam(r, v)
		if err != nil {
			return nil, err
		}
		out = append(out, jid)
	}
	return out, nil
}

func senderList(vals []string) ([]string, error) {
	var out []string
	for _, v := range vals {
		j, err := wa.ParseJID(v)
		if err != nil {
			return nil, errBadRequest("invalid sender %q: %v", v, err)
		}
		out = append(out, j.String())
	}
	return out, nil
}

type eventPage struct {
	Events     []model.Event `json:"events"`
	NextCursor int64         `json:"next_cursor"`
	HasMore    bool          `json:"has_more"`
	Consumer   string        `json:"consumer,omitempty"`
}

// GET /api/events — read the event log, either as a named consumer
// (?consumer=X, from its acknowledged position) or ad hoc (?after=N plus
// filters). ?wait=30s long-polls until events arrive.
func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	limit, err := int64Param(q.Get("limit"), "limit")
	if err != nil {
		return err
	}
	if limit == 0 {
		limit = 100
	}
	if limit > 1000 {
		return errBadRequest("limit must be at most 1000")
	}
	wait, err := parseWait(q.Get("wait"))
	if err != nil {
		return err
	}
	page := eventPage{}
	if name := q.Get("consumer"); name != "" {
		if q.Get("after") != "" {
			return errBadRequest("use either consumer or after, not both")
		}
		c, err := s.store.GetConsumer(r.Context(), name)
		if errors.Is(err, store.ErrNotFound) {
			return errNotFound("consumer %q does not exist (create it with POST /api/consumers)", name)
		} else if err != nil {
			return err
		}
		if c.Mode == store.ModeLease {
			return errBadRequest("consumer %q is in lease mode: claim events with POST /api/events/claim", name)
		}
		page.Consumer = name
		err = s.waitForEvents(r.Context(), wait, 0, func() (int, error) {
			_, res, err := s.store.ReadForConsumer(r.Context(), name, int(limit))
			page.Events, page.NextCursor, page.HasMore = res.Events, res.Next, res.HasMore
			return len(res.Events), err
		})
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, page)
	}
	after, err := int64Param(q.Get("after"), "after")
	if err != nil {
		return err
	}
	f, err := s.eventFilterFromQuery(r)
	if err != nil {
		return err
	}
	err = s.waitForEvents(r.Context(), wait, 0, func() (int, error) {
		res, err := s.store.ReadEvents(r.Context(), after, f, int(limit))
		page.Events, page.NextCursor, page.HasMore = res.Events, res.Next, res.HasMore
		return len(res.Events), err
	})
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, page)
}

// GET /api/events/{id}
func (s *Server) handleGetEvent(w http.ResponseWriter, r *http.Request) error {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return errBadRequest("event id must be a positive integer")
	}
	ev, err := s.store.GetEvent(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound("event %d is not in the log (it may have been pruned)", id)
	} else if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, ev)
}

// apiConsumer loads a consumer that clients may drive directly (not a
// webhook's internal consumer).
func (s *Server) apiConsumer(ctx context.Context, name string) (*model.Consumer, error) {
	if name == "" {
		return nil, errBadRequest("consumer is required")
	}
	c, err := s.store.GetConsumer(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, errNotFound("consumer %q does not exist", name)
	} else if err != nil {
		return nil, err
	}
	if c.Kind == store.KindWebhook {
		return nil, errBadRequest("consumer %q belongs to a webhook; use the /api/webhooks endpoints", name)
	}
	return c, nil
}

// POST /api/events/ack — {"consumer", "up_to_seq"} for cursor consumers,
// {"consumer", "ids": [...]} for lease consumers.
func (s *Server) handleAckEvents(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Consumer string  `json:"consumer"`
		UpToSeq  *int64  `json:"up_to_seq,omitempty"`
		IDs      []int64 `json:"ids,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	c, err := s.apiConsumer(r.Context(), req.Consumer)
	if err != nil {
		return err
	}
	if c.Mode == store.ModeLease {
		if req.UpToSeq != nil || len(req.IDs) == 0 {
			return errBadRequest("lease-mode consumers acknowledge individual events: send \"ids\"")
		}
		acked, cursor, err := s.store.AckLeased(r.Context(), c.Name, req.IDs)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, map[string]any{"consumer": c.Name, "acked": acked, "cursor": cursor})
	}
	if req.UpToSeq == nil || len(req.IDs) > 0 {
		return errBadRequest("cursor-mode consumers acknowledge with \"up_to_seq\" (the next_cursor of the page you processed)")
	}
	cursor, err := s.store.AckCursor(r.Context(), c.Name, *req.UpToSeq)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"consumer": c.Name, "cursor": cursor})
}

// POST /api/events/claim — lease events for a lease-mode consumer.
func (s *Server) handleClaimEvents(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Consumer     string `json:"consumer"`
		Limit        int    `json:"limit,omitempty"`
		Wait         string `json:"wait,omitempty"`
		LeaseTimeout string `json:"lease_timeout,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	c, err := s.apiConsumer(r.Context(), req.Consumer)
	if err != nil {
		return err
	}
	if c.Mode != store.ModeLease {
		return errBadRequest("consumer %q is in cursor mode: read it with GET /api/events?consumer=%s", c.Name, c.Name)
	}
	if req.Limit < 0 || req.Limit > 1000 {
		return errBadRequest("limit must be between 1 and 1000")
	}
	wait, err := parseWait(req.Wait)
	if err != nil {
		return err
	}
	var lease time.Duration
	if req.LeaseTimeout != "" {
		if lease, err = time.ParseDuration(req.LeaseTimeout); err != nil || lease < time.Second || lease > 24*time.Hour {
			return errBadRequest("lease_timeout must be a duration between 1s and 24h")
		}
	}
	var claimed []model.Event
	// Re-check every second while waiting: leases of other workers can
	// expire or be released without anything being appended.
	err = s.waitForEvents(r.Context(), wait, time.Second, func() (int, error) {
		var err error
		claimed, err = s.store.Claim(r.Context(), c.Name, req.Limit, lease)
		return len(claimed), err
	})
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"consumer": c.Name, "events": claimed})
}

// POST /api/events/nack — release leased events for redelivery.
func (s *Server) handleNackEvents(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Consumer string  `json:"consumer"`
		IDs      []int64 `json:"ids"`
		Delay    string  `json:"delay,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	c, err := s.apiConsumer(r.Context(), req.Consumer)
	if err != nil {
		return err
	}
	if c.Mode != store.ModeLease {
		return errBadRequest("only lease-mode consumers can nack")
	}
	if len(req.IDs) == 0 {
		return errBadRequest("ids is required")
	}
	var delay time.Duration
	if req.Delay != "" {
		if delay, err = time.ParseDuration(req.Delay); err != nil || delay < 0 || delay > 24*time.Hour {
			return errBadRequest("delay must be a duration between 0s and 24h")
		}
	}
	released, err := s.store.Nack(r.Context(), c.Name, req.IDs, delay)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"consumer": c.Name, "released": released})
}

// ---------------------------------------------------------------------------
// Consumers

var consumerNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

type consumerReq struct {
	Name         string          `json:"name"`
	Mode         string          `json:"mode,omitempty"`
	Types        []string        `json:"types,omitempty"`
	Chats        []string        `json:"chats,omitempty"`
	Senders      []string        `json:"senders,omitempty"`
	FromMe       *bool           `json:"from_me,omitempty"`
	LeaseTimeout string          `json:"lease_timeout,omitempty"`
	Start        json.RawMessage `json:"start,omitempty"`
}

// startCursor converts a start position ("latest", "earliest" or an event
// id to start at) into the initial cursor.
func (s *Server) startCursor(ctx context.Context, raw json.RawMessage) (int64, error) {
	if len(raw) == 0 {
		return s.store.Head(ctx)
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		switch str {
		case "", "latest":
			return s.store.Head(ctx)
		case "earliest":
			return 0, nil
		}
		if n, err := strconv.ParseInt(str, 10, 64); err == nil && n > 0 {
			return n - 1, nil
		}
	}
	var n int64
	if json.Unmarshal(raw, &n) == nil && n > 0 {
		return n - 1, nil
	}
	return 0, errBadRequest(`start must be "latest", "earliest" or an event id to start at`)
}

// filterFromRequest validates and canonicalizes consumer/webhook filters.
func (s *Server) filterFromRequest(r *http.Request, types, chats, senders []string, fromMe *bool) (store.EventFilter, error) {
	if err := events.ValidateFilter(types, false); err != nil {
		return store.EventFilter{}, errBadRequest("%v", err)
	}
	f := store.EventFilter{Types: types, FromMe: fromMe}
	var err error
	if f.Chats, err = s.chatList(r, chats); err != nil {
		return f, err
	}
	if f.Senders, err = senderList(senders); err != nil {
		return f, err
	}
	return f, nil
}

// POST /api/consumers — create a consumer, or update the filters/mode of an
// existing one (its position is kept).
func (s *Server) handlePutConsumer(w http.ResponseWriter, r *http.Request) error {
	var req consumerReq
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if !consumerNameRe.MatchString(req.Name) {
		return errBadRequest("name must be 1-64 characters: letters, digits, '.', '_' or '-'")
	}
	cfg := store.ConsumerConfig{Name: req.Name, Kind: store.KindAPI, Mode: req.Mode}
	switch req.Mode {
	case "":
		cfg.Mode = store.ModeCursor
	case store.ModeCursor, store.ModeLease:
	default:
		return errBadRequest("mode must be cursor or lease")
	}
	if req.LeaseTimeout != "" {
		d, err := time.ParseDuration(req.LeaseTimeout)
		if err != nil || d < time.Second || d > 24*time.Hour {
			return errBadRequest("lease_timeout must be a duration between 1s and 24h")
		}
		cfg.LeaseTimeout = d
	}
	var err error
	if cfg.Filter, err = s.filterFromRequest(r, req.Types, req.Chats, req.Senders, req.FromMe); err != nil {
		return err
	}
	if existing, err := s.store.GetConsumer(r.Context(), req.Name); err == nil && existing.Kind != store.KindAPI {
		return errBadRequest("consumer %q belongs to a webhook", req.Name)
	}
	cursor, err := s.startCursor(r.Context(), req.Start)
	if err != nil {
		return err
	}
	c, created, err := s.store.PutConsumer(r.Context(), cfg, cursor)
	if err != nil {
		return err
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	return writeJSON(w, status, c)
}

func (s *Server) handleListConsumers(w http.ResponseWriter, r *http.Request) error {
	cs, err := s.store.ListConsumers(r.Context())
	if err != nil {
		return err
	}
	if cs == nil {
		cs = []*model.Consumer{}
	}
	head, err := s.store.Head(r.Context())
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"consumers": cs, "head": head})
}

func (s *Server) handleGetConsumer(w http.ResponseWriter, r *http.Request) error {
	c, err := s.store.ConsumerWithStats(r.Context(), r.PathValue("name"))
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound("consumer %q does not exist", r.PathValue("name"))
	} else if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, c)
}

func (s *Server) handleDeleteConsumer(w http.ResponseWriter, r *http.Request) error {
	c, err := s.apiConsumer(r.Context(), r.PathValue("name"))
	if err != nil {
		return err
	}
	if err := s.store.DeleteConsumer(r.Context(), c.Name); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------------------------------------------------------------------------
// Server-Sent Events

// GET /api/events/stream — the event log as Server-Sent Events, followed
// live. Resume with the Last-Event-ID header (browsers send it on
// reconnect) or ?after=<id>; without either, the stream starts at the
// current end of the log. Live-only events (presence, chat.presence,
// message.undecryptable) are interleaved without an id.
func (s *Server) handleEventStream(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	types := splitParam(q["types"])
	if err := events.ValidateFilter(types, true); err != nil {
		return errBadRequest("%v", err)
	}
	chats, err := s.chatList(r, splitParam(q["chat"]))
	if err != nil {
		return err
	}
	// Split the type filter between the log and the live hub.
	wantLog, wantLive := len(types) == 0, len(types) == 0
	var logTypes, liveTypes []string
	for _, t := range types {
		for _, lt := range events.LogTypes {
			if (events.Filter{t}).Match(lt) {
				wantLog = true
				logTypes = append(logTypes, t)
				break
			}
		}
		for _, lt := range events.LiveTypes {
			if (events.Filter{t}).Match(lt) {
				wantLive = true
				liveTypes = append(liveTypes, t)
				break
			}
		}
	}
	logFilter := store.EventFilter{Types: logTypes, Chats: chats}

	head, err := s.store.Head(r.Context())
	if err != nil {
		return err
	}
	after := head
	resumeFrom := r.Header.Get("Last-Event-ID")
	if resumeFrom == "" {
		resumeFrom = q.Get("after")
	}
	if resumeFrom != "" {
		n, err := strconv.ParseInt(resumeFrom, 10, 64)
		if err != nil || n < 0 {
			return errBadRequest("Last-Event-ID / after must be an event id")
		}
		after = min(n, head)
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		return fmt.Errorf("streaming not supported by this connection")
	}
	var live <-chan model.Event
	if wantLive {
		sub, unsubscribe := s.hub.Subscribe(events.Filter(liveTypes), 256)
		defer unsubscribe()
		live = sub.C
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, ": connected; heartbeat every 25s\nretry: 3000\n\n")
	if oldest, err := s.store.OldestSeq(r.Context()); err == nil && wantLog && oldest > after+1 {
		fmt.Fprintf(w, ": events %d-%d are no longer in the log\n\n", after+1, oldest-1)
	}
	flusher.Flush()
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

	writeEvent := func(ev model.Event) {
		data, err := json.Marshal(ev)
		if err != nil {
			return
		}
		if ev.ID > 0 {
			fmt.Fprintf(w, "id: %d\n", ev.ID)
		}
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
	}
	heartbeat := time.NewTicker(25 * time.Second)
	defer heartbeat.Stop()
	for {
		signal := s.store.AppendSignal()
		if wantLog {
			res, err := s.store.ReadEvents(r.Context(), after, logFilter, 200)
			if err != nil {
				return nil // the client sees the stream end and reconnects with Last-Event-ID
			}
			for _, ev := range res.Events {
				writeEvent(ev)
			}
			after = res.Next
			if res.HasMore {
				flusher.Flush()
				continue
			}
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return nil
		case <-signal:
		case ev := <-live:
			writeEvent(ev)
		case <-heartbeat.C:
			fmt.Fprint(w, ": heartbeat\n\n")
		}
	}
}

// ---------------------------------------------------------------------------
// Shared helpers

func (s *Server) handleEventTypes(w http.ResponseWriter, r *http.Request) error {
	return writeJSON(w, http.StatusOK, map[string]any{"log": events.LogTypes, "live": events.LiveTypes})
}
