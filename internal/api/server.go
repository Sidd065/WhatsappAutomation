// Package api exposes the REST interface.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"

	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/events"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
	"whatsapp-automation/internal/webhook"
)

// Version is reported by GET /api/server.
const Version = "1.0.0"

type Deps struct {
	Config    *config.Config
	Log       zerolog.Logger
	Manager   *wa.Manager
	Processor *wa.Processor
	Sender    *wa.Sender
	Media     *wa.MediaService
	Store     *store.Store
	Hub       *events.Hub
	Webhooks  *webhook.Dispatcher
}

type Server struct {
	cfg     *config.Config
	log     zerolog.Logger
	wa      *wa.Manager
	proc    *wa.Processor
	sender  *wa.Sender
	media   *wa.MediaService
	store   *store.Store
	hub     *events.Hub
	hooks   *webhook.Dispatcher
	mux     *http.ServeMux
	started time.Time
	idem    keyedMutex
	// patterns lists registered API routes (checked against the OpenAPI spec in tests).
	patterns []string
}

func NewServer(d Deps) *Server {
	s := &Server{
		cfg: d.Config, log: d.Log, wa: d.Manager, proc: d.Processor, sender: d.Sender, media: d.Media,
		store: d.Store, hub: d.Hub, hooks: d.Webhooks, mux: http.NewServeMux(), started: time.Now(),
	}
	s.routes()
	return s
}

// handlerFunc is an http handler that can return an error; errors are
// rendered as JSON by wrap.
type handlerFunc func(w http.ResponseWriter, r *http.Request) error

func (s *Server) handle(pattern string, h handlerFunc) {
	s.patterns = append(s.patterns, pattern)
	s.mux.Handle(pattern, s.wrap(h))
}

func (s *Server) routes() {
	// Public
	s.mux.HandleFunc("GET /healthz", s.handleHealth)

	// Browser pages (the API key can be passed as ?key=...)
	s.handle("GET /{$}", s.handleIndex)
	s.handle("GET /pair", s.handlePairPage)
	s.handle("GET /docs", s.handleDocs)
	s.handle("GET /docs/swagger", s.handleSwagger)
	s.handle("GET /openapi.yaml", s.handleOpenAPI)

	// Server & session
	s.handle("GET /api/server", s.handleServerInfo)
	s.handle("GET /api/session", s.handleSessionStatus)
	s.handle("POST /api/session/pair", s.handleStartPairing)
	s.handle("POST /api/session/pair/phone", s.handlePairPhone)
	s.handle("GET /api/session/qr", s.handleQR)
	s.handle("POST /api/session/logout", s.handleLogout)
	s.handle("POST /api/session/reconnect", s.handleReconnect)
	s.handle("PUT /api/session/presence", s.handleSetPresence)

	// Profile
	s.handle("GET /api/profile", s.handleGetProfile)
	s.handle("PUT /api/profile/name", s.handleSetProfileName)
	s.handle("PUT /api/profile/about", s.handleSetProfileAbout)

	// Sending
	s.handle("POST /api/send/text", s.idempotent(s.handleSendText))
	s.handle("POST /api/send/image", s.idempotent(s.handleSendMedia("image")))
	s.handle("POST /api/send/video", s.idempotent(s.handleSendMedia("video")))
	s.handle("POST /api/send/audio", s.idempotent(s.handleSendMedia("audio")))
	s.handle("POST /api/send/voice", s.idempotent(s.handleSendMedia("voice")))
	s.handle("POST /api/send/document", s.idempotent(s.handleSendMedia("document")))
	s.handle("POST /api/send/sticker", s.idempotent(s.handleSendMedia("sticker")))
	s.handle("POST /api/send/media", s.idempotent(s.handleSendMedia("auto")))
	s.handle("POST /api/send/location", s.idempotent(s.handleSendLocation))
	s.handle("POST /api/send/contact", s.idempotent(s.handleSendContact))
	s.handle("POST /api/send/poll", s.idempotent(s.handleSendPoll))
	s.handle("POST /api/status/text", s.idempotent(s.handleStatusText))
	s.handle("POST /api/status/media", s.idempotent(s.handleStatusMedia))

	// Messages (state) and per-message actions
	s.handle("GET /api/messages", s.handleListMessages)
	s.handle("GET /api/messages/{id}", s.handleGetMessage)
	s.handle("GET /api/messages/{id}/media", s.handleMessageMedia)
	s.handle("GET /api/messages/{id}/receipts", s.handleMessageReceipts)
	s.handle("POST /api/messages/{id}/react", s.idempotent(s.handleReact))
	s.handle("POST /api/messages/{id}/edit", s.idempotent(s.handleEdit))
	s.handle("POST /api/messages/{id}/revoke", s.idempotent(s.handleRevoke))
	s.handle("POST /api/messages/{id}/forward", s.idempotent(s.handleForward))
	s.handle("POST /api/messages/{id}/read", s.handleMarkMessageRead)
	s.handle("POST /api/messages/{id}/vote", s.idempotent(s.handleVote))

	// Chats
	s.handle("GET /api/chats", s.handleListChats)
	s.handle("GET /api/chats/{jid}", s.handleGetChat)
	s.handle("GET /api/chats/{jid}/messages", s.handleChatMessages)
	s.handle("POST /api/chats/{jid}/read", s.handleMarkChatRead)
	s.handle("POST /api/chats/{jid}/presence", s.handleChatPresence)
	s.handle("PUT /api/chats/{jid}/archive", s.handleArchiveChat)
	s.handle("PUT /api/chats/{jid}/pin", s.handlePinChat)
	s.handle("PUT /api/chats/{jid}/mute", s.handleMuteChat)
	s.handle("PUT /api/chats/{jid}/disappearing", s.handleDisappearing)

	// Contacts
	s.handle("GET /api/contacts", s.handleListContacts)
	s.handle("POST /api/contacts/check", s.handleCheckNumbers)
	s.handle("GET /api/contacts/{jid}", s.handleGetContact)
	s.handle("GET /api/contacts/{jid}/picture", s.handleContactPicture)
	s.handle("GET /api/contacts/{jid}/business", s.handleBusinessProfile)
	s.handle("PUT /api/contacts/{jid}/block", s.handleBlockContact)
	s.handle("POST /api/contacts/{jid}/subscribe-presence", s.handleSubscribePresence)
	s.handle("GET /api/blocklist", s.handleBlocklist)

	// Groups
	s.handle("GET /api/groups", s.handleListGroups)
	s.handle("POST /api/groups", s.handleCreateGroup)
	s.handle("POST /api/groups/join", s.handleJoinGroup)
	s.handle("GET /api/groups/invite-info", s.handleInviteInfo)
	s.handle("GET /api/groups/{jid}", s.handleGetGroup)
	s.handle("PUT /api/groups/{jid}/name", s.handleGroupName)
	s.handle("PUT /api/groups/{jid}/description", s.handleGroupDescription)
	s.handle("PUT /api/groups/{jid}/photo", s.handleGroupPhoto)
	s.handle("PUT /api/groups/{jid}/settings", s.handleGroupSettings)
	s.handle("POST /api/groups/{jid}/participants", s.handleGroupParticipants)
	s.handle("GET /api/groups/{jid}/invite-link", s.handleInviteLink)
	s.handle("POST /api/groups/{jid}/leave", s.handleLeaveGroup)
	s.handle("GET /api/groups/{jid}/requests", s.handleJoinRequests)
	s.handle("POST /api/groups/{jid}/requests", s.handleJoinRequestAction)

	// Polls
	s.handle("GET /api/polls/{id}", s.handleGetPoll)

	// Event log, consumers and webhooks
	s.handle("GET /api/events", s.handleListEvents)
	s.handle("GET /api/events/types", s.handleEventTypes)
	s.handle("GET /api/events/stream", s.handleEventStream)
	s.handle("GET /api/events/{id}", s.handleGetEvent)
	s.handle("POST /api/events/ack", s.handleAckEvents)
	s.handle("POST /api/events/claim", s.handleClaimEvents)
	s.handle("POST /api/events/nack", s.handleNackEvents)
	s.handle("GET /api/consumers", s.handleListConsumers)
	s.handle("POST /api/consumers", s.handlePutConsumer)
	s.handle("GET /api/consumers/{name}", s.handleGetConsumer)
	s.handle("DELETE /api/consumers/{name}", s.handleDeleteConsumer)
	s.handle("GET /api/webhooks", s.handleListWebhooks)
	s.handle("POST /api/webhooks", s.handleCreateWebhook)
	s.handle("GET /api/webhooks/{id}", s.handleGetWebhook)
	s.handle("PATCH /api/webhooks/{id}", s.handleUpdateWebhook)
	s.handle("DELETE /api/webhooks/{id}", s.handleDeleteWebhook)
	s.handle("POST /api/webhooks/{id}/test", s.handleTestWebhook)
	s.handle("POST /api/webhooks/{id}/replay", s.handleReplayWebhook)
}

// Handler returns the root handler with middleware applied.
func (s *Server) Handler() http.Handler {
	return s.recoverer(s.logRequests(securityHeaders(s.authenticate(s.mux))))
}

// publicPaths are served without an API key; everything else needs one.
var publicPaths = map[string]bool{"/healthz": true}

// browserPaths render an HTML hint instead of JSON when the key is missing.
var browserPaths = map[string]bool{"/": true, "/pair": true, "/docs": true, "/docs/swagger": true}

func (s *Server) authenticate(next http.Handler) http.Handler {
	expected := []byte(s.cfg.APIKey)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if publicPaths[r.URL.Path] {
			next.ServeHTTP(w, r)
			return
		}
		key := r.Header.Get("X-API-Key")
		if key == "" {
			if auth := r.Header.Get("Authorization"); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
				key = strings.TrimSpace(auth[7:])
			}
		}
		if key == "" {
			// Query-string keys exist for browsers (pairing page, docs,
			// EventSource, <img src>); prefer headers everywhere else.
			key = r.URL.Query().Get("api_key")
			if key == "" {
				key = r.URL.Query().Get("key")
			}
		}
		if key == "" || subtle.ConstantTimeCompare([]byte(key), expected) != 1 {
			if browserPaths[r.URL.Path] {
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, unauthorizedPage)
				return
			}
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key (send it as 'Authorization: Bearer <key>' or 'X-API-Key: <key>')")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// securityHeaders sets conservative defaults for a publicly reachable API.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

// clientIP returns the caller's address, preferring the header set by
// Cloudflare when the server runs behind a tunnel.
func clientIP(r *http.Request) string {
	if ip := r.Header.Get("CF-Connecting-IP"); ip != "" {
		return ip
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

// Flush keeps streaming responses (SSE) working through the recorder.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if r.URL.Path == "/healthz" {
			return
		}
		lvl := zerolog.DebugLevel
		if rec.status >= 500 {
			lvl = zerolog.ErrorLevel
		} else if rec.status >= 400 || r.Method != http.MethodGet {
			lvl = zerolog.InfoLevel
		}
		s.log.WithLevel(lvl).
			Str("method", r.Method).
			Str("path", r.URL.Path).
			Str("ip", clientIP(r)).
			Int("status", rec.status).
			Int("bytes", rec.bytes).
			Str("duration", time.Since(start).Round(time.Millisecond).String()).
			Msg("HTTP request")
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				s.log.Error().Interface("panic", rec).Str("stack", string(debug.Stack())).Msg("Handler panicked")
				writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// apiError is an error with an HTTP status and a stable machine-readable code.
type apiError struct {
	Status  int
	Code    string
	Message string
}

func (e *apiError) Error() string { return e.Message }

func errBadRequest(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "bad_request", fmt.Sprintf(format, args...)}
}

func errNotFound(format string, args ...any) error {
	return &apiError{http.StatusNotFound, "not_found", fmt.Sprintf(format, args...)}
}

func (s *Server) wrap(h handlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := h(w, r); err != nil {
			s.writeErr(w, r, err)
		}
	})
}

// writeErr maps an error to a JSON error response.
func (s *Server) writeErr(w http.ResponseWriter, r *http.Request, err error) {
	status, code, msg := s.classify(err)
	if status == 0 {
		return // client went away
	}
	if status >= 500 {
		s.log.Error().Err(err).Str("path", r.URL.Path).Msg("Request failed")
	}
	writeError(w, status, code, msg)
}

func (s *Server) classify(err error) (int, string, string) {
	var ae *apiError
	var ve *wa.ValidationError
	var iq *whatsmeow.IQError
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &ae):
		return ae.Status, ae.Code, ae.Message
	case errors.As(err, &ve):
		return http.StatusBadRequest, "bad_request", ve.Msg
	case errors.As(err, &mbe):
		return http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("request body exceeds %d bytes", mbe.Limit)
	case errors.Is(err, wa.ErrNotLoggedIn):
		return http.StatusConflict, "not_logged_in", err.Error()
	case errors.Is(err, wa.ErrAlreadyLoggedIn):
		return http.StatusConflict, "already_logged_in", err.Error()
	case errors.Is(err, wa.ErrNotConnected):
		return http.StatusServiceUnavailable, "not_connected", err.Error()
	case errors.Is(err, wa.ErrNotOnWhatsApp):
		return http.StatusUnprocessableEntity, "not_on_whatsapp", err.Error()
	case errors.Is(err, wa.ErrMessageNotFound):
		return http.StatusNotFound, "message_not_found", err.Error()
	case errors.Is(err, wa.ErrMediaGone):
		return http.StatusGone, "media_expired", err.Error()
	case errors.Is(err, wa.ErrNoMedia):
		return http.StatusNotFound, "no_media", err.Error()
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound, "not_found", "not found"
	case errors.Is(err, whatsmeow.ErrNoPermissionInGroup):
		return http.StatusForbidden, "forbidden", "you don't have permission to do that in this group"
	case errors.As(err, &iq):
		return iqStatus(iq)
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, "timeout", "timed out talking to WhatsApp"
	case errors.Is(err, context.Canceled):
		return 0, "", ""
	}
	return http.StatusInternalServerError, "internal_error", err.Error()
}

// iqStatus maps WhatsApp server error codes to HTTP statuses.
func iqStatus(iq *whatsmeow.IQError) (int, string, string) {
	msg := fmt.Sprintf("WhatsApp rejected the request: %d %s", iq.Code, iq.Text)
	switch {
	case iq.Code == 401 || iq.Code == 403:
		return http.StatusForbidden, "whatsapp_forbidden", msg + " (e.g. you are not an admin of this group, or a privacy setting prevents it)"
	case iq.Code == 404:
		return http.StatusNotFound, "whatsapp_not_found", msg
	case iq.Code == 406 || iq.Code == 400 || iq.Code == 405 || iq.Code == 409:
		return http.StatusUnprocessableEntity, "whatsapp_rejected", msg
	case iq.Code == 410:
		return http.StatusGone, "whatsapp_gone", msg
	case iq.Code == 419 || iq.Code == 429:
		return http.StatusTooManyRequests, "whatsapp_rate_limited", msg
	case iq.Code >= 500:
		return http.StatusBadGateway, "whatsapp_unavailable", msg
	}
	return http.StatusBadGateway, "whatsapp_error", msg
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	_ = writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

// decodeJSON parses a JSON request body into v, rejecting unknown fields so
// typos in field names surface as errors instead of being silently ignored.
func decodeJSON(r *http.Request, v any) error {
	if r.Body == nil {
		return errBadRequest("request body is required")
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			return errBadRequest("request body is required")
		}
		return errBadRequest("invalid JSON body: %v", err)
	}
	if dec.More() {
		return errBadRequest("invalid JSON body: unexpected data after the JSON object")
	}
	return nil
}

// decodeOptionalJSON is decodeJSON but an empty body is fine.
func decodeOptionalJSON(r *http.Request, v any) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	err := decodeJSON(r, v)
	var ae *apiError
	if errors.As(err, &ae) && ae.Message == "request body is required" {
		return nil
	}
	return err
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	st := s.wa.Status()
	_ = writeJSON(w, http.StatusOK, map[string]any{"ok": true, "state": st.State})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, err := io.WriteString(w, "WhatsApp automation server.\n\n"+
		"  Pair a phone:     /pair?key=<API key>\n"+
		"  API reference:    /docs?key=<API key>\n"+
		"  OpenAPI spec:     /openapi.yaml\n"+
		"  Health:           /healthz\n")
	return err
}
