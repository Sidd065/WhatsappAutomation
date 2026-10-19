package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

type webhookReq struct {
	URL     *string   `json:"url,omitempty"`
	Events  *[]string `json:"events,omitempty"`
	Chats   *[]string `json:"chats,omitempty"`
	Senders *[]string `json:"senders,omitempty"`
	FromMe  *bool     `json:"from_me,omitempty"`
	Secret  *string   `json:"secret,omitempty"`
	Enabled *bool     `json:"enabled,omitempty"`
}

func validateWebhookURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errBadRequest("url must be an absolute http(s) URL")
	}
	return nil
}

// applyWebhookReq copies the provided fields onto hook, validating them.
func (s *Server) applyWebhookReq(r *http.Request, hook *model.Webhook, req webhookReq) error {
	if req.URL != nil {
		if err := validateWebhookURL(*req.URL); err != nil {
			return err
		}
		hook.URL = *req.URL
	}
	if req.Events != nil {
		if len(*req.Events) == 0 {
			return errBadRequest("events must not be empty (use [\"*\"] for everything)")
		}
		hook.Events = *req.Events
	}
	if req.Chats != nil {
		hook.Chats = *req.Chats
	}
	if req.Senders != nil {
		hook.Senders = *req.Senders
	}
	if req.FromMe != nil {
		hook.FromMe = req.FromMe
	}
	if req.Secret != nil {
		hook.Secret = *req.Secret
	}
	if req.Enabled != nil {
		hook.Enabled = *req.Enabled
	}
	f, err := s.filterFromRequest(r, hook.Events, hook.Chats, hook.Senders, hook.FromMe)
	if err != nil {
		return err
	}
	hook.Chats, hook.Senders = f.Chats, f.Senders
	return nil
}

func (s *Server) handleListWebhooks(w http.ResponseWriter, r *http.Request) error {
	hooks, err := s.store.ListWebhooks(r.Context())
	if err != nil {
		return err
	}
	if hooks == nil {
		hooks = []*model.Webhook{}
	}
	return writeJSON(w, http.StatusOK, map[string]any{"webhooks": hooks})
}

// POST /api/webhooks — register a webhook. By default it receives events
// appended from now on; "start": "earliest" or an event id replays history.
func (s *Server) handleCreateWebhook(w http.ResponseWriter, r *http.Request) error {
	var body struct {
		webhookReq
		Start rawJSON `json:"start,omitempty"`
	}
	if err := decodeJSON(r, &body); err != nil {
		return err
	}
	if body.URL == nil {
		return errBadRequest("url is required")
	}
	hook := &model.Webhook{Events: []string{"*"}, Enabled: true}
	if err := s.applyWebhookReq(r, hook, body.webhookReq); err != nil {
		return err
	}
	cursor, err := s.startCursor(r.Context(), []byte(body.Start))
	if err != nil {
		return err
	}
	if err := s.store.CreateWebhook(r.Context(), hook, cursor); err != nil {
		return err
	}
	if err := s.hooks.Reload(r.Context()); err != nil {
		return err
	}
	created, err := s.store.GetWebhook(r.Context(), hook.ID)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleGetWebhook(w http.ResponseWriter, r *http.Request) error {
	hook, err := s.store.GetWebhook(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, hook)
}

// editableWebhook loads a webhook that may be changed through the API.
func (s *Server) editableWebhook(ctx context.Context, id string) (*model.Webhook, error) {
	hook, err := s.store.GetWebhook(ctx, id)
	if err != nil {
		return nil, err
	}
	if hook.FromEnv {
		return nil, errBadRequest("this webhook is configured by WA_WEBHOOK_URL; change the environment instead")
	}
	return hook, nil
}

func (s *Server) handleUpdateWebhook(w http.ResponseWriter, r *http.Request) error {
	hook, err := s.editableWebhook(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	var req webhookReq
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if err := s.applyWebhookReq(r, hook, req); err != nil {
		return err
	}
	if err := s.store.UpdateWebhook(r.Context(), hook); err != nil {
		return err
	}
	if err := s.hooks.Reload(r.Context()); err != nil {
		return err
	}
	updated, err := s.store.GetWebhook(r.Context(), hook.ID)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteWebhook(w http.ResponseWriter, r *http.Request) error {
	hook, err := s.editableWebhook(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	if err := s.store.DeleteWebhook(r.Context(), hook.ID); err != nil {
		return err
	}
	if err := s.hooks.Reload(r.Context()); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// POST /api/webhooks/{id}/replay {"from_seq": N} — redeliver every matching
// event with id >= N that is still in the log.
func (s *Server) handleReplayWebhook(w http.ResponseWriter, r *http.Request) error {
	hook, err := s.store.GetWebhook(r.Context(), r.PathValue("id"))
	if err != nil {
		return err
	}
	var req struct {
		FromSeq *int64 `json:"from_seq"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.FromSeq == nil || *req.FromSeq < 1 {
		return errBadRequest("from_seq (the first event id to redeliver) is required")
	}
	ctx := r.Context()
	if err := s.store.SetCursor(ctx, store.WebhookConsumer(hook.ID), *req.FromSeq-1); err != nil {
		return err
	}
	if err := s.store.ResetWebhookFailures(ctx, hook.ID); err != nil {
		return err
	}
	s.hooks.Wake(hook.ID)
	oldest, err := s.store.OldestSeq(ctx)
	if err != nil {
		return err
	}
	updated, err := s.store.GetWebhook(ctx, hook.ID)
	if err != nil {
		return err
	}
	resp := map[string]any{"webhook": updated, "oldest_available_seq": oldest}
	if oldest > *req.FromSeq {
		resp["note"] = "events before oldest_available_seq were already pruned and can't be replayed"
	}
	return writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTestWebhook(w http.ResponseWriter, r *http.Request) error {
	hook, err := s.store.GetWebhook(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound("webhook not found")
	} else if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.WebhookTimeout+time.Second)
	defer cancel()
	status, err := s.hooks.Test(ctx, hook)
	resp := map[string]any{"ok": err == nil, "status": status}
	if err != nil {
		resp["error"] = err.Error()
	}
	return writeJSON(w, http.StatusOK, resp)
}

// rawJSON keeps a JSON value undecoded (for fields that can be a string or
// a number).
type rawJSON []byte

func (r *rawJSON) UnmarshalJSON(b []byte) error {
	*r = append((*r)[:0], b...)
	return nil
}
