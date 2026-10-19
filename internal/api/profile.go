package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
)

func (s *Server) handleServerInfo(w http.ResponseWriter, r *http.Request) error {
	stats, err := s.store.Stats(r.Context())
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{
		"version":        Version,
		"uptime_seconds": int(time.Since(s.started).Seconds()),
		"session":        s.wa.Status(),
		"store":          stats,
		"ffmpeg":         s.media.HasFFmpeg(),
		"config": map[string]any{
			"retention":            s.cfg.MessageRetention.String(),
			"send_rate_per_minute": s.cfg.SendRatePerMinute,
			"send_burst":           s.cfg.SendBurst,
			"auto_download_media":  s.cfg.AutoDownloadMedia,
			"auto_mark_read":       s.cfg.AutoMarkRead,
			"store_history":        s.cfg.StoreHistory,
			"ignore_status":        s.cfg.IgnoreStatus,
			"presence":             s.cfg.PresenceOnConnect,
			"max_upload_bytes":     s.cfg.MaxUploadSize,
		},
	})
}

// PUT /api/session/presence {"state": "available"|"unavailable"}
func (s *Server) handleSetPresence(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		State string `json:"state"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	var p types.Presence
	switch strings.ToLower(req.State) {
	case "available", "online":
		p = types.PresenceAvailable
	case "unavailable", "offline":
		p = types.PresenceUnavailable
	default:
		return errBadRequest("state must be available or unavailable")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SendPresence(r.Context(), p); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "state": string(p)})
}

func (s *Server) handleGetProfile(w http.ResponseWriter, r *http.Request) error {
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	own := s.wa.OwnJID()
	out := map[string]any{"jid": own.String(), "phone": own.User, "push_name": cli.Store.PushName}
	if lid := s.wa.OwnLID(); !lid.IsEmpty() {
		out["lid"] = lid.String()
	}
	if cli.Store.BusinessName != "" {
		out["business_name"] = cli.Store.BusinessName
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if users, err := cli.GetUserInfo(ctx, []types.JID{own}); err == nil {
		if u, ok := users[own]; ok {
			out["about"] = u.Status
			out["picture_id"] = u.PictureID
			out["devices"] = len(u.Devices)
		}
	}
	return writeJSON(w, http.StatusOK, out)
}

// PUT /api/profile/name {"name": "..."} — the push name others see.
func (s *Server) handleSetProfileName(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name string `json:"name"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if strings.TrimSpace(req.Name) == "" || len([]rune(req.Name)) > 25 {
		return errBadRequest("name is required (max 25 characters)")
	}
	if err := s.sendAppState(r.Context(), appstate.BuildSettingPushName(req.Name)); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// PUT /api/profile/about {"text": "..."}
func (s *Server) handleSetProfileAbout(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Text string `json:"text"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if len([]rune(req.Text)) > 139 {
		return errBadRequest("about text is limited to 139 characters")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SetStatusMessage(r.Context(), types.SetStatusInput{Text: &req.Text}); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
