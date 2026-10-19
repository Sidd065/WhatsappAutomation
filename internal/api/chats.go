package api

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
)

// enrichChats fills display names (from the address book / push names) and
// archive/pin/mute state (from whatsmeow's synced chat settings).
func (s *Server) enrichChats(ctx context.Context, chats []*model.Chat) {
	cli := s.wa.Client()
	var contacts map[types.JID]types.ContactInfo
	if cli.Store.ID != nil && cli.Store.Contacts != nil {
		contacts, _ = cli.Store.Contacts.GetAllContacts(ctx)
	}
	for _, c := range chats {
		jid, err := types.ParseJID(c.JID)
		if err != nil {
			continue
		}
		var alt types.JID
		if c.AltJID != "" {
			alt, _ = types.ParseJID(c.AltJID)
		}
		if c.Type == model.ChatUser {
			c.Phone = phoneOf(jid)
			if info, ok := contacts[jid]; ok && contactName(info) != "" {
				c.Name = contactName(info)
			} else if info, ok := contacts[alt]; ok && !alt.IsEmpty() && contactName(info) != "" {
				c.Name = contactName(info)
			}
			if jid.User == s.wa.OwnJID().User && c.Name == "" {
				c.Name = "You"
			}
		}
		if cli.Store.ID == nil || cli.Store.ChatSettings == nil {
			continue
		}
		for _, j := range []types.JID{jid, alt} {
			if j.IsEmpty() {
				continue
			}
			settings, err := cli.Store.ChatSettings.GetChatSettings(ctx, j)
			if err != nil || !settings.Found {
				continue
			}
			c.Archived = c.Archived || settings.Archived
			c.Pinned = c.Pinned || settings.Pinned
			if settings.MutedUntil.After(time.Now()) {
				t := settings.MutedUntil
				c.MutedUntil = &t
			}
		}
	}
}

func contactName(c types.ContactInfo) string {
	for _, n := range []string{c.FullName, c.FirstName, c.PushName, c.BusinessName} {
		if n != "" {
			return n
		}
	}
	return ""
}

func phoneOf(j types.JID) string {
	if j.Server == types.DefaultUserServer {
		return j.User
	}
	return ""
}

// GET /api/chats
func (s *Server) handleListChats(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	chats, err := s.store.ListChats(r.Context())
	if err != nil {
		return err
	}
	s.enrichChats(r.Context(), chats)

	types_ := map[string]bool{}
	for _, t := range splitParam(q["type"]) {
		switch t {
		case model.ChatUser, model.ChatGroup, model.ChatBroadcast, model.ChatNewsletter, model.ChatStatus:
			types_[t] = true
		default:
			return errBadRequest("type must be one of user, group, broadcast, newsletter, status")
		}
	}
	archived, err := boolQuery(r, "archived")
	if err != nil {
		return err
	}
	unread, err := boolQuery(r, "unread")
	if err != nil {
		return err
	}
	pinned, err := boolQuery(r, "pinned")
	if err != nil {
		return err
	}
	search := strings.ToLower(strings.TrimSpace(q.Get("q")))
	limit, err := int64Param(q.Get("limit"), "limit")
	if err != nil {
		return err
	}
	if limit == 0 {
		limit = 100
	}
	offset, err := int64Param(q.Get("offset"), "offset")
	if err != nil {
		return err
	}

	filtered := make([]*model.Chat, 0, len(chats))
	for _, c := range chats {
		if len(types_) > 0 && !types_[c.Type] {
			continue
		}
		if archived != nil && c.Archived != *archived {
			continue
		}
		if pinned != nil && c.Pinned != *pinned {
			continue
		}
		if unread != nil && (c.UnreadCount > 0) != *unread {
			continue
		}
		if search != "" && !strings.Contains(strings.ToLower(c.Name), search) && !strings.Contains(c.JID, search) {
			continue
		}
		filtered = append(filtered, c)
	}
	// Pinned chats first (like the WhatsApp UI), then by recent activity.
	sort.SliceStable(filtered, func(i, j int) bool {
		if filtered[i].Pinned != filtered[j].Pinned {
			return filtered[i].Pinned
		}
		return lastAt(filtered[i]).After(lastAt(filtered[j]))
	})
	total := len(filtered)
	start := min(int(offset), total)
	end := min(start+int(limit), total)
	return writeJSON(w, http.StatusOK, map[string]any{
		"chats":  filtered[start:end],
		"total":  total,
		"offset": start,
		"limit":  limit,
	})
}

func lastAt(c *model.Chat) time.Time {
	if c.LastMessageAt != nil {
		return *c.LastMessageAt
	}
	return time.Time{}
}

// GET /api/chats/{jid}
func (s *Server) handleGetChat(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatParam(r, r.PathValue("jid"))
	if err != nil {
		return err
	}
	c, err := s.store.GetChat(r.Context(), jid)
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound("chat %s is not known yet (chats appear after history sync or the first message)", jid)
	} else if err != nil {
		return err
	}
	s.enrichChats(r.Context(), []*model.Chat{c})
	resp := map[string]any{"chat": c}
	if c.Type == model.ChatGroup {
		if g, err := s.groupDetails(r.Context(), c.JID, time.Hour); err == nil {
			resp["group"] = g
		}
	}
	return writeJSON(w, http.StatusOK, resp)
}

func (s *Server) chatJID(r *http.Request) (types.JID, error) {
	v, err := s.chatParam(r, r.PathValue("jid"))
	if err != nil {
		return types.EmptyJID, err
	}
	return types.ParseJID(v)
}

// POST /api/chats/{jid}/read
func (s *Server) handleMarkChatRead(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	n, err := s.sender.MarkChatRead(r.Context(), jid)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"marked": n})
}

// POST /api/chats/{jid}/presence {"state": "typing"|"recording"|"paused"}
func (s *Server) handleChatPresence(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	var req struct {
		State string `json:"state"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if err := s.sender.ChatPresence(r.Context(), jid, req.State); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// lastKey returns the latest stored message in a chat as an app state key.
func (s *Server) lastKey(ctx context.Context, jid types.JID) (time.Time, *waCommon.MessageKey) {
	m, err := s.store.LatestMessageIn(ctx, jid.String(), nil)
	if err != nil {
		return time.Now(), nil
	}
	key := &waCommon.MessageKey{RemoteJID: proto.String(m.Chat), FromMe: proto.Bool(m.FromMe), ID: proto.String(m.ID)}
	if !m.FromMe && jid.Server == types.GroupServer {
		key.Participant = proto.String(m.Sender)
	}
	return m.Timestamp, key
}

func (s *Server) sendAppState(ctx context.Context, patch appstate.PatchInfo) error {
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	return cli.SendAppState(ctx, patch)
}

// PUT /api/chats/{jid}/archive {"archived": true}
func (s *Server) handleArchiveChat(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	var req struct {
		Archived *bool `json:"archived"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Archived == nil {
		return errBadRequest("archived (true/false) is required")
	}
	ts, key := s.lastKey(r.Context(), jid)
	if err := s.sendAppState(r.Context(), appstate.BuildArchive(jid, *req.Archived, ts, key)); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "archived": *req.Archived})
}

// PUT /api/chats/{jid}/pin {"pinned": true}
func (s *Server) handlePinChat(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	var req struct {
		Pinned *bool `json:"pinned"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Pinned == nil {
		return errBadRequest("pinned (true/false) is required")
	}
	if err := s.sendAppState(r.Context(), appstate.BuildPin(jid, *req.Pinned)); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pinned": *req.Pinned})
}

// PUT /api/chats/{jid}/mute {"muted": true, "duration": "8h"} (no duration = forever)
func (s *Server) handleMuteChat(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	var req struct {
		Muted    *bool  `json:"muted"`
		Duration string `json:"duration,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Muted == nil {
		return errBadRequest("muted (true/false) is required")
	}
	var d time.Duration
	if req.Duration != "" {
		if d, err = parseLongDuration(req.Duration); err != nil || d <= 0 {
			return errBadRequest("duration must be a positive duration like 8h or 7d")
		}
	}
	if err := s.sendAppState(r.Context(), appstate.BuildMute(jid, *req.Muted, d)); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "muted": *req.Muted})
}

// PUT /api/chats/{jid}/disappearing {"timer": "24h"|"7d"|"90d"|"off"}
func (s *Server) handleDisappearing(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatJID(r)
	if err != nil {
		return err
	}
	var req struct {
		Timer string `json:"timer"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	var d time.Duration
	switch strings.ToLower(req.Timer) {
	case "off", "0", "":
	case "24h", "1d":
		d = 24 * time.Hour
	case "7d":
		d = 7 * 24 * time.Hour
	case "90d":
		d = 90 * 24 * time.Hour
	default:
		return errBadRequest("timer must be one of off, 24h, 7d, 90d")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SetDisappearingTimer(r.Context(), jid, d, time.Now()); err != nil {
		return err
	}
	secs := uint32(d.Seconds())
	_ = s.store.UpsertChat(r.Context(), store.ChatUpdate{JID: jid.String(), Type: wa.ChatTypeOf(jid), Ephemeral: &secs})
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "ephemeral_seconds": secs})
}

// parseLongDuration extends time.ParseDuration with a "d" (days) unit.
func parseLongDuration(v string) (time.Duration, error) {
	if strings.HasSuffix(v, "d") {
		n, err := strconv.ParseFloat(strings.TrimSuffix(v, "d"), 64)
		if err != nil {
			return 0, err
		}
		return time.Duration(n * float64(24*time.Hour)), nil
	}
	return time.ParseDuration(v)
}
