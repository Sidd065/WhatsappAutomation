package api

import (
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
)

type messageList struct {
	Messages   []*model.Message `json:"messages"`
	Count      int              `json:"count"`
	HasMore    bool             `json:"has_more"`
	NextCursor int64            `json:"next_cursor,omitempty"`
	Order      string           `json:"order"`
}

// parseMessageFilter reads the common list filters from the query string.
func (s *Server) parseMessageFilter(r *http.Request, defaultDesc bool) (store.MessageFilter, bool, error) {
	q := r.URL.Query()
	f := store.MessageFilter{Desc: defaultDesc}
	switch strings.ToLower(q.Get("order")) {
	case "":
	case "asc":
		f.Desc = false
	case "desc":
		f.Desc = true
	default:
		return f, false, errBadRequest("order must be asc or desc")
	}
	for _, c := range splitParam(q["chat"]) {
		jid, err := s.chatParam(r, c)
		if err != nil {
			return f, false, err
		}
		f.Chats = append(f.Chats, jid)
	}
	for _, snd := range splitParam(q["sender"]) {
		j, err := wa.ParseJID(snd)
		if err != nil {
			return f, false, errBadRequest("invalid sender %q: %v", snd, err)
		}
		f.Sender = append(f.Sender, j.String())
	}
	f.Types = splitParam(q["type"])
	if v := q.Get("from_me"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return f, false, errBadRequest("from_me must be true or false")
		}
		f.FromMe = &b
	}
	var err error
	if c := q.Get("cursor"); c != "" {
		cur, err := int64Param(c, "cursor")
		if err != nil {
			return f, false, err
		}
		if f.Desc {
			f.BeforeSeq = cur
		} else {
			f.AfterSeq = cur
		}
	}
	if f.Since, err = timeParam(q.Get("since"), "since"); err != nil {
		return f, false, err
	}
	if f.Until, err = timeParam(q.Get("until"), "until"); err != nil {
		return f, false, err
	}
	f.Query = q.Get("q")
	limit, err := int64Param(q.Get("limit"), "limit")
	if err != nil {
		return f, false, err
	}
	if limit > 1000 {
		return f, false, errBadRequest("limit must be at most 1000")
	}
	f.Limit = int(limit)
	if f.Limit == 0 {
		f.Limit = 100
	}
	raw, _ := strconv.ParseBool(q.Get("raw"))
	return f, raw, nil
}

func (s *Server) listMessages(w http.ResponseWriter, r *http.Request, f store.MessageFilter, raw bool) error {
	msgs, hasMore, err := s.store.ListMessages(r.Context(), f)
	if err != nil {
		return err
	}
	if msgs == nil {
		msgs = []*model.Message{}
	}
	if raw {
		for _, m := range msgs {
			s.attachRaw(r, m)
		}
	}
	resp := messageList{Messages: msgs, Count: len(msgs), HasMore: hasMore, Order: "asc"}
	if f.Desc {
		resp.Order = "desc"
	}
	if len(msgs) > 0 {
		resp.NextCursor = msgs[len(msgs)-1].Seq
	}
	return writeJSON(w, http.StatusOK, resp)
}

// GET /api/messages — query stored messages (newest first by default; page
// with ?cursor=<next_cursor>). To consume new activity, read the event log.
func (s *Server) handleListMessages(w http.ResponseWriter, r *http.Request) error {
	f, raw, err := s.parseMessageFilter(r, true)
	if err != nil {
		return err
	}
	return s.listMessages(w, r, f, raw)
}

// GET /api/chats/{jid}/messages — newest first by default.
func (s *Server) handleChatMessages(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.chatParam(r, r.PathValue("jid"))
	if err != nil {
		return err
	}
	f, raw, err := s.parseMessageFilter(r, true)
	if err != nil {
		return err
	}
	f.Chats = []string{jid}
	return s.listMessages(w, r, f, raw)
}

func (s *Server) getMessage(r *http.Request) (*model.Message, error) {
	chat := ""
	if c := r.URL.Query().Get("chat"); c != "" {
		jid, err := s.chatParam(r, c)
		if err != nil {
			return nil, err
		}
		chat = jid
	}
	m, err := s.store.GetMessage(r.Context(), r.PathValue("id"), chat)
	if errors.Is(err, store.ErrNotFound) {
		return nil, &apiError{http.StatusNotFound, "message_not_found", "message not found in the local store (it may have expired or been deleted)"}
	}
	return m, err
}

func (s *Server) handleGetMessage(w http.ResponseWriter, r *http.Request) error {
	m, err := s.getMessage(r)
	if err != nil {
		return err
	}
	if raw, _ := strconv.ParseBool(r.URL.Query().Get("raw")); raw {
		s.attachRaw(r, m)
	}
	return writeJSON(w, http.StatusOK, m)
}

// attachRaw adds the protobuf content as JSON for advanced consumers.
func (s *Server) attachRaw(r *http.Request, m *model.Message) {
	raw, err := s.store.GetRaw(r.Context(), m.Seq)
	if err != nil || len(raw) == 0 {
		return
	}
	var msg waE2E.Message
	if proto.Unmarshal(raw, &msg) != nil {
		return
	}
	if b, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(&msg); err == nil {
		m.Raw = json.RawMessage(b)
	}
}

// GET /api/messages/{id}/media — downloads (and caches) the attachment.
func (s *Server) handleMessageMedia(w http.ResponseWriter, r *http.Request) error {
	m, err := s.getMessage(r)
	if err != nil {
		return err
	}
	if m.Revoked {
		return &apiError{http.StatusGone, "revoked", "this message was deleted for everyone"}
	}
	name, err := s.media.Fetch(r.Context(), m)
	if err != nil {
		return err
	}
	f, err := os.Open(s.media.FilePath(name))
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	mt := m.Media.MimeType
	if mt == "" {
		mt = "application/octet-stream"
	}
	w.Header().Set("Content-Type", mt)
	filename := m.Media.FileName
	if filename == "" {
		filename = m.ID + filepath.Ext(name)
	}
	disposition := "inline"
	if d, _ := strconv.ParseBool(r.URL.Query().Get("download")); d {
		disposition = "attachment"
	}
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": filename}))
	w.Header().Set("Cache-Control", "private, max-age=3600")
	http.ServeContent(w, r, filename, st.ModTime(), f)
	return nil
}

func (s *Server) handleMessageReceipts(w http.ResponseWriter, r *http.Request) error {
	m, err := s.getMessage(r)
	if err != nil {
		return err
	}
	receipts, err := s.store.ListReceipts(r.Context(), m.ID)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"message_id": m.ID, "status": m.Status, "receipts": receipts})
}

type refReq struct {
	Chat   string `json:"chat,omitempty"`
	Sender string `json:"sender,omitempty"`
}

func (q refReq) ref(id string) wa.MessageRef {
	return wa.MessageRef{ID: id, Chat: q.Chat, Sender: q.Sender}
}

func (s *Server) handleReact(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		refReq
		Emoji *string `json:"emoji"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Emoji == nil {
		return errBadRequest("emoji is required (use \"\" to remove your reaction)")
	}
	res, err := s.sender.React(r.Context(), req.ref(r.PathValue("id")), *req.Emoji)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleEdit(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		refReq
		Text string `json:"text"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	res, err := s.sender.Edit(r.Context(), req.ref(r.PathValue("id")), req.Text)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRevoke(w http.ResponseWriter, r *http.Request) error {
	var req refReq
	if err := decodeOptionalJSON(r, &req); err != nil {
		return err
	}
	res, err := s.sender.Revoke(r.Context(), req.ref(r.PathValue("id")))
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleForward(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Chat string `json:"chat,omitempty"`
		wa.Options
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	res, err := s.sender.Forward(r.Context(), wa.MessageRef{ID: r.PathValue("id"), Chat: req.Chat}, req.Options)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

func (s *Server) handleMarkMessageRead(w http.ResponseWriter, r *http.Request) error {
	m, err := s.getMessage(r)
	if err != nil {
		return err
	}
	n, err := s.sender.MarkRead(r.Context(), []*model.Message{m})
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"marked": n})
}

func (s *Server) handleVote(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		refReq
		Options []string `json:"options"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Options == nil {
		return errBadRequest("options is required (an empty list withdraws your vote)")
	}
	res, err := s.sender.Vote(r.Context(), req.ref(r.PathValue("id")), req.Options)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, res)
}

// GET /api/polls/{id} — poll definition plus current vote tally.
func (s *Server) handleGetPoll(w http.ResponseWriter, r *http.Request) error {
	poll, err := s.store.GetPoll(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound("poll not known (polls are tracked once sent or received by this server)")
	} else if err != nil {
		return err
	}
	votes, err := s.store.ListVotes(r.Context(), poll.ID)
	if err != nil {
		return err
	}
	type tally struct {
		Option string   `json:"option"`
		Votes  int      `json:"votes"`
		Voters []string `json:"voters"`
	}
	results := make([]tally, len(poll.Options))
	idx := map[string]int{}
	for i, o := range poll.Options {
		results[i] = tally{Option: o, Voters: []string{}}
		idx[o] = i
	}
	voters := 0
	for _, v := range votes {
		if len(v.Options) > 0 {
			voters++
		}
		for _, o := range v.Options {
			if i, ok := idx[o]; ok {
				results[i].Votes++
				results[i].Voters = append(results[i].Voters, v.Voter)
			}
		}
	}
	return writeJSON(w, http.StatusOK, map[string]any{
		"poll": poll, "results": results, "total_voters": voters, "votes": votes,
	})
}

// ---------------------------------------------------------------------------
// helpers

// chatParam parses a chat reference (phone number or JID) without checking
// WhatsApp, mapping alternate JIDs (LIDs) to the stored chat.
func (s *Server) chatParam(r *http.Request, v string) (string, error) {
	jid, err := wa.ParseJID(v)
	if err != nil {
		return "", errBadRequest("invalid chat %q: %v", v, err)
	}
	return s.store.ResolveChatJID(r.Context(), jid.String()), nil
}

func splitParam(vals []string) []string {
	var out []string
	for _, v := range vals {
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

func int64Param(v, name string) (int64, error) {
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, errBadRequest("%s must be a non-negative integer", name)
	}
	return n, nil
}

// timeParam accepts RFC 3339 timestamps, unix seconds, or a relative
// duration like "-15m" / "2h" (meaning that long ago).
func timeParam(v, name string) (time.Time, error) {
	if v == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339, v); err == nil {
		return t, nil
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n > 1e12 {
			return time.UnixMilli(n), nil
		}
		return time.Unix(n, 0), nil
	}
	if d, err := time.ParseDuration(strings.TrimPrefix(v, "-")); err == nil {
		return time.Now().Add(-d), nil
	}
	return time.Time{}, errBadRequest("%s must be an RFC 3339 time, unix timestamp, or duration like 15m", name)
}

func boolQuery(r *http.Request, name string) (*bool, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return nil, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return nil, errBadRequest("%s must be true or false", name)
	}
	return &b, nil
}
