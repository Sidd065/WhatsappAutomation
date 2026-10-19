package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"whatsapp-automation/internal/wa"
)

type participantOut struct {
	JID          string `json:"jid"`
	Phone        string `json:"phone,omitempty"`
	LID          string `json:"lid,omitempty"`
	Name         string `json:"name,omitempty"`
	IsAdmin      bool   `json:"is_admin"`
	IsSuperAdmin bool   `json:"is_super_admin"`
}

type groupOut struct {
	JID                string           `json:"jid"`
	Name               string           `json:"name"`
	Topic              string           `json:"topic,omitempty"`
	Owner              string           `json:"owner,omitempty"`
	CreatedAt          *time.Time       `json:"created_at,omitempty"`
	ParticipantCount   int              `json:"participant_count"`
	IsAdmin            bool             `json:"is_admin"`
	Announce           bool             `json:"announce"`
	Locked             bool             `json:"locked"`
	JoinApproval       bool             `json:"join_approval"`
	MemberAddMode      string           `json:"member_add_mode,omitempty"`
	EphemeralSeconds   uint32           `json:"ephemeral_seconds,omitempty"`
	IsCommunity        bool             `json:"is_community,omitempty"`
	ParentJID          string           `json:"parent_jid,omitempty"`
	AddressingMode     string           `json:"addressing_mode,omitempty"`
	Participants       []participantOut `json:"participants,omitempty"`
	ParticipantsFailed []participantErr `json:"participant_errors,omitempty"`
}

type participantErr struct {
	JID   string `json:"jid"`
	Error int    `json:"error_code"`
	// A code with an invite request means the user's privacy settings
	// prevented adding them; an invite was generated instead.
	InviteCode string `json:"invite_code,omitempty"`
}

func (s *Server) groupOut(ctx context.Context, g *types.GroupInfo, withParticipants bool) *groupOut {
	cli := s.wa.Client()
	own, ownLID := s.wa.OwnJID(), s.wa.OwnLID()
	out := &groupOut{
		JID: g.JID.String(), Name: g.Name, Topic: g.Topic,
		Announce: g.IsAnnounce, Locked: g.IsLocked, JoinApproval: g.IsJoinApprovalRequired,
		MemberAddMode: string(g.MemberAddMode), IsCommunity: g.IsParent, AddressingMode: string(g.AddressingMode),
		ParticipantCount: len(g.Participants),
	}
	if out.ParticipantCount == 0 {
		out.ParticipantCount = g.ParticipantCount
	}
	if !g.OwnerPN.IsEmpty() {
		out.Owner = g.OwnerPN.String()
	} else if !g.OwnerJID.IsEmpty() {
		out.Owner = g.OwnerJID.String()
	}
	if !g.GroupCreated.IsZero() {
		t := g.GroupCreated
		out.CreatedAt = &t
	}
	if g.IsEphemeral {
		out.EphemeralSeconds = g.DisappearingTimer
	}
	if !g.LinkedParentJID.IsEmpty() {
		out.ParentJID = g.LinkedParentJID.String()
	}
	for _, p := range g.Participants {
		po := participantOut{JID: p.JID.String(), IsAdmin: p.IsAdmin || p.IsSuperAdmin, IsSuperAdmin: p.IsSuperAdmin}
		if !p.PhoneNumber.IsEmpty() {
			po.JID = p.PhoneNumber.ToNonAD().String()
			po.Phone = p.PhoneNumber.User
		} else if p.JID.Server == types.DefaultUserServer {
			po.Phone = p.JID.User
		}
		if !p.LID.IsEmpty() {
			po.LID = p.LID.ToNonAD().String()
		} else if p.JID.Server == types.HiddenUserServer {
			po.LID = p.JID.String()
		}
		isMe := (po.Phone != "" && po.Phone == own.User) || (!ownLID.IsEmpty() && strings.HasPrefix(po.LID, ownLID.User+"@"))
		if isMe {
			out.IsAdmin = po.IsAdmin
		}
		if withParticipants {
			if cli.Store.Contacts != nil {
				if info, err := cli.Store.Contacts.GetContact(ctx, p.JID); err == nil && info.Found {
					po.Name = contactName(info)
				} else if !p.PhoneNumber.IsEmpty() {
					if info, err := cli.Store.Contacts.GetContact(ctx, p.PhoneNumber); err == nil && info.Found {
						po.Name = contactName(info)
					}
				}
			}
			if isMe && po.Name == "" {
				po.Name = "You"
			}
			if po.Name == "" && p.DisplayName != "" {
				po.Name = p.DisplayName
			}
			out.Participants = append(out.Participants, po)
		}
	}
	return out
}

func (s *Server) groupDetails(ctx context.Context, jid string, maxAge time.Duration) (*groupOut, error) {
	gj, err := types.ParseJID(jid)
	if err != nil {
		return nil, err
	}
	g, err := s.proc.GroupInfo(ctx, gj, maxAge)
	if err != nil {
		return nil, err
	}
	return s.groupOut(ctx, g, true), nil
}

func (s *Server) groupParam(r *http.Request) (types.JID, error) {
	jid, err := wa.ParseJID(r.PathValue("jid"))
	if err != nil {
		return types.EmptyJID, errBadRequest("invalid group %q: %v", r.PathValue("jid"), err)
	}
	if jid.Server != types.GroupServer {
		return types.EmptyJID, errBadRequest("%s is not a group JID (expected ...@g.us)", jid)
	}
	return jid, nil
}

// GET /api/groups — live list of joined groups.
func (s *Server) handleListGroups(w http.ResponseWriter, r *http.Request) error {
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	groups, err := cli.GetJoinedGroups(r.Context())
	if err != nil {
		return err
	}
	withParts, err := boolQuery(r, "participants")
	if err != nil {
		return err
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	out := make([]*groupOut, 0, len(groups))
	for _, g := range groups {
		if q != "" && !strings.Contains(strings.ToLower(g.Name), q) {
			continue
		}
		out = append(out, s.groupOut(r.Context(), g, withParts != nil && *withParts))
	}
	return writeJSON(w, http.StatusOK, map[string]any{"groups": out, "total": len(out)})
}

// GET /api/groups/{jid}
func (s *Server) handleGetGroup(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	g, err := s.groupDetails(r.Context(), jid.String(), 0)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, g)
}

func (s *Server) parseParticipants(list []string) ([]types.JID, error) {
	if len(list) == 0 {
		return nil, errBadRequest("participants is required")
	}
	out := make([]types.JID, 0, len(list))
	for _, p := range list {
		j, err := wa.ParseJID(p)
		if err != nil {
			return nil, errBadRequest("invalid participant %q: %v", p, err)
		}
		if j.Server != types.DefaultUserServer && j.Server != types.HiddenUserServer {
			return nil, errBadRequest("participant %q is not a user", p)
		}
		out = append(out, j)
	}
	return out, nil
}

func participantErrors(parts []types.GroupParticipant) []participantErr {
	var out []participantErr
	for _, p := range parts {
		if p.Error == 0 {
			continue
		}
		pe := participantErr{JID: p.JID.String(), Error: p.Error}
		if !p.PhoneNumber.IsEmpty() {
			pe.JID = p.PhoneNumber.String()
		}
		if p.AddRequest != nil {
			pe.InviteCode = p.AddRequest.Code
		}
		out = append(out, pe)
	}
	return out
}

// POST /api/groups {"name": "...", "participants": [...]}
func (s *Server) handleCreateGroup(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name         string   `json:"name"`
		Participants []string `json:"participants"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || len([]rune(req.Name)) > 100 {
		return errBadRequest("name is required (max 100 characters)")
	}
	var parts []types.JID
	if len(req.Participants) > 0 {
		var err error
		if parts, err = s.parseParticipants(req.Participants); err != nil {
			return err
		}
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	g, err := cli.CreateGroup(r.Context(), whatsmeow.ReqCreateGroup{Name: req.Name, Participants: parts})
	if err != nil {
		return err
	}
	out := s.groupOut(r.Context(), g, true)
	out.ParticipantsFailed = participantErrors(g.Participants)
	return writeJSON(w, http.StatusCreated, out)
}

// PUT /api/groups/{jid}/name {"name": "..."}
func (s *Server) handleGroupName(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Name string `json:"name"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if strings.TrimSpace(req.Name) == "" {
		return errBadRequest("name is required")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SetGroupName(r.Context(), jid, req.Name); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// PUT /api/groups/{jid}/description {"description": "..."} ("" clears it)
func (s *Server) handleGroupDescription(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Description *string `json:"description"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Description == nil {
		return errBadRequest("description is required (use \"\" to clear)")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SetGroupDescription(r.Context(), jid, *req.Description); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// PUT /api/groups/{jid}/photo — url/base64 JSON or multipart file; the
// image is center-cropped to a square JPEG.
func (s *Server) handleGroupPhoto(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		URL      string `json:"url,omitempty"`
		Base64   string `json:"base64,omitempty"`
		MimeType string `json:"mime_type,omitempty"`
		Remove   bool   `json:"remove,omitempty"`
	}
	file, err := s.decodeSend(r, &req)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if req.Remove {
		if _, err := cli.SetGroupPhoto(r.Context(), jid, nil); err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "removed": true})
	}
	in := &wa.MediaInput{URL: req.URL, Base64: req.Base64, MimeType: req.MimeType}
	if file != nil {
		in.Data, in.MimeType, in.FileName = file.data, firstNonEmpty(req.MimeType, file.mimeType), file.name
	}
	p, err := s.media.Loader().Load(r.Context(), in)
	if err != nil {
		return errBadRequest("%v", err)
	}
	jpeg, err := wa.SquareJPEG(p.Data, 640)
	if err != nil {
		return errBadRequest("could not process image: %v", err)
	}
	id, err := cli.SetGroupPhoto(r.Context(), jid, jpeg)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "picture_id": id})
}

// PUT /api/groups/{jid}/settings — any subset of the fields.
func (s *Server) handleGroupSettings(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Announce      *bool  `json:"announce,omitempty"`      // only admins can send messages
		Locked        *bool  `json:"locked,omitempty"`        // only admins can edit group info
		JoinApproval  *bool  `json:"join_approval,omitempty"` // admins approve new members
		MemberAddMode string `json:"member_add_mode,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	ctx := r.Context()
	changed := 0
	if req.Announce != nil {
		if err := cli.SetGroupAnnounce(ctx, jid, *req.Announce); err != nil {
			return err
		}
		changed++
	}
	if req.Locked != nil {
		if err := cli.SetGroupLocked(ctx, jid, *req.Locked); err != nil {
			return err
		}
		changed++
	}
	if req.JoinApproval != nil {
		if err := cli.SetGroupJoinApprovalMode(ctx, jid, *req.JoinApproval); err != nil {
			return err
		}
		changed++
	}
	if req.MemberAddMode != "" {
		var mode types.GroupMemberAddMode
		switch req.MemberAddMode {
		case "admins", "admin_add":
			mode = types.GroupMemberAddModeAdmin
		case "all", "all_member_add":
			mode = types.GroupMemberAddModeAllMember
		default:
			return errBadRequest("member_add_mode must be admins or all")
		}
		if err := cli.SetGroupMemberAddMode(ctx, jid, mode); err != nil {
			return err
		}
		changed++
	}
	if changed == 0 {
		return errBadRequest("provide at least one of announce, locked, join_approval, member_add_mode")
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// POST /api/groups/{jid}/participants {"action": "add|remove|promote|demote", "participants": [...]}
func (s *Server) handleGroupParticipants(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Action       string   `json:"action"`
		Participants []string `json:"participants"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	var action whatsmeow.ParticipantChange
	switch req.Action {
	case "add":
		action = whatsmeow.ParticipantChangeAdd
	case "remove":
		action = whatsmeow.ParticipantChangeRemove
	case "promote":
		action = whatsmeow.ParticipantChangePromote
	case "demote":
		action = whatsmeow.ParticipantChangeDemote
	default:
		return errBadRequest("action must be add, remove, promote or demote")
	}
	parts, err := s.parseParticipants(req.Participants)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	res, err := cli.UpdateGroupParticipants(r.Context(), jid, parts, action)
	if err != nil {
		return err
	}
	ok := []string{}
	for _, p := range res {
		if p.Error == 0 {
			j := p.JID
			if !p.PhoneNumber.IsEmpty() {
				j = p.PhoneNumber
			}
			ok = append(ok, j.ToNonAD().String())
		}
	}
	return writeJSON(w, http.StatusOK, map[string]any{"succeeded": ok, "failed": participantErrors(res)})
}

// GET /api/groups/{jid}/invite-link?reset=true
func (s *Server) handleInviteLink(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	reset, err := boolQuery(r, "reset")
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	link, err := cli.GetGroupInviteLink(r.Context(), jid, reset != nil && *reset)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"link": link, "code": strings.TrimPrefix(link, whatsmeow.InviteLinkPrefix)})
}

// POST /api/groups/{jid}/leave
func (s *Server) handleLeaveGroup(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.LeaveGroup(r.Context(), jid); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// GET /api/groups/{jid}/requests — pending join requests.
func (s *Server) handleJoinRequests(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	reqs, err := cli.GetGroupRequestParticipants(r.Context(), jid)
	if err != nil {
		return err
	}
	type item struct {
		JID         string    `json:"jid"`
		RequestedAt time.Time `json:"requested_at"`
	}
	out := []item{}
	for _, rq := range reqs {
		j := rq.JID
		if pn := s.proc.ResolvePN(r.Context(), j); !pn.IsEmpty() {
			j = pn
		}
		out = append(out, item{JID: j.String(), RequestedAt: rq.RequestedAt})
	}
	return writeJSON(w, http.StatusOK, map[string]any{"requests": out})
}

// POST /api/groups/{jid}/requests {"action": "approve|reject", "participants": [...]}
func (s *Server) handleJoinRequestAction(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.groupParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Action       string   `json:"action"`
		Participants []string `json:"participants"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	var action whatsmeow.ParticipantRequestChange
	switch req.Action {
	case "approve":
		action = whatsmeow.ParticipantChangeApprove
	case "reject":
		action = whatsmeow.ParticipantChangeReject
	default:
		return errBadRequest("action must be approve or reject")
	}
	parts, err := s.parseParticipants(req.Participants)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	res, err := cli.UpdateGroupRequestParticipants(r.Context(), jid, parts, action)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "failed": participantErrors(res)})
}

// inviteCode extracts the code from an invite link or returns the input.
func inviteCode(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, whatsmeow.InviteLinkPrefix)
	v = strings.TrimPrefix(v, "http://chat.whatsapp.com/")
	v = strings.TrimPrefix(v, "chat.whatsapp.com/")
	if i := strings.IndexAny(v, "?#/"); i >= 0 {
		v = v[:i]
	}
	return v
}

// POST /api/groups/join {"invite": "https://chat.whatsapp.com/XXXX"}
func (s *Server) handleJoinGroup(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Invite string `json:"invite"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	code := inviteCode(req.Invite)
	if code == "" {
		return errBadRequest("invite (link or code) is required")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	jid, err := cli.JoinGroupWithLink(r.Context(), code)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jid": jid.String()})
}

// GET /api/groups/invite-info?invite=<link or code> — preview a group from
// its invite link without joining.
func (s *Server) handleInviteInfo(w http.ResponseWriter, r *http.Request) error {
	code := inviteCode(r.URL.Query().Get("invite"))
	if code == "" {
		return errBadRequest("invite query parameter (link or code) is required")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	g, err := cli.GetGroupInfoFromLink(r.Context(), code)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, s.groupOut(r.Context(), g, false))
}
