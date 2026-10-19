package api

import (
	"context"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"whatsapp-automation/internal/wa"
)

type contactOut struct {
	JID           string `json:"jid"`
	Phone         string `json:"phone,omitempty"`
	LID           string `json:"lid,omitempty"`
	Name          string `json:"name,omitempty"`
	FullName      string `json:"full_name,omitempty"`
	FirstName     string `json:"first_name,omitempty"`
	PushName      string `json:"push_name,omitempty"`
	BusinessName  string `json:"business_name,omitempty"`
	RedactedPhone string `json:"redacted_phone,omitempty"`
	InAddressBook bool   `json:"in_address_book"`
}

// GET /api/contacts — contacts synced from the phone plus people seen in
// chats (push names). LID-only entries are merged into their phone number.
func (s *Server) handleListContacts(w http.ResponseWriter, r *http.Request) error {
	cli, err := s.wa.ReadyClient()
	if err != nil {
		if cli = s.wa.Client(); cli.Store.ID == nil {
			return err
		}
	}
	all, err := cli.Store.Contacts.GetAllContacts(r.Context())
	if err != nil {
		return err
	}
	byKey := map[string]*contactOut{}
	for jid, info := range all {
		canonical, lid := jid, types.EmptyJID
		if jid.Server == types.HiddenUserServer {
			lid = jid
			if pn, err := cli.Store.LIDs.GetPNForLID(r.Context(), jid); err == nil && !pn.IsEmpty() {
				canonical = pn
			}
		}
		key := canonical.String()
		c := byKey[key]
		if c == nil {
			c = &contactOut{JID: key, Phone: phoneOf(canonical)}
			byKey[key] = c
		}
		if !lid.IsEmpty() {
			c.LID = lid.String()
		}
		c.FullName = firstNonEmpty(c.FullName, info.FullName)
		c.FirstName = firstNonEmpty(c.FirstName, info.FirstName)
		c.PushName = firstNonEmpty(c.PushName, info.PushName)
		c.BusinessName = firstNonEmpty(c.BusinessName, info.BusinessName)
		c.RedactedPhone = firstNonEmpty(c.RedactedPhone, info.RedactedPhone)
		c.InAddressBook = c.InAddressBook || info.FullName != ""
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	onlyBook, err := boolQuery(r, "address_book")
	if err != nil {
		return err
	}
	out := make([]*contactOut, 0, len(byKey))
	for _, c := range byKey {
		c.Name = firstNonEmpty(c.FullName, c.FirstName, c.PushName, c.BusinessName)
		if onlyBook != nil && c.InAddressBook != *onlyBook {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(c.Name+" "+c.PushName+" "+c.BusinessName), q) && !strings.Contains(c.JID, q) {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if (out[i].Name == "") != (out[j].Name == "") {
			return out[i].Name != ""
		}
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	return writeJSON(w, http.StatusOK, map[string]any{"contacts": out, "total": len(out)})
}

// POST /api/contacts/check {"phones": ["+91 98765 43210", ...]}
func (s *Server) handleCheckNumbers(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Phones []string `json:"phones"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if len(req.Phones) == 0 || len(req.Phones) > 500 {
		return errBadRequest("phones must contain between 1 and 500 numbers")
	}
	res, err := s.sender.CheckNumbers(r.Context(), req.Phones)
	if err != nil {
		return err
	}
	type result struct {
		Query        string `json:"query"`
		OnWhatsApp   bool   `json:"on_whatsapp"`
		JID          string `json:"jid,omitempty"`
		LID          string `json:"lid,omitempty"`
		VerifiedName string `json:"verified_business_name,omitempty"`
	}
	out := make([]result, 0, len(res))
	for _, item := range res {
		rr := result{Query: item.Query, OnWhatsApp: item.IsIn}
		if item.IsIn {
			rr.JID = item.JID.ToNonAD().String()
			if item.PhoneNumber.Server == types.DefaultUserServer {
				rr.JID = item.PhoneNumber.ToNonAD().String()
			}
			if item.JID.Server == types.HiddenUserServer {
				rr.LID = item.JID.ToNonAD().String()
			}
		}
		if item.VerifiedName != nil && item.VerifiedName.Details != nil {
			rr.VerifiedName = item.VerifiedName.Details.GetVerifiedName()
		}
		out = append(out, rr)
	}
	return writeJSON(w, http.StatusOK, map[string]any{"results": out})
}

func (s *Server) userParam(r *http.Request) (types.JID, error) {
	jid, err := wa.ParseJID(r.PathValue("jid"))
	if err != nil {
		return types.EmptyJID, errBadRequest("invalid contact %q: %v", r.PathValue("jid"), err)
	}
	if jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer {
		return types.EmptyJID, errBadRequest("%s is not a user JID", jid)
	}
	return jid, nil
}

// GET /api/contacts/{jid} — stored names plus live profile info.
func (s *Server) handleGetContact(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.userParam(r)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	out := map[string]any{"jid": jid.String(), "phone": phoneOf(jid)}
	if info, err := cli.Store.Contacts.GetContact(r.Context(), jid); err == nil && info.Found {
		out["name"] = contactName(info)
		out["full_name"] = info.FullName
		out["push_name"] = info.PushName
		out["business_name"] = info.BusinessName
		out["in_address_book"] = info.FullName != ""
	}
	if alt, err := cli.Store.GetAltJID(r.Context(), jid); err == nil && !alt.IsEmpty() {
		out["alt_jid"] = alt.String()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	users, err := cli.GetUserInfo(ctx, []types.JID{jid})
	if err != nil {
		return err
	}
	if u, ok := users[jid]; ok {
		out["about"] = u.Status
		out["picture_id"] = u.PictureID
		out["devices"] = len(u.Devices)
		if !u.LID.IsEmpty() {
			out["lid"] = u.LID.String()
		}
		if u.VerifiedName != nil && u.VerifiedName.Details != nil {
			out["verified_business_name"] = u.VerifiedName.Details.GetVerifiedName()
		}
		out["on_whatsapp"] = true
	} else {
		out["on_whatsapp"] = false
	}
	return writeJSON(w, http.StatusOK, out)
}

// GET /api/contacts/{jid}/picture — profile picture URL (users or groups).
// ?preview=true for the thumbnail; ?format=image to proxy the image bytes.
func (s *Server) handleContactPicture(w http.ResponseWriter, r *http.Request) error {
	jid, err := wa.ParseJID(r.PathValue("jid"))
	if err != nil {
		return errBadRequest("invalid jid: %v", err)
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	preview, _ := strconv.ParseBool(r.URL.Query().Get("preview"))
	info, err := cli.GetProfilePictureInfo(r.Context(), jid, &whatsmeow.GetProfilePictureParams{Preview: preview})
	if err != nil {
		if err == whatsmeow.ErrProfilePictureUnauthorized {
			return &apiError{http.StatusForbidden, "picture_hidden", "the profile picture is hidden by the user's privacy settings"}
		}
		if err == whatsmeow.ErrProfilePictureNotSet {
			return errNotFound("no profile picture set")
		}
		return err
	}
	if info == nil {
		return errNotFound("no profile picture set")
	}
	if r.URL.Query().Get("format") != "image" {
		return writeJSON(w, http.StatusOK, map[string]any{"url": info.URL, "id": info.ID, "type": info.Type})
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, info.URL, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.Header().Set("Cache-Control", "private, max-age=3600")
	_, err = io.Copy(w, io.LimitReader(resp.Body, 10<<20))
	return err
}

// GET /api/contacts/{jid}/business
func (s *Server) handleBusinessProfile(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.userParam(r)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	bp, err := cli.GetBusinessProfile(r.Context(), jid)
	if err != nil {
		return err
	}
	if bp == nil {
		return errNotFound("%s is not a business account", jid)
	}
	cats := make([]string, 0, len(bp.Categories))
	for _, c := range bp.Categories {
		cats = append(cats, c.Name)
	}
	return writeJSON(w, http.StatusOK, map[string]any{
		"jid": bp.JID.String(), "address": bp.Address, "email": bp.Email, "categories": cats,
		"profile_options": bp.ProfileOptions, "business_hours_timezone": bp.BusinessHoursTimeZone, "business_hours": bp.BusinessHours,
	})
}

// PUT /api/contacts/{jid}/block {"blocked": true}
func (s *Server) handleBlockContact(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.userParam(r)
	if err != nil {
		return err
	}
	var req struct {
		Blocked *bool `json:"blocked"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Blocked == nil {
		return errBadRequest("blocked (true/false) is required")
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	action := events.BlocklistChangeActionUnblock
	if *req.Blocked {
		action = events.BlocklistChangeActionBlock
	}
	current, err := cli.GetBlocklist(r.Context(), "")
	if err != nil {
		return err
	}
	if _, err := cli.UpdateBlocklist(r.Context(), jid, action, current.DHash); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true, "blocked": *req.Blocked})
}

// GET /api/blocklist
func (s *Server) handleBlocklist(w http.ResponseWriter, r *http.Request) error {
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	bl, err := cli.GetBlocklist(r.Context(), "")
	if err != nil {
		return err
	}
	type item struct {
		JID string `json:"jid"`
		LID string `json:"lid,omitempty"`
	}
	out := []item{}
	for _, it := range bl.Items {
		i := item{}
		if !it.PN.IsEmpty() {
			i.JID = it.PN.String()
		}
		if !it.LID.IsEmpty() {
			i.LID = it.LID.String()
			if i.JID == "" {
				i.JID = i.LID
			}
		}
		out = append(out, i)
	}
	return writeJSON(w, http.StatusOK, map[string]any{"blocked": out})
}

// POST /api/contacts/{jid}/subscribe-presence — receive presence events for
// this contact (requires being online: set WA_PRESENCE=available).
func (s *Server) handleSubscribePresence(w http.ResponseWriter, r *http.Request) error {
	jid, err := s.userParam(r)
	if err != nil {
		return err
	}
	cli, err := s.wa.ReadyClient()
	if err != nil {
		return err
	}
	if err := cli.SubscribePresence(r.Context(), jid); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
