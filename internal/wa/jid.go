package wa

import (
	"context"
	"fmt"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"whatsapp-automation/internal/model"
)

// ParseJID accepts the forms people actually pass around:
//
//	+91 98765-43210        phone number (any punctuation)
//	919876543210@s.whatsapp.net
//	919876543210@c.us      (whatsapp-web.js style)
//	120363012345678901@g.us
//	123456789012345@lid, ...@newsletter, status@broadcast
func ParseJID(s string) (types.JID, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return types.EmptyJID, fmt.Errorf("empty JID / phone number")
	}
	if !strings.Contains(s, "@") {
		digits := onlyDigits(s)
		if len(digits) >= 18 && strings.HasPrefix(digits, "120363") && digits == s {
			// Bare group ID, as shown in some tools (groups are "120363...@g.us").
			return types.NewJID(digits, types.GroupServer), nil
		}
		if len(digits) < 7 || len(digits) > 15 {
			return types.EmptyJID, fmt.Errorf("%q is not a valid phone number (use international format with country code, e.g. 919876543210) or JID", s)
		}
		return types.NewJID(digits, types.DefaultUserServer), nil
	}
	if strings.HasSuffix(s, "@c.us") {
		s = strings.TrimSuffix(s, "@c.us") + "@" + types.DefaultUserServer
	}
	j, err := types.ParseJID(s)
	if err != nil {
		return types.EmptyJID, fmt.Errorf("invalid JID %q: %w", s, err)
	}
	if j.User == "" {
		return types.EmptyJID, fmt.Errorf("invalid JID %q: missing user part", s)
	}
	return j.ToNonAD(), nil
}

// ChatTypeOf classifies a chat JID.
func ChatTypeOf(j types.JID) string {
	switch j.Server {
	case types.GroupServer:
		return model.ChatGroup
	case types.NewsletterServer:
		return model.ChatNewsletter
	case types.BroadcastServer:
		if j.User == types.StatusBroadcastJID.User {
			return model.ChatStatus
		}
		return model.ChatBroadcast
	default:
		return model.ChatUser
	}
}

// resolver maps between LIDs and phone-number JIDs using whatsmeow's store.
type resolver struct {
	cli *whatsmeow.Client
}

// PN returns the phone-number JID for a user JID when it is known; for
// non-LID JIDs it returns the JID itself (without device).
func (r resolver) PN(ctx context.Context, j types.JID) types.JID {
	j = j.ToNonAD()
	if j.Server != types.HiddenUserServer || r.cli == nil {
		return j
	}
	if pn, err := r.cli.Store.LIDs.GetPNForLID(ctx, j); err == nil && !pn.IsEmpty() {
		return pn.ToNonAD()
	}
	return j
}

// LID returns the LID for a phone-number JID when it is known.
func (r resolver) LID(ctx context.Context, j types.JID) types.JID {
	j = j.ToNonAD()
	if j.Server == types.HiddenUserServer {
		return j
	}
	if j.Server != types.DefaultUserServer || r.cli == nil {
		return types.EmptyJID
	}
	if lid, err := r.cli.Store.LIDs.GetLIDForPN(ctx, j); err == nil && !lid.IsEmpty() {
		return lid.ToNonAD()
	}
	return types.EmptyJID
}

// canonicalUser picks the phone-number form of a user JID when possible,
// preferring an explicitly provided alternate (e.g. sender_pn attribute).
func (r resolver) canonicalUser(ctx context.Context, j, alt types.JID) (canonical, lid types.JID) {
	j = j.ToNonAD()
	alt = alt.ToNonAD()
	if j.Server == types.HiddenUserServer {
		lid = j
		if alt.Server == types.DefaultUserServer {
			return alt, lid
		}
		return r.PN(ctx, j), lid
	}
	if alt.Server == types.HiddenUserServer {
		lid = alt
	}
	return j, lid
}

// CanonicalChat returns the JID under which a chat is stored (phone number
// for DMs when the LID mapping is known).
func (r resolver) CanonicalChat(ctx context.Context, chat types.JID) types.JID {
	if chat.Server == types.HiddenUserServer {
		return r.PN(ctx, chat)
	}
	return chat.ToNonAD()
}

func phoneOf(j types.JID) string {
	if j.Server == types.DefaultUserServer {
		return j.User
	}
	return ""
}
