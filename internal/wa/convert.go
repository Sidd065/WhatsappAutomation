package wa

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"whatsapp-automation/internal/model"
)

// skipMessage is returned for messages that carry no user-visible content
// (key distribution, app state sync, history notifications, ...).
var errSkip = skipError{}

type skipError struct{}

func (skipError) Error() string { return "message has no user-visible content" }

// convertMessage turns a decrypted message event into the API model. The
// returned message has no Seq yet. Returns errSkip for protocol noise.
func (p *Processor) convertMessage(ctx context.Context, evt *events.Message, source string) (*model.Message, error) {
	info := evt.Info
	r := p.resolver()
	msg := evt.Message
	if msg == nil {
		return nil, errSkip
	}

	m := &model.Message{
		ID:          info.ID,
		Timestamp:   info.Timestamp,
		FromMe:      info.IsFromMe,
		SenderName:  info.PushName,
		IsViewOnce:  evt.IsViewOnce,
		IsEphemeral: evt.IsEphemeral,
		Source:      source,
	}
	if info.AddressingMode == types.AddressingModeLID || info.Sender.Server == types.HiddenUserServer || info.Chat.Server == types.HiddenUserServer {
		m.Addressing = string(types.AddressingModeLID)
	}

	// Chat: DMs are stored under the phone-number JID when it's known.
	chat := info.Chat.ToNonAD()
	if chat.Server == types.HiddenUserServer {
		alt := info.SenderAlt
		if info.IsFromMe {
			alt = info.RecipientAlt
		}
		if alt.ToNonAD().Server == types.DefaultUserServer {
			chat = alt.ToNonAD()
		} else {
			chat = r.PN(ctx, chat)
		}
	}
	m.Chat = chat.String()
	m.ChatType = ChatTypeOf(chat)
	if m.ChatType == model.ChatUser && info.Chat.Server == types.HiddenUserServer && chat.Server != types.HiddenUserServer {
		// remember the LID so the chat row can be found by either JID
		p.rememberAlt(chat, info.Chat.ToNonAD())
	}

	// Sender.
	if info.IsFromMe {
		own := p.m.OwnJID()
		m.Sender = own.String()
		m.SenderPhone = own.User
		if lid := p.m.OwnLID(); !lid.IsEmpty() {
			m.SenderLID = lid.String()
		}
	} else {
		sender, lid := r.canonicalUser(ctx, info.Sender, info.SenderAlt)
		if info.Chat.Server == types.NewsletterServer {
			sender = chat
		}
		m.Sender = sender.String()
		m.SenderPhone = phoneOf(sender)
		if !lid.IsEmpty() {
			m.SenderLID = lid.String()
		}
	}

	if err := p.fillContent(ctx, evt, m); err != nil {
		return nil, err
	}
	if ci := contextInfoOf(msg); ci != nil {
		p.fillContext(ctx, ci, m)
	}
	return m, nil
}

// fillContent sets Type and the type-specific fields.
func (p *Processor) fillContent(ctx context.Context, evt *events.Message, m *model.Message) error {
	msg := evt.Message
	media := func(mime string, size uint64, sha []byte) *model.Media {
		md := &model.Media{MimeType: mime, Size: size, URL: "/api/messages/" + m.ID + "/media"}
		if len(sha) > 0 {
			md.SHA256 = hex.EncodeToString(sha)
		}
		return md
	}
	switch {
	case msg.Conversation != nil:
		m.Type, m.Text = model.TypeText, msg.GetConversation()
	case msg.ExtendedTextMessage != nil:
		m.Type, m.Text = model.TypeText, msg.GetExtendedTextMessage().GetText()
	case msg.ImageMessage != nil || msg.InstantImageMessage != nil:
		im := msg.GetImageMessage()
		if im == nil {
			im = msg.GetInstantImageMessage()
		}
		m.Type, m.Text = model.TypeImage, im.GetCaption()
		m.Media = media(im.GetMimetype(), im.GetFileLength(), im.GetFileSHA256())
		m.Media.Width, m.Media.Height = im.GetWidth(), im.GetHeight()
		m.IsViewOnce = m.IsViewOnce || im.GetViewOnce()
	case msg.VideoMessage != nil || msg.PtvMessage != nil:
		vm := msg.GetVideoMessage()
		if vm == nil {
			vm = msg.GetPtvMessage()
			m.Subtype = "video_note"
		}
		m.Type, m.Text = model.TypeVideo, vm.GetCaption()
		m.Media = media(vm.GetMimetype(), vm.GetFileLength(), vm.GetFileSHA256())
		m.Media.Width, m.Media.Height, m.Media.Seconds = vm.GetWidth(), vm.GetHeight(), vm.GetSeconds()
		m.Media.GIF = vm.GetGifPlayback()
		m.IsViewOnce = m.IsViewOnce || vm.GetViewOnce()
	case msg.AudioMessage != nil:
		am := msg.GetAudioMessage()
		m.Type = model.TypeAudio
		if am.GetPTT() {
			m.Type = model.TypeVoice
		}
		m.Media = media(am.GetMimetype(), am.GetFileLength(), am.GetFileSHA256())
		m.Media.Seconds = am.GetSeconds()
		m.IsViewOnce = m.IsViewOnce || am.GetViewOnce()
	case msg.DocumentMessage != nil:
		dm := msg.GetDocumentMessage()
		m.Type, m.Text = model.TypeDocument, dm.GetCaption()
		m.Media = media(dm.GetMimetype(), dm.GetFileLength(), dm.GetFileSHA256())
		m.Media.FileName = dm.GetFileName()
		if m.Media.FileName == "" {
			m.Media.FileName = dm.GetTitle()
		}
		m.Media.PageCount = dm.GetPageCount()
	case msg.StickerMessage != nil:
		sm := msg.GetStickerMessage()
		m.Type = model.TypeSticker
		m.Media = media(sm.GetMimetype(), sm.GetFileLength(), sm.GetFileSHA256())
		m.Media.Width, m.Media.Height = sm.GetWidth(), sm.GetHeight()
		m.Media.Animated = sm.GetIsAnimated() || evt.IsLottieSticker
	case msg.LocationMessage != nil:
		lm := msg.GetLocationMessage()
		m.Type = model.TypeLocation
		m.Location = &model.Location{
			Latitude: lm.GetDegreesLatitude(), Longitude: lm.GetDegreesLongitude(),
			Name: lm.GetName(), Address: lm.GetAddress(), URL: lm.GetURL(), Live: lm.GetIsLive(),
			Accuracy: lm.GetAccuracyInMeters(), Caption: lm.GetComment(),
		}
		m.Text = lm.GetComment()
	case msg.LiveLocationMessage != nil:
		lm := msg.GetLiveLocationMessage()
		m.Type = model.TypeLiveLoc
		m.Location = &model.Location{
			Latitude: lm.GetDegreesLatitude(), Longitude: lm.GetDegreesLongitude(),
			Live: true, Accuracy: lm.GetAccuracyInMeters(), Caption: lm.GetCaption(),
		}
		m.Text = lm.GetCaption()
	case msg.ContactMessage != nil:
		cm := msg.GetContactMessage()
		m.Type = model.TypeContact
		m.Contacts = []model.Contact{vcardContact(cm.GetDisplayName(), cm.GetVcard())}
	case msg.ContactsArrayMessage != nil:
		ca := msg.GetContactsArrayMessage()
		m.Type = model.TypeContact
		for _, c := range ca.GetContacts() {
			m.Contacts = append(m.Contacts, vcardContact(c.GetDisplayName(), c.GetVcard()))
		}
	case pollCreation(msg) != nil:
		pc := pollCreation(msg)
		m.Type, m.Text = model.TypePoll, pc.GetName()
		poll := &model.Poll{Question: pc.GetName(), SelectableCount: pc.GetSelectableOptionsCount()}
		for _, o := range pc.GetOptions() {
			poll.Options = append(poll.Options, o.GetOptionName())
		}
		m.Poll = poll
	case msg.PollUpdateMessage != nil:
		m.Type = model.TypePollVote
		pu := msg.GetPollUpdateMessage()
		m.TargetID = pu.GetPollCreationMessageKey().GetID()
		m.PollVote = &model.PollVote{PollID: m.TargetID, SelectedOptions: []string{}}
		p.decryptVote(ctx, evt, m)
	case msg.ReactionMessage != nil:
		rm := msg.GetReactionMessage()
		m.Type = model.TypeReaction
		m.TargetID = rm.GetKey().GetID()
		m.Text = rm.GetText()
		m.Reaction = &model.Reaction{TargetID: m.TargetID, Emoji: rm.GetText(), TargetSender: p.keySender(ctx, rm.GetKey().GetParticipant(), rm.GetKey().GetFromMe())}
	case msg.EncReactionMessage != nil:
		dec, err := p.m.Client().DecryptReaction(ctx, evt)
		if err != nil {
			p.log.Debug().Err(err).Str("id", m.ID).Msg("Decrypting reaction failed")
			return errSkip
		}
		m.Type = model.TypeReaction
		m.TargetID = msg.GetEncReactionMessage().GetTargetMessageKey().GetID()
		m.Text = dec.GetText()
		m.Reaction = &model.Reaction{TargetID: m.TargetID, Emoji: dec.GetText()}
	case msg.ProtocolMessage != nil:
		return p.fillProtocol(ctx, evt, m)
	case msg.ButtonsResponseMessage != nil:
		br := msg.GetButtonsResponseMessage()
		m.Type, m.Text = model.TypeButtonReply, br.GetSelectedDisplayText()
		m.ButtonReply = &model.ButtonReply{Kind: "button", ID: br.GetSelectedButtonID(), Title: br.GetSelectedDisplayText()}
	case msg.ListResponseMessage != nil:
		lr := msg.GetListResponseMessage()
		m.Type, m.Text = model.TypeButtonReply, lr.GetTitle()
		m.ButtonReply = &model.ButtonReply{Kind: "list", ID: lr.GetSingleSelectReply().GetSelectedRowID(), Title: lr.GetTitle(), Description: lr.GetDescription()}
	case msg.TemplateButtonReplyMessage != nil:
		tr := msg.GetTemplateButtonReplyMessage()
		m.Type, m.Text = model.TypeButtonReply, tr.GetSelectedDisplayText()
		m.ButtonReply = &model.ButtonReply{Kind: "template", ID: tr.GetSelectedID(), Title: tr.GetSelectedDisplayText()}
	case msg.InteractiveResponseMessage != nil:
		ir := msg.GetInteractiveResponseMessage()
		m.Type, m.Text = model.TypeButtonReply, ir.GetBody().GetText()
		m.ButtonReply = &model.ButtonReply{Kind: "interactive", Title: ir.GetBody().GetText(), Description: ir.GetNativeFlowResponseMessage().GetParamsJSON()}
	case msg.EventMessage != nil:
		em := msg.GetEventMessage()
		m.Type, m.Text = model.TypeEvent, em.GetName()
		ev := &model.CalendarEvent{Name: em.GetName(), Description: em.GetDescription(), JoinLink: em.GetJoinLink(), Canceled: em.GetIsCanceled()}
		if t := em.GetStartTime(); t > 0 {
			st := time.Unix(t, 0)
			ev.StartTime = &st
		}
		if t := em.GetEndTime(); t > 0 {
			et := time.Unix(t, 0)
			ev.EndTime = &et
		}
		if loc := em.GetLocation(); loc != nil {
			ev.Location = &model.Location{Latitude: loc.GetDegreesLatitude(), Longitude: loc.GetDegreesLongitude(), Name: loc.GetName(), Address: loc.GetAddress()}
		}
		m.Event = ev
	case msg.GroupInviteMessage != nil:
		gi := msg.GetGroupInviteMessage()
		m.Type, m.Subtype = model.TypeText, "group_invite"
		m.Text = strings.TrimSpace(gi.GetGroupName() + "\n" + gi.GetCaption())
	default:
		field := firstSetField(msg)
		if field == "" || noiseFields[field] {
			return errSkip
		}
		m.Type, m.Subtype = model.TypeUnknown, field
	}
	return nil
}

// noiseFields are message payloads that never surface as chat messages.
var noiseFields = map[string]bool{
	"keepInChatMessage":           true,
	"pinInChatMessage":            true,
	"secretEncryptedMessage":      true,
	"stickerSyncRmrMessage":       true,
	"placeholderMessage":          true,
	"messageHistoryBundle":        true,
	"messageHistoryNotice":        true,
	"encCommentMessage":           true,
	"groupRootKeyShare":           true,
	"rootSecretDistributeMessage": true,
	"deviceSentMessage":           true,
}

func (p *Processor) fillProtocol(ctx context.Context, evt *events.Message, m *model.Message) error {
	pm := evt.Message.GetProtocolMessage()
	switch pm.GetType() {
	case waE2E.ProtocolMessage_REVOKE:
		m.Type = model.TypeRevoke
		m.TargetID = pm.GetKey().GetID()
		m.Revoke = &model.Revoke{
			TargetID:     m.TargetID,
			TargetSender: p.keySender(ctx, pm.GetKey().GetParticipant(), pm.GetKey().GetFromMe()),
			ByAdmin:      evt.Info.Edit == types.EditAttributeAdminRevoke,
		}
	case waE2E.ProtocolMessage_MESSAGE_EDIT:
		m.Type = model.TypeEdit
		m.TargetID = pm.GetKey().GetID()
		newText := textOf(pm.GetEditedMessage())
		m.Text = newText
		m.Edit = &model.Edit{TargetID: m.TargetID, NewText: newText}
	case waE2E.ProtocolMessage_EPHEMERAL_SETTING:
		m.Type = model.TypeEphemeral
		m.Ephemeral = &model.Ephemeral{Seconds: pm.GetEphemeralExpiration()}
	default:
		return errSkip
	}
	return nil
}

func (p *Processor) fillContext(ctx context.Context, ci *waE2E.ContextInfo, m *model.Message) {
	r := p.resolver()
	if ci.GetStanzaID() != "" {
		q := &model.Quoted{ID: ci.GetStanzaID()}
		if part := ci.GetParticipant(); part != "" {
			if j, err := types.ParseJID(part); err == nil {
				q.Sender = r.PN(ctx, j).String()
			}
		}
		if remote := ci.GetRemoteJID(); remote != "" && remote != m.Chat {
			q.Chat = remote
		}
		if qm := ci.GetQuotedMessage(); qm != nil {
			q.Type, q.Text = summarize(qm)
		}
		m.Quoted = q
	}
	for _, mj := range ci.GetMentionedJID() {
		if j, err := types.ParseJID(mj); err == nil {
			m.Mentions = append(m.Mentions, r.PN(ctx, j).String())
		}
	}
	m.IsForwarded = ci.GetIsForwarded()
	if ci.GetExpiration() > 0 {
		m.IsEphemeral = true
		m.ExpirationSecs = ci.GetExpiration()
	}
}

// keySender resolves the participant of a MessageKey to a canonical JID.
func (p *Processor) keySender(ctx context.Context, participant string, fromMe bool) string {
	if fromMe {
		return p.m.OwnJID().String()
	}
	if participant == "" {
		return ""
	}
	j, err := types.ParseJID(participant)
	if err != nil {
		return participant
	}
	return p.resolver().PN(ctx, j).String()
}

func pollCreation(msg *waE2E.Message) *waE2E.PollCreationMessage {
	for _, pc := range []*waE2E.PollCreationMessage{
		msg.GetPollCreationMessage(), msg.GetPollCreationMessageV2(), msg.GetPollCreationMessageV3(),
		msg.GetPollCreationMessageV5(), msg.GetPollCreationMessageV6(),
		msg.GetPollCreationMessageV4().GetMessage().GetPollCreationMessage(),
	} {
		if pc != nil {
			return pc
		}
	}
	return nil
}

// firstSetField returns the proto name of the first populated top-level
// field other than the key-distribution / context wrappers that accompany
// real content.
func firstSetField(msg *waE2E.Message) string {
	name := ""
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		switch n := string(fd.Name()); n {
		case "senderKeyDistributionMessage", "messageContextInfo", "fastRatchetKeySenderKeyDistributionMessage":
			return true
		default:
			name = n
			return false
		}
	})
	return name
}

// contextInfoOf finds the ContextInfo of whichever sub-message is set.
func contextInfoOf(msg *waE2E.Message) *waE2E.ContextInfo {
	var ci *waE2E.ContextInfo
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind || fd.IsList() || fd.IsMap() {
			return true
		}
		sub := v.Message()
		cfd := sub.Descriptor().Fields().ByName("contextInfo")
		if cfd == nil || !sub.Has(cfd) {
			return true
		}
		if c, ok := sub.Get(cfd).Message().Interface().(*waE2E.ContextInfo); ok {
			ci = c
			return false
		}
		return true
	})
	return ci
}

// setContextInfo sets ContextInfo on whichever sub-message is set. Returns
// false if the message type has no ContextInfo field.
func setContextInfo(msg *waE2E.Message, ci *waE2E.ContextInfo) bool {
	done := false
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind || fd.IsList() || fd.IsMap() {
			return true
		}
		sub := v.Message()
		cfd := sub.Descriptor().Fields().ByName("contextInfo")
		if cfd == nil {
			return true
		}
		sub.Set(cfd, protoreflect.ValueOfMessage(ci.ProtoReflect()))
		done = true
		return false
	})
	return done
}

// textOf extracts the text/caption of a message for previews and edits.
func textOf(msg *waE2E.Message) string {
	if msg == nil {
		return ""
	}
	switch {
	case msg.Conversation != nil:
		return msg.GetConversation()
	case msg.ExtendedTextMessage != nil:
		return msg.GetExtendedTextMessage().GetText()
	case msg.ImageMessage != nil:
		return msg.GetImageMessage().GetCaption()
	case msg.VideoMessage != nil:
		return msg.GetVideoMessage().GetCaption()
	case msg.DocumentMessage != nil:
		return msg.GetDocumentMessage().GetCaption()
	case msg.DocumentWithCaptionMessage != nil:
		return textOf(msg.GetDocumentWithCaptionMessage().GetMessage())
	case pollCreation(msg) != nil:
		return pollCreation(msg).GetName()
	}
	return ""
}

// summarize returns a (type, preview text) pair for quoted messages.
func summarize(msg *waE2E.Message) (string, string) {
	switch {
	case msg.Conversation != nil || msg.ExtendedTextMessage != nil:
		return model.TypeText, textOf(msg)
	case msg.ImageMessage != nil:
		return model.TypeImage, textOf(msg)
	case msg.VideoMessage != nil || msg.PtvMessage != nil:
		return model.TypeVideo, textOf(msg)
	case msg.AudioMessage != nil:
		if msg.GetAudioMessage().GetPTT() {
			return model.TypeVoice, ""
		}
		return model.TypeAudio, ""
	case msg.DocumentMessage != nil || msg.DocumentWithCaptionMessage != nil:
		name := msg.GetDocumentMessage().GetFileName()
		if t := textOf(msg); t != "" {
			return model.TypeDocument, t
		}
		return model.TypeDocument, name
	case msg.StickerMessage != nil:
		return model.TypeSticker, ""
	case msg.LocationMessage != nil || msg.LiveLocationMessage != nil:
		return model.TypeLocation, msg.GetLocationMessage().GetName()
	case msg.ContactMessage != nil || msg.ContactsArrayMessage != nil:
		return model.TypeContact, msg.GetContactMessage().GetDisplayName()
	case pollCreation(msg) != nil:
		return model.TypePoll, pollCreation(msg).GetName()
	}
	return model.TypeUnknown, ""
}

// preview is the short text shown in chat lists.
func preview(m *model.Message) string {
	const max = 120
	t := m.Text
	if t == "" {
		switch m.Type {
		case model.TypeImage:
			t = "📷 Photo"
		case model.TypeVideo:
			t = "🎥 Video"
		case model.TypeVoice:
			t = "🎤 Voice message"
		case model.TypeAudio:
			t = "🎵 Audio"
		case model.TypeDocument:
			t = "📄 " + m.Media.FileName
		case model.TypeSticker:
			t = "Sticker"
		case model.TypeLocation, model.TypeLiveLoc:
			t = "📍 Location"
		case model.TypeContact:
			t = "👤 Contact"
		}
	}
	if r := []rune(t); len(r) > max {
		t = string(r[:max]) + "…"
	}
	return t
}

// vcardContact extracts a display name and phone numbers from a vCard.
func vcardContact(name, vcard string) model.Contact {
	c := model.Contact{Name: name, VCard: vcard}
	for _, line := range strings.Split(strings.ReplaceAll(vcard, "\r\n", "\n"), "\n") {
		upper := strings.ToUpper(line)
		if !strings.HasPrefix(upper, "TEL") && !strings.Contains(upper, ".TEL") {
			continue
		}
		if i := strings.LastIndex(line, ":"); i >= 0 {
			if num := strings.TrimSpace(line[i+1:]); num != "" {
				c.Phones = append(c.Phones, num)
			}
		}
	}
	return c
}

func marshalRaw(msg *waE2E.Message) []byte {
	if msg == nil {
		return nil
	}
	b, err := proto.Marshal(msg)
	if err != nil {
		return nil
	}
	return b
}

func b64(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(b)
}
