package wa

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"whatsapp-automation/internal/config"
	evbus "whatsapp-automation/internal/events"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

var (
	ErrNotOnWhatsApp   = errors.New("this phone number is not registered on WhatsApp")
	ErrMessageNotFound = errors.New("message not found in the local store (it may be older than the retention window); pass chat/sender explicitly")
)

// ValidationError is a caller mistake (maps to HTTP 400).
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

// Sender builds and sends outgoing messages.
type Sender struct {
	m       *Manager
	p       *Processor
	media   *MediaService
	store   *store.Store
	hub     *evbus.Hub
	cfg     *config.Config
	log     zerolog.Logger
	limiter *rate.Limiter
	httpc   *http.Client

	numMu    sync.Mutex
	numCache map[string]numberEntry
}

type numberEntry struct {
	jid types.JID
	ok  bool
	exp time.Time
}

func NewSender(m *Manager, p *Processor, media *MediaService, st *store.Store, hub *evbus.Hub, cfg *config.Config, log zerolog.Logger) *Sender {
	limit := rate.Inf
	if cfg.SendRatePerMinute > 0 {
		limit = rate.Limit(float64(cfg.SendRatePerMinute) / 60.0)
	}
	burst := cfg.SendBurst
	if burst < 1 {
		burst = 1
	}
	return &Sender{
		m: m, p: p, media: media, store: st, hub: hub, cfg: cfg, log: log,
		limiter:  rate.NewLimiter(limit, burst),
		httpc:    &http.Client{Timeout: 8 * time.Second},
		numCache: map[string]numberEntry{},
	}
}

// Options common to every outgoing message.
type Options struct {
	To             string   `json:"to"`
	ReplyTo        string   `json:"reply_to,omitempty"`
	ReplyToSender  string   `json:"reply_to_sender,omitempty"`
	Mentions       []string `json:"mentions,omitempty"`
	MentionAll     bool     `json:"mention_all,omitempty"`
	SimulateTyping bool     `json:"simulate_typing,omitempty"`
	Forwarded      bool     `json:"forwarded,omitempty"`
}

type Result struct {
	Message  *model.Message `json:"message"`
	Warnings []string       `json:"warnings,omitempty"`
}

// ResolveRecipient turns user input into a JID. Phone numbers are checked
// against WhatsApp (cached), which also yields the canonical JID.
func (s *Sender) ResolveRecipient(ctx context.Context, input string) (types.JID, error) {
	in := strings.TrimSpace(input)
	switch strings.ToLower(in) {
	case "":
		return types.EmptyJID, invalid("'to' is required")
	case "status", "status@broadcast":
		return types.StatusBroadcastJID, nil
	case "me", "self":
		own := s.m.OwnJID()
		if own.IsEmpty() {
			return types.EmptyJID, ErrNotLoggedIn
		}
		return own, nil
	}
	jid, err := ParseJID(in)
	if err != nil {
		return types.EmptyJID, invalid("invalid recipient: %v", err)
	}
	if jid.Server == types.DefaultUserServer {
		return s.checkNumber(ctx, jid)
	}
	return jid, nil
}

func (s *Sender) checkNumber(ctx context.Context, jid types.JID) (types.JID, error) {
	if jid.User == s.m.OwnJID().User {
		return jid, nil
	}
	s.numMu.Lock()
	e, ok := s.numCache[jid.User]
	s.numMu.Unlock()
	if ok && time.Now().Before(e.exp) {
		if !e.ok {
			return types.EmptyJID, ErrNotOnWhatsApp
		}
		return e.jid, nil
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return types.EmptyJID, err
	}
	resp, err := cli.IsOnWhatsApp(ctx, []string{"+" + jid.User})
	if err != nil {
		return types.EmptyJID, fmt.Errorf("checking number on WhatsApp: %w", err)
	}
	entry := numberEntry{exp: time.Now().Add(s.cfg.NumberCheckCache)}
	if len(resp) > 0 && resp[0].IsIn {
		// JID is usually the LID nowadays; keep the phone-number JID as the
		// canonical recipient (whatsmeow maps it to the LID when sending).
		entry.ok, entry.jid = true, resp[0].JID.ToNonAD()
		if resp[0].PhoneNumber.Server == types.DefaultUserServer {
			entry.jid = resp[0].PhoneNumber.ToNonAD()
		}
	}
	s.numMu.Lock()
	s.numCache[jid.User] = entry
	s.numMu.Unlock()
	if !entry.ok {
		return types.EmptyJID, ErrNotOnWhatsApp
	}
	return entry.jid, nil
}

// CheckNumbers reports which phone numbers are on WhatsApp.
func (s *Sender) CheckNumbers(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	query := make([]string, 0, len(phones))
	for _, ph := range phones {
		d := onlyDigits(ph)
		if len(d) < 7 {
			return nil, invalid("%q is not a valid phone number", ph)
		}
		query = append(query, "+"+d)
	}
	return cli.IsOnWhatsApp(ctx, query)
}

// ---------------------------------------------------------------------------
// Message types

func (s *Sender) SendText(ctx context.Context, o Options, text string, linkPreview bool) (*Result, error) {
	if strings.TrimSpace(text) == "" {
		return nil, invalid("text is required")
	}
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	res := &Result{}
	ext := &waE2E.ExtendedTextMessage{Text: proto.String(text)}
	if linkPreview && to != types.StatusBroadcastJID {
		if warn := s.addLinkPreview(ctx, ext); warn != "" {
			res.Warnings = append(res.Warnings, warn)
		}
	}
	msg := &waE2E.Message{ExtendedTextMessage: ext}
	return s.finish(ctx, to, msg, o, res, "text", len(text))
}

// StatusText posts a text status (story).
func (s *Sender) StatusText(ctx context.Context, text string, background uint32, font int32) (*Result, error) {
	if strings.TrimSpace(text) == "" {
		return nil, invalid("text is required")
	}
	if background == 0 {
		background = 0xFF1E6E4F
	}
	msg := &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:           proto.String(text),
		BackgroundArgb: proto.Uint32(background),
		TextArgb:       proto.Uint32(0xFFFFFFFF),
		Font:           waE2E.ExtendedTextMessage_FontType(font).Enum(),
	}}
	return s.finish(ctx, types.StatusBroadcastJID, msg, Options{To: "status"}, &Result{}, "text", 0)
}

// MediaOptions are the per-type knobs for media messages.
type MediaOptions struct {
	Caption  string
	FileName string
	ViewOnce bool
	GIF      bool // video: play as looping GIF
	Voice    bool // audio: send as push-to-talk voice note
}

// SendMedia sends image/video/audio/document/sticker. kind "auto" picks the
// type from the MIME type.
func (s *Sender) SendMedia(ctx context.Context, o Options, kind string, in *MediaInput, mo MediaOptions) (*Result, error) {
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	if _, err := s.m.ReadyClient(); err != nil {
		return nil, err
	}
	p, err := s.media.Loader().Load(ctx, in)
	if err != nil {
		return nil, invalid("%v", err)
	}
	if mo.FileName != "" {
		p.FileName = mo.FileName
	}
	if kind == "auto" {
		kind = kindForMime(p.MimeType)
	}
	if kind == "voice" {
		kind, mo.Voice = "audio", true
	}
	var mediaType whatsmeow.MediaType
	switch kind {
	case "image":
		if p.MimeType == "image/gif" {
			// Animated GIFs only animate when sent as GIF-playback videos.
			kind, mo.GIF = "video", true
			mediaType = whatsmeow.MediaVideo
			err = s.media.PrepareVideo(ctx, p, true)
		} else {
			mediaType = whatsmeow.MediaImage
			err = s.media.PrepareImage(p)
		}
	case "video":
		mediaType = whatsmeow.MediaVideo
		err = s.media.PrepareVideo(ctx, p, mo.GIF)
	case "audio":
		mediaType = whatsmeow.MediaAudio
		err = s.media.PrepareAudio(ctx, p, mo.Voice)
	case "sticker":
		mediaType = whatsmeow.MediaImage
		err = s.media.PrepareSticker(ctx, p)
	case "document":
		mediaType = whatsmeow.MediaDocument
		if p.FileName == "" {
			p.FileName = "file" + extensionFor(p.MimeType, "")
		}
	default:
		return nil, invalid("unsupported media kind %q", kind)
	}
	if err != nil {
		return nil, invalid("%v", err)
	}

	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	var up whatsmeow.UploadResponse
	extra := whatsmeow.SendRequestExtra{}
	if to.Server == types.NewsletterServer {
		up, err = cli.UploadNewsletter(ctx, p.Data, mediaType)
		extra.MediaHandle = up.Handle
	} else {
		up, err = cli.Upload(ctx, p.Data, mediaType)
	}
	if err != nil {
		return nil, fmt.Errorf("uploading media: %w", err)
	}
	msg := buildMediaMessage(kind, p, up, mo)
	res := &Result{Warnings: p.Warnings}
	if mo.ViewOnce {
		if kind != "image" && kind != "video" && !(kind == "audio" && mo.Voice) {
			return nil, invalid("view_once is only supported for images, videos and voice notes")
		}
		msg = &waE2E.Message{ViewOnceMessage: &waE2E.FutureProofMessage{Message: msg}}
	}
	typing := "text"
	if mo.Voice {
		typing = "voice"
	}
	return s.finishExtra(ctx, to, msg, o, res, typing, 0, extra)
}

func kindForMime(mt string) string {
	switch {
	case mt == "image/webp":
		return "sticker"
	case strings.HasPrefix(mt, "image/"):
		return "image"
	case strings.HasPrefix(mt, "video/"):
		return "video"
	case strings.HasPrefix(mt, "audio/"):
		return "audio"
	}
	return "document"
}

func buildMediaMessage(kind string, p *Prepared, up whatsmeow.UploadResponse, mo MediaOptions) *waE2E.Message {
	common := func() (*string, *string, []byte, []byte, []byte, *uint64) {
		return proto.String(up.URL), proto.String(up.DirectPath), up.MediaKey, up.FileEncSHA256, up.FileSHA256, proto.Uint64(up.FileLength)
	}
	url, dp, key, encSHA, sha, length := common()
	var caption *string
	if mo.Caption != "" {
		caption = proto.String(mo.Caption)
	}
	switch kind {
	case "image":
		return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			URL: url, DirectPath: dp, MediaKey: key, FileEncSHA256: encSHA, FileSHA256: sha, FileLength: length,
			Mimetype: proto.String(p.MimeType), Caption: caption, Width: nz(p.Width), Height: nz(p.Height),
			JPEGThumbnail: p.Thumbnail, ViewOnce: boolPtr(mo.ViewOnce),
		}}
	case "video":
		return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
			URL: url, DirectPath: dp, MediaKey: key, FileEncSHA256: encSHA, FileSHA256: sha, FileLength: length,
			Mimetype: proto.String(p.MimeType), Caption: caption, Width: nz(p.Width), Height: nz(p.Height),
			Seconds: nz(p.Seconds), JPEGThumbnail: p.Thumbnail, GifPlayback: boolPtr(mo.GIF), ViewOnce: boolPtr(mo.ViewOnce),
		}}
	case "audio":
		return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
			URL: url, DirectPath: dp, MediaKey: key, FileEncSHA256: encSHA, FileSHA256: sha, FileLength: length,
			Mimetype: proto.String(p.MimeType), Seconds: nz(p.Seconds), PTT: proto.Bool(mo.Voice),
			Waveform: p.Waveform, ViewOnce: boolPtr(mo.ViewOnce),
		}}
	case "sticker":
		return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{
			URL: url, DirectPath: dp, MediaKey: key, FileEncSHA256: encSHA, FileSHA256: sha, FileLength: length,
			Mimetype: proto.String(p.MimeType), Width: nz(p.Width), Height: nz(p.Height), IsAnimated: proto.Bool(p.Animated),
		}}
	default:
		doc := &waE2E.DocumentMessage{
			URL: url, DirectPath: dp, MediaKey: key, FileEncSHA256: encSHA, FileSHA256: sha, FileLength: length,
			Mimetype: proto.String(p.MimeType), FileName: proto.String(p.FileName), Title: proto.String(p.FileName), Caption: caption,
		}
		if caption != nil {
			// Clients only render document captions inside this wrapper.
			return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{DocumentMessage: doc}}}
		}
		return &waE2E.Message{DocumentMessage: doc}
	}
}

type LocationInput struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
	Name      string   `json:"name,omitempty"`
	Address   string   `json:"address,omitempty"`
	URL       string   `json:"url,omitempty"`
}

func (s *Sender) SendLocation(ctx context.Context, o Options, l LocationInput) (*Result, error) {
	if l.Latitude == nil || l.Longitude == nil {
		return nil, invalid("latitude and longitude are required")
	}
	if *l.Latitude < -90 || *l.Latitude > 90 || *l.Longitude < -180 || *l.Longitude > 180 {
		return nil, invalid("latitude must be within [-90, 90] and longitude within [-180, 180]")
	}
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	msg := &waE2E.Message{LocationMessage: &waE2E.LocationMessage{
		DegreesLatitude: l.Latitude, DegreesLongitude: l.Longitude,
		Name: strPtr(l.Name), Address: strPtr(l.Address), URL: strPtr(l.URL),
	}}
	return s.finish(ctx, to, msg, o, &Result{}, "text", 0)
}

type ContactInput struct {
	Name         string   `json:"name"`
	Phone        string   `json:"phone,omitempty"`
	Phones       []string `json:"phones,omitempty"`
	Organization string   `json:"organization,omitempty"`
	Email        string   `json:"email,omitempty"`
	VCard        string   `json:"vcard,omitempty"`
}

func (s *Sender) SendContacts(ctx context.Context, o Options, contacts []ContactInput) (*Result, error) {
	if len(contacts) == 0 {
		return nil, invalid("at least one contact is required")
	}
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	var cards []*waE2E.ContactMessage
	for i, c := range contacts {
		vcard := c.VCard
		if vcard == "" {
			phones := c.Phones
			if c.Phone != "" {
				phones = append([]string{c.Phone}, phones...)
			}
			if c.Name == "" || len(phones) == 0 {
				return nil, invalid("contacts[%d]: name and phone are required (or pass a raw vcard)", i)
			}
			vcard = buildVCard(c.Name, c.Organization, c.Email, phones)
		}
		name := c.Name
		if name == "" {
			name = vcardContact("", vcard).Name
		}
		cards = append(cards, &waE2E.ContactMessage{DisplayName: proto.String(name), Vcard: proto.String(vcard)})
	}
	msg := &waE2E.Message{ContactMessage: cards[0]}
	if len(cards) > 1 {
		msg = &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{
			DisplayName: proto.String(fmt.Sprintf("%d contacts", len(cards))), Contacts: cards,
		}}
	}
	return s.finish(ctx, to, msg, o, &Result{}, "text", 0)
}

func buildVCard(name, org, email string, phones []string) string {
	esc := strings.NewReplacer(`\`, `\\`, ";", `\;`, ",", `\,`, "\n", `\n`)
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\nVERSION:3.0\n")
	fmt.Fprintf(&b, "N:;%s;;;\nFN:%s\n", esc.Replace(name), esc.Replace(name))
	if org != "" {
		fmt.Fprintf(&b, "ORG:%s;\n", esc.Replace(org))
	}
	if email != "" {
		fmt.Fprintf(&b, "EMAIL;type=INTERNET:%s\n", esc.Replace(email))
	}
	for _, ph := range phones {
		digits := onlyDigits(ph)
		display := strings.TrimSpace(ph)
		if !strings.HasPrefix(display, "+") {
			display = "+" + digits
		}
		fmt.Fprintf(&b, "TEL;type=CELL;type=VOICE;waid=%s:%s\n", digits, display)
	}
	b.WriteString("END:VCARD")
	return b.String()
}

func (s *Sender) SendPoll(ctx context.Context, o Options, question string, options []string, multiple bool) (*Result, error) {
	question = strings.TrimSpace(question)
	if question == "" {
		return nil, invalid("question is required")
	}
	if len(options) < 2 || len(options) > 12 {
		return nil, invalid("polls need between 2 and 12 options")
	}
	seen := map[string]bool{}
	for i, opt := range options {
		opt = strings.TrimSpace(opt)
		if opt == "" {
			return nil, invalid("options[%d] is empty", i)
		}
		if seen[opt] {
			return nil, invalid("duplicate poll option %q", opt)
		}
		seen[opt] = true
		options[i] = opt
	}
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	selectable := 1
	if multiple {
		selectable = 0
	}
	return s.finish(ctx, to, cli.BuildPollCreation(question, options, selectable), o, &Result{}, "text", 0)
}

// ---------------------------------------------------------------------------
// Operations on existing messages

// MessageRef identifies a message; Chat/Sender are only needed when the
// message isn't in the local store.
type MessageRef struct {
	ID     string `json:"-"`
	Chat   string `json:"chat,omitempty"`
	Sender string `json:"sender,omitempty"`
}

type target struct {
	chat   types.JID
	sender types.JID // canonical; own JID for our messages
	fromMe bool
	stored *model.Message
}

func (s *Sender) resolveTarget(ctx context.Context, ref MessageRef) (*target, error) {
	chatHint := ""
	if ref.Chat != "" {
		cj, err := ParseJID(ref.Chat)
		if err != nil {
			return nil, invalid("invalid chat: %v", err)
		}
		chatHint = s.store.ResolveChatJID(ctx, cj.String())
	}
	if m, err := s.store.GetMessage(ctx, ref.ID, chatHint); err == nil {
		chat, _ := types.ParseJID(m.Chat)
		sender, _ := types.ParseJID(m.Sender)
		return &target{chat: chat, sender: sender, fromMe: m.FromMe, stored: m}, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	if ref.Chat == "" {
		return nil, ErrMessageNotFound
	}
	chat, err := ParseJID(ref.Chat)
	if err != nil {
		return nil, invalid("invalid chat: %v", err)
	}
	t := &target{chat: chat}
	switch strings.ToLower(ref.Sender) {
	case "", "me", "self":
		if ref.Sender == "" && chat.Server == types.GroupServer {
			return nil, invalid("sender is required for group messages that aren't in the local store (use \"me\" for your own)")
		}
		if ref.Sender == "" {
			// DM without sender: assume the other party's message.
			t.sender = chat
		} else {
			t.sender, t.fromMe = s.m.OwnJID(), true
		}
	default:
		sj, err := ParseJID(ref.Sender)
		if err != nil {
			return nil, invalid("invalid sender: %v", err)
		}
		t.sender = sj
		t.fromMe = sj.User == s.m.OwnJID().User
	}
	return t, nil
}

// wireSender returns the sender JID as WhatsApp expects it in message keys:
// the LID for LID-addressed groups, otherwise the phone-number JID.
func (s *Sender) wireSender(ctx context.Context, t *target) types.JID {
	if t.fromMe {
		return s.m.OwnJID()
	}
	if t.chat.Server == types.GroupServer && s.groupUsesLID(ctx, t.chat) {
		if t.stored != nil && t.stored.SenderLID != "" {
			if j, err := types.ParseJID(t.stored.SenderLID); err == nil {
				return j
			}
		}
		if lid := s.p.resolver().LID(ctx, t.sender); !lid.IsEmpty() {
			return lid
		}
	}
	return t.sender
}

func (s *Sender) groupUsesLID(ctx context.Context, group types.JID) bool {
	g, err := s.p.GroupInfo(ctx, group, time.Hour)
	return err == nil && g.AddressingMode == types.AddressingModeLID
}

// ActionResult is returned by operations on existing messages.
type ActionResult struct {
	// WhatsApp ID of the reaction/edit/deletion/vote message that was sent.
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	// Log ID of the resulting event (reaction.changed, message.edited, ...).
	EventID int64 `json:"event_id,omitempty"`
	// Current state of the target message, when it is in the message store.
	Message *model.Message `json:"message,omitempty"`
}

// recordChange applies a change we just sent to state and the event log.
func (s *Sender) recordChange(ctx context.Context, kind string, c Change, resp whatsmeow.SendResponse) (*ActionResult, error) {
	// The change is out; record it even if the HTTP client has gone away.
	ctx = context.WithoutCancel(ctx)
	res := &ActionResult{ID: resp.ID, Timestamp: resp.Timestamp}
	c.WAID, c.At, c.Actor, c.FromMe = resp.ID, resp.Timestamp, s.m.OwnJID().String(), true
	seq, err := s.p.RecordChange(ctx, kind, c)
	if err != nil {
		s.log.Warn().Err(err).Str("id", resp.ID).Msg("Change sent but recording it failed")
		return res, nil
	}
	res.EventID = seq
	if m, err := s.store.GetMessage(ctx, c.TargetID, c.Chat); err == nil {
		res.Message = m
	}
	return res, nil
}

func (t *target) senderString() string {
	if t.sender.IsEmpty() {
		return ""
	}
	return t.sender.String()
}

func (s *Sender) React(ctx context.Context, ref MessageRef, emoji string) (*ActionResult, error) {
	t, err := s.resolveTarget(ctx, ref)
	if err != nil {
		return nil, err
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	msg := cli.BuildReaction(t.chat, s.wireSender(ctx, t), ref.ID, emoji)
	resp, err := s.send(ctx, t.chat, msg, Options{}, "", 0, whatsmeow.SendRequestExtra{})
	if err != nil {
		return nil, err
	}
	return s.recordChange(ctx, model.TypeReaction, Change{Chat: t.chat.String(), TargetID: ref.ID, TargetSender: t.senderString(), Emoji: emoji}, resp)
}

const editWindow = 15 * time.Minute

func (s *Sender) Edit(ctx context.Context, ref MessageRef, text string) (*ActionResult, error) {
	if strings.TrimSpace(text) == "" {
		return nil, invalid("text is required")
	}
	t, err := s.resolveTarget(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !t.fromMe {
		return nil, invalid("only your own messages can be edited")
	}
	newContent := &waE2E.Message{Conversation: proto.String(text)}
	if t.stored != nil {
		if time.Since(t.stored.Timestamp) > editWindow {
			return nil, invalid("WhatsApp only allows editing messages within %s of sending", editWindow)
		}
		switch t.stored.Type {
		case model.TypeText:
		case model.TypeImage, model.TypeVideo, model.TypeDocument:
			nc, err := s.captionEdit(ctx, t.stored, text)
			if err != nil {
				return nil, err
			}
			newContent = nc
		default:
			return nil, invalid("messages of type %s can't be edited", t.stored.Type)
		}
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	resp, err := s.send(ctx, t.chat, cli.BuildEdit(t.chat, ref.ID, newContent), Options{}, "", 0, whatsmeow.SendRequestExtra{})
	if err != nil {
		return nil, err
	}
	return s.recordChange(ctx, model.TypeEdit, Change{Chat: t.chat.String(), TargetID: ref.ID, NewText: text}, resp)
}

// captionEdit builds the replacement content for a media caption edit: the
// original media message with the new caption.
func (s *Sender) captionEdit(ctx context.Context, m *model.Message, caption string) (*waE2E.Message, error) {
	raw, err := s.store.GetRaw(ctx, m.Seq)
	if err != nil || len(raw) == 0 {
		return nil, invalid("original media message content is not available for a caption edit")
	}
	var orig waE2E.Message
	if err := proto.Unmarshal(raw, &orig); err != nil {
		return nil, err
	}
	switch {
	case orig.ImageMessage != nil:
		orig.ImageMessage.Caption = proto.String(caption)
	case orig.VideoMessage != nil:
		orig.VideoMessage.Caption = proto.String(caption)
	case orig.DocumentMessage != nil:
		orig.DocumentMessage.Caption = proto.String(caption)
	case orig.DocumentWithCaptionMessage.GetMessage().GetDocumentMessage() != nil:
		orig.DocumentWithCaptionMessage.Message.DocumentMessage.Caption = proto.String(caption)
	default:
		return nil, invalid("this message has no caption to edit")
	}
	return &orig, nil
}

// Revoke deletes a message for everyone (your own, or others' as group admin).
func (s *Sender) Revoke(ctx context.Context, ref MessageRef) (*ActionResult, error) {
	t, err := s.resolveTarget(ctx, ref)
	if err != nil {
		return nil, err
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	sender := types.EmptyJID
	if !t.fromMe {
		if t.chat.Server != types.GroupServer {
			return nil, invalid("you can only delete other people's messages for everyone in groups where you are admin")
		}
		sender = s.wireSender(ctx, t)
	}
	resp, err := s.send(ctx, t.chat, cli.BuildRevoke(t.chat, sender, ref.ID), Options{}, "", 0, whatsmeow.SendRequestExtra{})
	if err != nil {
		return nil, err
	}
	return s.recordChange(ctx, model.TypeRevoke, Change{Chat: t.chat.String(), TargetID: ref.ID, TargetSender: t.senderString(), ByAdmin: !t.fromMe}, resp)
}

// Forward re-sends a stored message to another chat with the forwarded flag.
func (s *Sender) Forward(ctx context.Context, ref MessageRef, o Options) (*Result, error) {
	t, err := s.resolveTarget(ctx, ref)
	if err != nil {
		return nil, err
	}
	if t.stored == nil {
		return nil, ErrMessageNotFound
	}
	if t.stored.IsViewOnce {
		return nil, invalid("view-once messages can't be forwarded")
	}
	if t.stored.Revoked || !model.ContentTypes[t.stored.Type] || t.stored.Type == model.TypeUnknown {
		return nil, invalid("messages of type %s can't be forwarded", t.stored.Type)
	}
	raw, err := s.store.GetRaw(ctx, t.stored.Seq)
	if err != nil || len(raw) == 0 {
		return nil, invalid("original message content is not available")
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return nil, err
	}
	msg.MessageContextInfo = nil
	if msg.Conversation != nil {
		msg.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: msg.Conversation}
		msg.Conversation = nil
	}
	score := uint32(1)
	if old := contextInfoOf(&msg); old != nil {
		score = old.GetForwardingScore() + 1
	}
	o.Forwarded = true
	to, err := s.ResolveRecipient(ctx, o.To)
	if err != nil {
		return nil, err
	}
	setContextInfo(&msg, &waE2E.ContextInfo{ForwardingScore: proto.Uint32(score)})
	return s.finish(ctx, to, &msg, o, &Result{}, "", 0)
}

// Vote casts (or with no options, withdraws) a vote in a stored poll.
func (s *Sender) Vote(ctx context.Context, ref MessageRef, options []string) (*ActionResult, error) {
	t, err := s.resolveTarget(ctx, ref)
	if err != nil {
		return nil, err
	}
	if t.stored == nil || t.stored.Type != model.TypePoll || t.stored.Poll == nil {
		poll, perr := s.store.GetPoll(ctx, ref.ID)
		if perr != nil {
			return nil, invalid("message %s is not a known poll", ref.ID)
		}
		if t.stored == nil {
			chat, _ := types.ParseJID(poll.Chat)
			sender, _ := types.ParseJID(poll.Sender)
			t = &target{chat: chat, sender: sender, fromMe: sender.User == s.m.OwnJID().User}
		}
		t.stored = &model.Message{Poll: &model.Poll{Options: poll.Options, SelectableCount: uint32(poll.Selectable)}}
	}
	valid := map[string]bool{}
	for _, opt := range t.stored.Poll.Options {
		valid[opt] = true
	}
	for _, opt := range options {
		if !valid[opt] {
			return nil, invalid("%q is not an option of this poll (options: %s)", opt, strings.Join(t.stored.Poll.Options, ", "))
		}
	}
	if sc := t.stored.Poll.SelectableCount; sc > 0 && uint32(len(options)) > sc {
		return nil, invalid("this poll allows at most %d selected option(s)", sc)
	}
	cli, err := s.m.ReadyClient()
	if err != nil {
		return nil, err
	}
	info := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: t.chat, Sender: s.wireSender(ctx, t), IsFromMe: t.fromMe, IsGroup: t.chat.Server == types.GroupServer},
		ID:            ref.ID,
	}
	msg, err := cli.BuildPollVote(ctx, info, options)
	if err != nil {
		return nil, fmt.Errorf("building poll vote: %w", err)
	}
	resp, err := s.send(ctx, t.chat, msg, Options{}, "", 0, whatsmeow.SendRequestExtra{})
	if err != nil {
		return nil, err
	}
	return s.recordChange(ctx, model.TypePollVote, Change{Chat: t.chat.String(), TargetID: ref.ID, Options: options}, resp)
}

// MarkRead sends read receipts for the given stored messages.
func (s *Sender) MarkRead(ctx context.Context, msgs []*model.Message) (int, error) {
	cli, err := s.m.ReadyClient()
	if err != nil {
		return 0, err
	}
	type key struct{ chat, sender types.JID }
	groups := map[key][]types.MessageID{}
	var latestTS time.Time
	for _, m := range msgs {
		// Read receipts only apply to visible content, not reactions, votes,
		// edits or system messages.
		if m.FromMe || strings.HasPrefix(m.ID, "sys_") || !model.ContentTypes[m.Type] {
			continue
		}
		chat, err1 := types.ParseJID(m.Chat)
		sender, err2 := types.ParseJID(m.Sender)
		if err1 != nil || err2 != nil {
			continue
		}
		t := &target{chat: chat, sender: sender, stored: m}
		wire := s.wireSender(ctx, t)
		if chat.Server == types.DefaultUserServer && m.Addressing == string(types.AddressingModeLID) {
			if lid := s.p.resolver().LID(ctx, chat); !lid.IsEmpty() {
				chat = lid
			}
		}
		k := key{chat, wire}
		groups[k] = append(groups[k], m.ID)
		if m.Timestamp.After(latestTS) {
			latestTS = m.Timestamp
		}
	}
	n := 0
	for k, ids := range groups {
		if err := cli.MarkRead(ctx, ids, time.Now(), k.chat, k.sender); err != nil {
			return n, fmt.Errorf("sending read receipt: %w", err)
		}
		n += len(ids)
	}
	return n, nil
}

// MarkChatRead marks every stored incoming message in a chat as read and
// syncs the read state to the account's other devices.
func (s *Sender) MarkChatRead(ctx context.Context, chat types.JID) (int, error) {
	msgs, err := s.store.IncomingSince(ctx, chat.String(), time.Now().Add(-s.store.Retention()))
	if err != nil {
		return 0, err
	}
	n, err := s.MarkRead(ctx, msgs)
	if err != nil {
		return n, err
	}
	if cli, err := s.m.ReadyClient(); err == nil {
		if last, err := s.store.LatestMessageIn(ctx, chat.String(), nil); err == nil {
			patch := appstate.BuildMarkChatAsRead(chat, true, last.Timestamp, s.messageKey(last))
			if err := cli.SendAppState(ctx, patch); err != nil {
				s.log.Debug().Err(err).Msg("Syncing read state to other devices failed")
			}
		}
	}
	_ = s.store.UpsertChat(ctx, store.ChatUpdate{JID: chat.String(), ResetUnread: true})
	return n, nil
}

func (s *Sender) messageKey(m *model.Message) *waCommon.MessageKey {
	key := &waCommon.MessageKey{RemoteJID: proto.String(m.Chat), FromMe: proto.Bool(m.FromMe), ID: proto.String(m.ID)}
	if !m.FromMe && strings.HasSuffix(m.Chat, "@"+types.GroupServer) {
		key.Participant = proto.String(m.Sender)
	}
	return key
}

// ChatPresence shows/hides the typing or recording indicator in a chat.
func (s *Sender) ChatPresence(ctx context.Context, chat types.JID, state string) error {
	cli, err := s.m.ReadyClient()
	if err != nil {
		return err
	}
	var cp types.ChatPresence
	media := types.ChatPresenceMediaText
	switch state {
	case "typing", "composing":
		cp = types.ChatPresenceComposing
	case "recording":
		cp, media = types.ChatPresenceComposing, types.ChatPresenceMediaAudio
	case "paused", "stop", "idle":
		cp = types.ChatPresencePaused
	default:
		return invalid("state must be typing, recording or paused")
	}
	return cli.SendChatPresence(ctx, s.presenceTarget(ctx, chat), cp, media)
}

func (s *Sender) presenceTarget(ctx context.Context, chat types.JID) types.JID {
	if chat.Server == types.DefaultUserServer {
		if lid := s.p.resolver().LID(ctx, chat); !lid.IsEmpty() {
			return lid
		}
	}
	return chat
}

// ---------------------------------------------------------------------------
// Core send path

func (s *Sender) finish(ctx context.Context, to types.JID, msg *waE2E.Message, o Options, res *Result, typing string, textLen int) (*Result, error) {
	return s.finishExtra(ctx, to, msg, o, res, typing, textLen, whatsmeow.SendRequestExtra{})
}

// finishExtra sends a content message and records it (message.sent).
func (s *Sender) finishExtra(ctx context.Context, to types.JID, msg *waE2E.Message, o Options, res *Result, typing string, textLen int, extra whatsmeow.SendRequestExtra) (*Result, error) {
	resp, err := s.send(ctx, to, msg, o, typing, textLen, extra)
	if err != nil {
		return nil, err
	}
	// The message is out; record it even if the HTTP client has gone away.
	m, err := s.recordSent(context.WithoutCancel(ctx), to, msg, resp)
	if err != nil {
		s.log.Warn().Err(err).Str("id", resp.ID).Msg("Message sent but recording it failed")
		m = &model.Message{ID: resp.ID, Chat: to.String(), Timestamp: resp.Timestamp, FromMe: true, Status: "sent", Source: model.SourceAPI}
	}
	res.Message = m
	return res, nil
}

// send adds reply/mention context, waits for the rate limiter, optionally
// shows a typing indicator, and sends.
func (s *Sender) send(ctx context.Context, to types.JID, msg *waE2E.Message, o Options, typing string, textLen int, extra whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	cli, err := s.m.ReadyClient()
	if err != nil {
		return whatsmeow.SendResponse{}, err
	}
	if err := s.applyContext(ctx, to, msg, o); err != nil {
		return whatsmeow.SendResponse{}, err
	}
	if err := s.limiter.Wait(ctx); err != nil {
		return whatsmeow.SendResponse{}, fmt.Errorf("waiting for send rate limit: %w", err)
	}
	if o.SimulateTyping && typing != "" && to.Server != types.NewsletterServer && to != types.StatusBroadcastJID {
		s.simulateTyping(ctx, cli, to, typing, textLen)
	}
	resp, err := cli.SendMessage(ctx, to, msg, extra)
	if err != nil {
		return resp, fmt.Errorf("sending message: %w", err)
	}
	return resp, nil
}

// recordSent stores a content message we just sent and appends message.sent.
func (s *Sender) recordSent(ctx context.Context, to types.JID, msg *waE2E.Message, resp whatsmeow.SendResponse) (*model.Message, error) {
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: to, Sender: s.m.OwnJID(), IsFromMe: true, IsGroup: to.Server == types.GroupServer},
			ID:            resp.ID,
			Timestamp:     resp.Timestamp,
			PushName:      s.m.Client().Store.PushName,
		},
		RawMessage: msg,
	}
	evt.UnwrapRaw()
	m, err := s.p.convertMessage(ctx, evt, model.SourceAPI)
	if err != nil {
		return nil, err
	}
	m.StatusInt = model.StatusSent
	m.RawProto = marshalRaw(evt.Message)
	if err := s.p.RecordSent(ctx, m); err != nil {
		return nil, err
	}
	return m, nil
}

var (
	mentionRe = regexp.MustCompile(`@(\d{7,15})\b`)
	urlRe     = regexp.MustCompile(`https?://[^\s<>"']+`)
)

// applyContext adds reply, mention, forwarding and disappearing-timer
// context to an outgoing message.
func (s *Sender) applyContext(ctx context.Context, to types.JID, msg *waE2E.Message, o Options) error {
	ci := contextInfoOf(msg)
	if ci == nil {
		ci = &waE2E.ContextInfo{}
	}
	changed := false
	if o.ReplyTo != "" {
		if err := s.quote(ctx, to, ci, o.ReplyTo, o.ReplyToSender); err != nil {
			return err
		}
		changed = true
	}
	text := textOf(msg)
	mentions, newText, err := s.mentions(ctx, to, text, o.Mentions, o.MentionAll)
	if err != nil {
		return err
	}
	if len(mentions) > 0 {
		ci.MentionedJID = mentions
		changed = true
		if newText != text {
			setText(msg, newText)
		}
	}
	if o.Forwarded {
		ci.IsForwarded = proto.Bool(true)
		if ci.ForwardingScore == nil {
			ci.ForwardingScore = proto.Uint32(1)
		}
		changed = true
	}
	if exp := s.chatExpiration(ctx, to); exp > 0 && msg.ProtocolMessage == nil && msg.ReactionMessage == nil {
		ci.Expiration = proto.Uint32(exp)
		changed = true
	}
	if !changed {
		return nil
	}
	if msg.Conversation != nil {
		msg.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: msg.Conversation}
		msg.Conversation = nil
	}
	inner := msg
	if vo := msg.GetViewOnceMessage().GetMessage(); vo != nil {
		inner = vo
	}
	if dwc := inner.GetDocumentWithCaptionMessage().GetMessage(); dwc != nil {
		inner = dwc
	}
	if !setContextInfo(inner, ci) && (o.ReplyTo != "" || len(o.Mentions) > 0 || o.MentionAll) {
		return invalid("this message type does not support replies or mentions")
	}
	return nil
}

func setText(msg *waE2E.Message, text string) {
	switch {
	case msg.ExtendedTextMessage != nil:
		msg.ExtendedTextMessage.Text = proto.String(text)
	case msg.Conversation != nil:
		msg.Conversation = proto.String(text)
	case msg.ImageMessage != nil:
		msg.ImageMessage.Caption = proto.String(text)
	case msg.VideoMessage != nil:
		msg.VideoMessage.Caption = proto.String(text)
	}
}

func (s *Sender) quote(ctx context.Context, to types.JID, ci *waE2E.ContextInfo, replyTo, replySender string) error {
	ci.StanzaID = proto.String(replyTo)
	m, err := s.store.GetMessage(ctx, replyTo, "")
	if err == nil {
		t := &target{stored: m, fromMe: m.FromMe}
		t.chat, _ = types.ParseJID(m.Chat)
		t.sender, _ = types.ParseJID(m.Sender)
		ci.Participant = proto.String(s.wireSender(ctx, t).String())
		if m.Chat != to.String() {
			ci.RemoteJID = proto.String(m.Chat)
		}
		quoted := &waE2E.Message{Conversation: proto.String(m.Text)}
		if raw, err := s.store.GetRaw(ctx, m.Seq); err == nil && len(raw) > 0 {
			var orig waE2E.Message
			if proto.Unmarshal(raw, &orig) == nil {
				orig.MessageContextInfo = nil
				setContextInfo(&orig, &waE2E.ContextInfo{})
				quoted = &orig
			}
		}
		ci.QuotedMessage = quoted
		return nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	switch strings.ToLower(replySender) {
	case "":
		if to.Server == types.GroupServer {
			return invalid("reply_to message isn't in the local store; also pass reply_to_sender (\"me\" for your own message)")
		}
		ci.Participant = proto.String(to.String())
	case "me", "self":
		ci.Participant = proto.String(s.m.OwnJID().String())
	default:
		sj, err := ParseJID(replySender)
		if err != nil {
			return invalid("invalid reply_to_sender: %v", err)
		}
		ci.Participant = proto.String(sj.String())
	}
	ci.QuotedMessage = &waE2E.Message{Conversation: proto.String("")}
	return nil
}

// mentions resolves explicit mentions, @number tokens in the text and
// mention_all into JIDs; in LID-addressed groups numbers are rewritten to LIDs.
func (s *Sender) mentions(ctx context.Context, to types.JID, text string, explicit []string, all bool) ([]string, string, error) {
	r := s.p.resolver()
	var pns []types.JID
	seen := map[types.JID]bool{}
	add := func(j types.JID) {
		j = j.ToNonAD()
		if !seen[j] {
			seen[j] = true
			pns = append(pns, j)
		}
	}
	for _, e := range explicit {
		j, err := ParseJID(e)
		if err != nil {
			return nil, text, invalid("invalid mention %q: %v", e, err)
		}
		add(j)
	}
	for _, match := range mentionRe.FindAllStringSubmatch(text, -1) {
		add(types.NewJID(match[1], types.DefaultUserServer))
	}
	useLID := to.Server == types.GroupServer && s.groupUsesLID(ctx, to)
	if all {
		if to.Server != types.GroupServer {
			return nil, text, invalid("mention_all only works in groups")
		}
		g, err := s.p.GroupInfo(ctx, to, 10*time.Minute)
		if err != nil {
			return nil, text, fmt.Errorf("fetching group participants: %w", err)
		}
		for _, part := range g.Participants {
			if part.JID.User == s.m.OwnJID().User || part.JID.User == s.m.OwnLID().User {
				continue
			}
			add(part.JID)
		}
	}
	out := make([]string, 0, len(pns))
	for _, j := range pns {
		wire := j
		if useLID && j.Server == types.DefaultUserServer {
			if lid := r.LID(ctx, j); !lid.IsEmpty() {
				wire = lid
				text = strings.ReplaceAll(text, "@"+j.User, "@"+lid.User)
			}
		}
		out = append(out, wire.String())
	}
	return out, text, nil
}

func (s *Sender) chatExpiration(ctx context.Context, to types.JID) uint32 {
	if to.Server == types.NewsletterServer || to == types.StatusBroadcastJID {
		return 0
	}
	if c, err := s.store.GetChat(ctx, to.String()); err == nil {
		return c.EphemeralSeconds
	}
	return 0
}

func (s *Sender) simulateTyping(ctx context.Context, cli *whatsmeow.Client, to types.JID, kind string, textLen int) {
	media := types.ChatPresenceMediaText
	if kind == "voice" {
		media = types.ChatPresenceMediaAudio
	}
	d := time.Duration(textLen) * 40 * time.Millisecond
	d = min(max(d, 1500*time.Millisecond), 6*time.Second)
	target := s.presenceTarget(ctx, to)
	if s.cfg.PresenceOnConnect != "available" {
		_ = cli.SendPresence(ctx, types.PresenceAvailable)
		defer func() {
			if s.cfg.PresenceOnConnect == "unavailable" {
				_ = cli.SendPresence(context.WithoutCancel(ctx), types.PresenceUnavailable)
			}
		}()
	}
	_ = cli.SendChatPresence(ctx, target, types.ChatPresenceComposing, media)
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
	_ = cli.SendChatPresence(ctx, target, types.ChatPresencePaused, media)
}

// addLinkPreview fetches Open Graph metadata for the first URL in the text.
// Failures are non-fatal and returned as a warning.
func (s *Sender) addLinkPreview(ctx context.Context, ext *waE2E.ExtendedTextMessage) string {
	link := urlRe.FindString(ext.GetText())
	if link == "" {
		return ""
	}
	link = strings.TrimRight(link, ".,;:!?)")
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	meta, err := s.fetchOpenGraph(ctx, link)
	if err != nil || meta.title == "" {
		return ""
	}
	ext.MatchedText = proto.String(link)
	ext.Title = proto.String(meta.title)
	if meta.description != "" {
		ext.Description = proto.String(meta.description)
	}
	ext.PreviewType = waE2E.ExtendedTextMessage_NONE.Enum()
	if meta.image != "" {
		if data, err := s.fetchSmall(ctx, meta.image, 3<<20); err == nil {
			if thumb, _, _, err := Thumbnail(data, 192); err == nil {
				ext.JPEGThumbnail = thumb
			}
		}
	}
	return ""
}

type ogMeta struct{ title, description, image string }

var (
	metaTagRe = regexp.MustCompile(`(?is)<meta\s+[^>]*>`)
	attrRe    = regexp.MustCompile(`(?is)(property|name|content)\s*=\s*("([^"]*)"|'([^']*)')`)
	titleRe   = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
)

func (s *Sender) fetchOpenGraph(ctx context.Context, link string) (*ogMeta, error) {
	body, err := s.fetchSmall(ctx, link, 1<<20)
	if err != nil {
		return nil, err
	}
	page := string(body)
	meta := &ogMeta{}
	for _, tag := range metaTagRe.FindAllString(page, -1) {
		var key, content string
		for _, a := range attrRe.FindAllStringSubmatch(tag, -1) {
			val := a[3] + a[4]
			switch strings.ToLower(a[1]) {
			case "property", "name":
				key = strings.ToLower(val)
			case "content":
				content = html.UnescapeString(val)
			}
		}
		switch key {
		case "og:title", "twitter:title":
			if meta.title == "" {
				meta.title = content
			}
		case "og:description", "description", "twitter:description":
			if meta.description == "" {
				meta.description = content
			}
		case "og:image", "twitter:image":
			if meta.image == "" {
				meta.image = content
			}
		}
	}
	if meta.title == "" {
		if m := titleRe.FindStringSubmatch(page); m != nil {
			meta.title = strings.TrimSpace(html.UnescapeString(m[1]))
		}
	}
	if meta.image != "" && !strings.HasPrefix(meta.image, "http") {
		if base, err := http.NewRequest(http.MethodGet, link, nil); err == nil {
			if ref, err := base.URL.Parse(meta.image); err == nil {
				meta.image = ref.String()
			}
		}
	}
	if len([]rune(meta.description)) > 300 {
		meta.description = string([]rune(meta.description)[:300]) + "…"
	}
	return meta, nil
}

func (s *Sender) fetchSmall(ctx context.Context, link string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; WhatsAppAutomation/1.0; +link-preview)")
	resp, err := s.httpc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, limit))
}

func nz(v uint32) *uint32 {
	if v == 0 {
		return nil
	}
	return proto.Uint32(v)
}

func boolPtr(b bool) *bool {
	if !b {
		return nil
	}
	return proto.Bool(true)
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}
