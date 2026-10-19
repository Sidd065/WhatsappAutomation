package wa

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"whatsapp-automation/internal/config"
	evbus "whatsapp-automation/internal/events"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

func TestParseJID(t *testing.T) {
	cases := map[string]string{
		"+91 98765-43210":                "919876543210@s.whatsapp.net",
		"919876543210":                   "919876543210@s.whatsapp.net",
		"919876543210@c.us":              "919876543210@s.whatsapp.net",
		"919876543210@s.whatsapp.net":    "919876543210@s.whatsapp.net",
		"919876543210:12@s.whatsapp.net": "919876543210@s.whatsapp.net",
		"120363012345678901@g.us":        "120363012345678901@g.us",
		"120363012345678901":             "120363012345678901@g.us",
		"123456789012345@lid":            "123456789012345@lid",
		"status@broadcast":               "status@broadcast",
	}
	for in, want := range cases {
		got, err := ParseJID(in)
		if err != nil || got.String() != want {
			t.Errorf("ParseJID(%q) = %v, %v; want %s", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "12345", "hello", "@s.whatsapp.net"} {
		if _, err := ParseJID(bad); err == nil {
			t.Errorf("ParseJID(%q) should fail", bad)
		}
	}
}

func TestChatTypeOf(t *testing.T) {
	cases := map[string]string{
		"1@s.whatsapp.net": model.ChatUser, "1@lid": model.ChatUser, "1@g.us": model.ChatGroup,
		"status@broadcast": model.ChatStatus, "123@broadcast": model.ChatBroadcast, "1@newsletter": model.ChatNewsletter,
	}
	for in, want := range cases {
		j, _ := types.ParseJID(in)
		if got := ChatTypeOf(j); got != want {
			t.Errorf("ChatTypeOf(%s) = %s, want %s", in, got, want)
		}
	}
}

// testProcessor builds a Processor backed by a real (unpaired) whatsmeow
// store and an app store in a temp dir.
func testProcessor(t *testing.T) *Processor {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{DataDir: dir, DeviceName: "test", MessageRetention: time.Hour, IgnoreStatus: true, MaxDownloadSize: 1 << 20, FFmpegPath: "ffmpeg", FetchTimeout: time.Second, MaxUploadSize: 1 << 20}
	if err := os.MkdirAll(cfg.MediaDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	log := zerolog.Nop()
	mgr, err := NewManager(context.Background(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(cfg.AppDBPath(), cfg.MediaDir(), cfg.MessageRetention, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	hub := evbus.NewHub()
	media := NewMediaService(mgr, st, cfg, log)
	return NewProcessor(mgr, cfg, st, hub, media, log)
}

func incoming(msg *waE2E.Message, chat, sender string) *events.Message {
	c, _ := types.ParseJID(chat)
	s, _ := types.ParseJID(sender)
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: c, Sender: s, IsGroup: c.Server == types.GroupServer},
			ID:            "MSGID1", Timestamp: time.Unix(1700000000, 0), PushName: "Alice",
		},
		RawMessage: msg,
	}
	return evt.UnwrapRaw()
}

func TestConvertMessageTypes(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	img := &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg"), Caption: proto.String("look"), Width: proto.Uint32(10), Height: proto.Uint32(20), FileLength: proto.Uint64(123)}
	cases := []struct {
		name  string
		msg   *waE2E.Message
		check func(t *testing.T, m *model.Message)
	}{
		{"text", &waE2E.Message{Conversation: proto.String("hi")}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeText || m.Text != "hi" {
				t.Fatalf("%+v", m)
			}
		}},
		{"image", &waE2E.Message{ImageMessage: img}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeImage || m.Text != "look" || m.Media.Width != 10 || m.Media.URL != "/api/messages/MSGID1/media" {
				t.Fatalf("%+v %+v", m, m.Media)
			}
		}},
		{"view once image", &waE2E.Message{ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: img}}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeImage || !m.IsViewOnce {
				t.Fatalf("%+v", m)
			}
		}},
		{"voice", &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true), Seconds: proto.Uint32(7)}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeVoice || m.Media.Seconds != 7 {
				t.Fatalf("%+v", m)
			}
		}},
		{"document with caption", &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String("a.pdf"), Caption: proto.String("cap")}}}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeDocument || m.Media.FileName != "a.pdf" || m.Text != "cap" {
				t.Fatalf("%+v", m)
			}
		}},
		{"location", &waE2E.Message{LocationMessage: &waE2E.LocationMessage{DegreesLatitude: proto.Float64(1.5), DegreesLongitude: proto.Float64(2.5), Name: proto.String("X")}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeLocation || m.Location.Latitude != 1.5 || m.Location.Name != "X" {
				t.Fatalf("%+v", m)
			}
		}},
		{"contact", &waE2E.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Bob"), Vcard: proto.String("BEGIN:VCARD\nTEL;waid=111:+111\nEND:VCARD")}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeContact || m.Contacts[0].Name != "Bob" || m.Contacts[0].Phones[0] != "+111" {
				t.Fatalf("%+v", m.Contacts)
			}
		}},
		{"poll", &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{Name: proto.String("Q"), Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("A")}, {OptionName: proto.String("B")}}, SelectableOptionsCount: proto.Uint32(1)}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypePoll || len(m.Poll.Options) != 2 || m.Poll.Question != "Q" {
				t.Fatalf("%+v", m.Poll)
			}
		}},
		{"reaction", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: &waCommon.MessageKey{ID: proto.String("T1")}, Text: proto.String("🔥")}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeReaction || m.TargetID != "T1" || m.Reaction.Emoji != "🔥" {
				t.Fatalf("%+v", m)
			}
		}},
		{"revoke", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: &waCommon.MessageKey{ID: proto.String("T2")}}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeRevoke || m.TargetID != "T2" {
				t.Fatalf("%+v", m)
			}
		}},
		{"edit", &waE2E.Message{EditedMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String("T3")},
			EditedMessage: &waE2E.Message{Conversation: proto.String("new text")},
		}}}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeEdit || m.TargetID != "T3" || m.Edit.NewText != "new text" {
				t.Fatalf("%+v", m)
			}
		}},
		{"reply with mention", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text: proto.String("@111 yes"),
			ContextInfo: &waE2E.ContextInfo{
				StanzaID: proto.String("Q1"), Participant: proto.String("222@s.whatsapp.net"),
				QuotedMessage: &waE2E.Message{Conversation: proto.String("question?")},
				MentionedJID:  []string{"111@s.whatsapp.net"}, IsForwarded: proto.Bool(true),
			},
		}}, func(t *testing.T, m *model.Message) {
			if m.Quoted == nil || m.Quoted.ID != "Q1" || m.Quoted.Text != "question?" || m.Quoted.Sender != "222@s.whatsapp.net" {
				t.Fatalf("quoted: %+v", m.Quoted)
			}
			if len(m.Mentions) != 1 || m.Mentions[0] != "111@s.whatsapp.net" || !m.IsForwarded {
				t.Fatalf("mentions/forwarded: %+v %v", m.Mentions, m.IsForwarded)
			}
		}},
		{"unknown type keeps proto name", &waE2E.Message{AlbumMessage: &waE2E.AlbumMessage{}}, func(t *testing.T, m *model.Message) {
			if m.Type != model.TypeUnknown || m.Subtype != "albumMessage" {
				t.Fatalf("%+v", m)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := p.convertMessage(ctx, incoming(tc.msg, "111@s.whatsapp.net", "111@s.whatsapp.net"), model.SourceLive)
			if err != nil {
				t.Fatalf("convert: %v", err)
			}
			if m.Chat != "111@s.whatsapp.net" || m.Sender != "111@s.whatsapp.net" || m.SenderName != "Alice" {
				t.Fatalf("source fields: %+v", m)
			}
			tc.check(t, m)
		})
	}
}

func TestConvertSkipsProtocolNoise(t *testing.T) {
	p := testProcessor(t)
	noise := []*waE2E.Message{
		{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("g")}},
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_APP_STATE_SYNC_KEY_SHARE.Enum()}},
		{MessageContextInfo: &waE2E.MessageContextInfo{}},
		{PinInChatMessage: &waE2E.PinInChatMessage{}},
	}
	for i, n := range noise {
		if _, err := p.convertMessage(context.Background(), incoming(n, "1@s.whatsapp.net", "1@s.whatsapp.net"), model.SourceLive); err != errSkip {
			t.Errorf("case %d: expected skip, got %v", i, err)
		}
	}
}

func TestHandleMessageStoresAndAppendsEvent(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	evt := incoming(&waE2E.Message{Conversation: proto.String("hello")}, "120363000000000001@g.us", "333@s.whatsapp.net")
	if !p.Handle(evt) {
		t.Fatal("handler reported failure")
	}
	// Redelivery must be a no-op.
	if !p.Handle(evt) {
		t.Fatal("redelivery reported failure")
	}
	msgs, _, err := p.store.ListMessages(ctx, store.MessageFilter{})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("stored %d messages, err=%v", len(msgs), err)
	}
	chat, err := p.store.GetChat(ctx, "120363000000000001@g.us")
	if err != nil || chat.UnreadCount != 1 || chat.LastMessage.Preview != "hello" || chat.Type != model.ChatGroup {
		t.Fatalf("chat: %+v err=%v", chat, err)
	}
	evs := logEvents(t, p)
	if len(evs) != 1 || evs[0].Type != evbus.MessageReceived || evs[0].Chat != "120363000000000001@g.us" || evs[0].Sender != "333@s.whatsapp.net" || evs[0].FromMe {
		t.Fatalf("events: %+v", evs)
	}
	var data model.Message
	if err := json.Unmarshal(evs[0].Data, &data); err != nil || data.ID != "MSGID1" || data.Text != "hello" {
		t.Fatalf("event payload: %s", evs[0].Data)
	}
}

// logEvents returns everything in the event log.
func logEvents(t *testing.T, p *Processor) []model.Event {
	t.Helper()
	res, err := p.store.ReadEvents(context.Background(), 0, store.EventFilter{}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return res.Events
}

func TestStatusBroadcastIgnored(t *testing.T) {
	p := testProcessor(t)
	evt := incoming(&waE2E.Message{Conversation: proto.String("story")}, "status@broadcast", "333@s.whatsapp.net")
	p.Handle(evt)
	msgs, _, _ := p.store.ListMessages(context.Background(), store.MessageFilter{})
	if len(msgs) != 0 || len(logEvents(t, p)) != 0 {
		t.Fatalf("status update should be ignored, stored %d", len(msgs))
	}
}

func TestMentionRegexAndVCard(t *testing.T) {
	got := mentionRe.FindAllStringSubmatch("hi @919876543210 and @12, mail a@b.c", -1)
	if len(got) != 1 || got[0][1] != "919876543210" {
		t.Fatalf("mentions: %v", got)
	}
	v := buildVCard("Jane; Doe", "ACME", "j@x.io", []string{"+91 98765 43210"})
	for _, want := range []string{"FN:Jane\\; Doe", "ORG:ACME;", "waid=919876543210:+91 98765 43210", "EMAIL;type=INTERNET:j@x.io"} {
		if !strings.Contains(v, want) {
			t.Errorf("vcard missing %q:\n%s", want, v)
		}
	}
	if c := vcardContact("Jane", v); len(c.Phones) != 1 || c.Phones[0] != "+91 98765 43210" {
		t.Errorf("vcard round trip: %+v", c)
	}
}

func TestDetectMimeAndKinds(t *testing.T) {
	pngData := testPNG(t, 4, 4)
	cases := []struct {
		data             []byte
		name, decl, want string
	}{
		{pngData, "", "", "image/png"},
		{[]byte("hello"), "notes.txt", "", "text/plain"},
		{[]byte("x"), "voice.opus", "", "audio/ogg"},
		{[]byte("x"), "f.bin", "application/ogg", "audio/ogg"},
		{[]byte("x"), "doc.docx", "", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
		{[]byte("x"), "", "image/jpeg", "image/jpeg"},
	}
	for _, c := range cases {
		if got := detectMime(c.data, c.name, c.decl); got != c.want {
			t.Errorf("detectMime(%q,%q) = %q want %q", c.name, c.decl, got, c.want)
		}
	}
	for mt, want := range map[string]string{"image/webp": "sticker", "image/png": "image", "video/mp4": "video", "audio/ogg": "audio", "application/pdf": "document"} {
		if got := kindForMime(mt); got != want {
			t.Errorf("kindForMime(%s) = %s want %s", mt, got, want)
		}
	}
	if ext := extensionFor("audio/ogg; codecs=opus", ""); ext != ".ogg" {
		t.Errorf("extensionFor ogg = %s", ext)
	}
}

func TestDecodeBase64(t *testing.T) {
	data, mt, err := decodeBase64("data:image/png;base64,aGVsbG8=")
	if err != nil || string(data) != "hello" || mt != "image/png" {
		t.Fatalf("data uri: %q %q %v", data, mt, err)
	}
	if data, _, err := decodeBase64("aGVs\nbG8"); err != nil || string(data) != "hello" {
		t.Fatalf("raw unpadded with newline: %q %v", data, err)
	}
	if _, _, err := decodeBase64("!!!"); err == nil {
		t.Fatal("expected error")
	}
}

func TestContextInfoHelpers(t *testing.T) {
	msg := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}
	if contextInfoOf(msg) != nil {
		t.Fatal("expected no context info")
	}
	if !setContextInfo(msg, &waE2E.ContextInfo{StanzaID: proto.String("X")}) {
		t.Fatal("setContextInfo failed")
	}
	if contextInfoOf(msg).GetStanzaID() != "X" || msg.GetImageMessage().GetContextInfo().GetStanzaID() != "X" {
		t.Fatal("context info not set on the image")
	}
	if setContextInfo(&waE2E.Message{Conversation: proto.String("x")}, &waE2E.ContextInfo{}) {
		t.Fatal("Conversation has no context info field")
	}
}

func TestSystemIDDeterministic(t *testing.T) {
	a := systemID("grp", "g", "join", "t")
	if a != systemID("grp", "g", "join", "t") || a == systemID("grp", "g", "leave", "t") || !strings.HasPrefix(a, "sys_grp_") {
		t.Fatalf("systemID not deterministic/unique: %s", a)
	}
}

func testPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for x := 0; x < w; x++ {
		for y := 0; y < h; y++ {
			img.Set(x, y, color.RGBA{uint8(x * 10), uint8(y * 10), 200, 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestPrepareImageAndThumbnail(t *testing.T) {
	ms := &MediaService{}
	p := &Prepared{Data: testPNG(t, 300, 200), MimeType: "image/png", FileName: "a.png"}
	if err := ms.PrepareImage(p); err != nil {
		t.Fatal(err)
	}
	if p.MimeType != "image/png" || p.Width != 300 || p.Height != 200 || len(p.Thumbnail) == 0 {
		t.Fatalf("prepared: mime=%s %dx%d thumb=%d", p.MimeType, p.Width, p.Height, len(p.Thumbnail))
	}
	sq, err := SquareJPEG(testPNG(t, 300, 200), 640)
	if err != nil {
		t.Fatal(err)
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(sq))
	if err != nil || format != "jpeg" || cfg.Width != 200 || cfg.Height != 200 {
		t.Fatalf("square jpeg: %v %s %dx%d", err, format, cfg.Width, cfg.Height)
	}
}

func TestFFmpegConversions(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	dir := t.TempDir()
	tone := filepath.Join(dir, "tone.wav")
	if out, err := exec.Command("ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=2", tone).CombinedOutput(); err != nil {
		t.Fatalf("making tone: %v %s", err, out)
	}
	wav, _ := os.ReadFile(tone)
	cfg := &config.Config{FFmpegPath: "ffmpeg", FetchTimeout: time.Second, MaxUploadSize: 1 << 20}
	ms := NewMediaService(nil, nil, cfg, zerolog.Nop())
	ctx := context.Background()

	voice := &Prepared{Data: wav, MimeType: "audio/wav", FileName: "tone.wav"}
	if err := ms.PrepareAudio(ctx, voice, true); err != nil {
		t.Fatal(err)
	}
	if voice.MimeType != "audio/ogg; codecs=opus" || voice.Seconds != 2 || len(voice.Waveform) != 64 || !bytes.HasPrefix(voice.Data, []byte("OggS")) {
		t.Fatalf("voice: mime=%s secs=%d wave=%d", voice.MimeType, voice.Seconds, len(voice.Waveform))
	}
	audio := &Prepared{Data: wav, MimeType: "audio/wav", FileName: "tone.wav"}
	if err := ms.PrepareAudio(ctx, audio, false); err != nil {
		t.Fatal(err)
	}
	if audio.MimeType != "audio/mp4" || !strings.HasSuffix(audio.FileName, ".m4a") {
		t.Fatalf("audio: %s %s", audio.MimeType, audio.FileName)
	}
	sticker := &Prepared{Data: testPNG(t, 100, 50), MimeType: "image/png"}
	if err := ms.PrepareSticker(ctx, sticker); err != nil {
		t.Fatal(err)
	}
	if c, format, err := image.DecodeConfig(bytes.NewReader(sticker.Data)); err != nil || format != "webp" || c.Width != 512 || c.Height != 512 {
		t.Fatalf("sticker: %v %s %dx%d", err, format, c.Width, c.Height)
	}
}

func TestEditsAndDeletesBecomeEvents(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	chat := "919800000002@s.whatsapp.net"
	orig := incoming(&waE2E.Message{Conversation: proto.String("secret plan")}, chat, chat)
	orig.Info.ID = "ORIG"
	p.Handle(orig)

	edit := incoming(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String("ORIG")},
		EditedMessage: &waE2E.Message{Conversation: proto.String("public plan")},
	}}, chat, chat)
	edit.Info.ID = "EDIT1"
	p.Handle(edit)
	p.Handle(edit) // redelivered: must not apply twice
	c, _ := p.store.GetChat(ctx, chat)
	if c.LastMessage.Preview != "public plan" {
		t.Fatalf("preview after edit = %q", c.LastMessage.Preview)
	}
	if m, _ := p.store.GetMessage(ctx, "ORIG", chat); m.Text != "public plan" || !m.Edited {
		t.Fatalf("stored message after edit: %+v", m)
	}

	revoke := incoming(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: &waCommon.MessageKey{ID: proto.String("ORIG")},
	}}, chat, chat)
	revoke.Info.ID = "REV1"
	p.Handle(revoke)
	c, _ = p.store.GetChat(ctx, chat)
	if !strings.Contains(c.LastMessage.Preview, "deleted") {
		t.Fatalf("preview after revoke = %q", c.LastMessage.Preview)
	}
	if m, _ := p.store.GetMessage(ctx, "ORIG", chat); !m.Revoked || m.Text != "" {
		t.Fatalf("stored message after revoke: %+v", m)
	}
	// Only the original is a message row; the edit and deletion are events.
	if msgs, _, _ := p.store.ListMessages(ctx, store.MessageFilter{}); len(msgs) != 1 {
		t.Fatalf("message rows: %d", len(msgs))
	}
	evs := logEvents(t, p)
	if len(evs) != 3 || evs[0].Type != evbus.MessageReceived || evs[1].Type != evbus.MessageEdited || evs[2].Type != evbus.MessageDeleted {
		t.Fatalf("events: %+v", evs)
	}
	var edited model.MessageEdited
	_ = json.Unmarshal(evs[1].Data, &edited)
	if edited.MessageID != "ORIG" || edited.NewText != "public plan" || edited.Message == nil || edited.Message.Text != "public plan" {
		t.Fatalf("message.edited payload: %s", evs[1].Data)
	}
	var deleted model.MessageDeleted
	_ = json.Unmarshal(evs[2].Data, &deleted)
	if deleted.MessageID != "ORIG" || deleted.MessageSender != chat {
		t.Fatalf("message.deleted payload: %s", evs[2].Data)
	}
}

func TestReactionsBecomeEventsAndState(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	chat := "919800000006@s.whatsapp.net"
	orig := incoming(&waE2E.Message{Conversation: proto.String("lunch?")}, chat, chat)
	orig.Info.ID = "Q"
	p.Handle(orig)
	react := func(id, emoji string, at int64) {
		r := incoming(&waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: &waCommon.MessageKey{ID: proto.String("Q")}, Text: proto.String(emoji)}}, chat, chat)
		r.Info.ID, r.Info.Timestamp = id, time.Unix(at, 0)
		if !p.Handle(r) {
			t.Fatal("reaction handler failed")
		}
	}
	react("R1", "👍", 1700000001)
	react("R1", "👍", 1700000001) // redelivery
	react("R2", "", 1700000002)  // removed
	react("R3", "🔥", 1700000003)

	m, _ := p.store.GetMessage(ctx, "Q", chat)
	if len(m.Reactions) != 1 || m.Reactions[0].Emoji != "🔥" {
		t.Fatalf("reaction state: %+v", m.Reactions)
	}
	var types []string
	for _, e := range logEvents(t, p) {
		types = append(types, e.Type)
	}
	want := []string{evbus.MessageReceived, evbus.ReactionChanged, evbus.ReactionChanged, evbus.ReactionChanged}
	if strings.Join(types, ",") != strings.Join(want, ",") {
		t.Fatalf("events: %v want %v", types, want)
	}
	evs := logEvents(t, p)
	var removed model.ReactionChanged
	_ = json.Unmarshal(evs[2].Data, &removed)
	if !removed.Removed || removed.MessageID != "Q" || removed.MessageSender != chat {
		t.Fatalf("removal payload: %s", evs[2].Data)
	}
}

func TestRecordSentAndRecordChange(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	group := "120363000000000011@g.us"
	sent := &model.Message{ID: "POLL1", Chat: group, ChatType: model.ChatGroup, Sender: "919800000001@s.whatsapp.net", FromMe: true,
		Timestamp: time.Now(), Type: model.TypePoll, Text: "Lunch?", Source: model.SourceAPI, StatusInt: model.StatusSent,
		Poll: &model.Poll{Question: "Lunch?", Options: []string{"Pizza", "Thali"}, SelectableCount: 1}}
	if err := p.RecordSent(ctx, sent); err != nil {
		t.Fatal(err)
	}
	seq, err := p.RecordChange(ctx, model.TypePollVote, Change{WAID: "V1", Chat: group, TargetID: "POLL1",
		Actor: "919800000007@s.whatsapp.net", At: time.Now(), Options: []string{"Thali"}})
	if err != nil || seq == 0 {
		t.Fatalf("record vote: %d %v", seq, err)
	}
	if again, _ := p.RecordChange(ctx, model.TypePollVote, Change{WAID: "V1", Chat: group, TargetID: "POLL1",
		Actor: "919800000007@s.whatsapp.net", At: time.Now(), Options: []string{"Thali"}}); again != 0 {
		t.Fatal("the same vote message must not append a second event")
	}
	evs := logEvents(t, p)
	if len(evs) != 2 || evs[0].Type != evbus.MessageSent || !evs[0].FromMe || evs[1].Type != evbus.PollVoted || evs[1].ID != seq {
		t.Fatalf("events: %+v", evs)
	}
	var vote model.PollVoted
	_ = json.Unmarshal(evs[1].Data, &vote)
	if vote.Question != "Lunch?" || len(vote.SelectedOptions) != 1 || vote.SelectedOptions[0] != "Thali" {
		t.Fatalf("poll.voted payload: %s", evs[1].Data)
	}
	if votes, _ := p.store.ListVotes(ctx, "POLL1"); len(votes) != 1 {
		t.Fatalf("vote state: %+v", votes)
	}
}

func TestReceiptsUpdateStatusAndAppendEvent(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	chat := "919800000008@s.whatsapp.net"
	if err := p.RecordSent(ctx, &model.Message{ID: "OUT1", Chat: chat, ChatType: model.ChatUser, Sender: "919800000001@s.whatsapp.net",
		FromMe: true, Timestamp: time.Now(), Type: model.TypeText, Text: "hi", Source: model.SourceAPI, StatusInt: model.StatusSent}); err != nil {
		t.Fatal(err)
	}
	cj, _ := types.ParseJID(chat)
	rcpt := &events.Receipt{
		MessageSource: types.MessageSource{Chat: cj, Sender: cj},
		MessageIDs:    []types.MessageID{"OUT1"}, Timestamp: time.Unix(1700000100, 0), Type: types.ReceiptTypeRead,
	}
	if !p.Handle(rcpt) || !p.Handle(rcpt) { // second is a redelivery
		t.Fatal("receipt handler failed")
	}
	if m, _ := p.store.GetMessage(ctx, "OUT1", chat); m.Status != "read" {
		t.Fatalf("status = %q", m.Status)
	}
	evs := logEvents(t, p)
	if len(evs) != 2 || evs[1].Type != evbus.ReceiptUpdated || evs[1].Sender != chat {
		t.Fatalf("events: %+v", evs)
	}
	// Receipts for messages we don't store (e.g. our reaction messages) are dropped.
	other := *rcpt
	other.MessageIDs = []types.MessageID{"REACTION-MSG"}
	other.Timestamp = time.Unix(1700000200, 0)
	if !p.Handle(&other) {
		t.Fatal("receipt handler failed")
	}
	if n := len(logEvents(t, p)); n != 2 {
		t.Fatalf("receipt for an unknown message appended an event (%d events)", n)
	}
}

func TestHistorySyncBuildsChats(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	webMsg := func(id, text string, ts uint64) *waHistorySync.HistorySyncMsg {
		return &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
			Key:              &waCommon.MessageKey{RemoteJID: proto.String("919800000003@s.whatsapp.net"), ID: proto.String(id), FromMe: proto.Bool(false)},
			Message:          &waE2E.Message{Conversation: proto.String(text)},
			MessageTimestamp: proto.Uint64(ts),
		}}
	}
	evt := &events.HistorySync{Data: &waHistorySync.HistorySync{
		SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(),
		Conversations: []*waHistorySync.Conversation{
			{
				ID: proto.String("919800000003@s.whatsapp.net"), UnreadCount: proto.Uint32(2),
				ConversationTimestamp: proto.Uint64(1700000100), EphemeralExpiration: proto.Uint32(86400),
				Messages: []*waHistorySync.HistorySyncMsg{webMsg("H2", "newest", 1700000100), webMsg("H1", "older", 1700000000)},
			},
			{ID: proto.String("120363000000000009@g.us"), Name: proto.String("Old Group"), ConversationTimestamp: proto.Uint64(1690000000)},
			{ID: proto.String("status@broadcast")},
		},
	}}
	p.Handle(evt)

	c, err := p.store.GetChat(ctx, "919800000003@s.whatsapp.net")
	if err != nil {
		t.Fatal(err)
	}
	if c.UnreadCount != 2 || c.LastMessage == nil || c.LastMessage.Preview != "newest" || c.EphemeralSeconds != 86400 {
		t.Fatalf("dm chat: %+v last=%+v", c, c.LastMessage)
	}
	g, err := p.store.GetChat(ctx, "120363000000000009@g.us")
	if err != nil || g.Name != "Old Group" || g.Type != model.ChatGroup {
		t.Fatalf("group chat: %+v %v", g, err)
	}
	if _, err := p.store.GetChat(ctx, "status@broadcast"); err == nil {
		t.Fatal("status broadcast should be skipped")
	}
	// History is not new activity: no message rows (by default) and no events.
	if msgs, _, _ := p.store.ListMessages(ctx, store.MessageFilter{}); len(msgs) != 0 {
		t.Fatalf("history messages stored: %d", len(msgs))
	}
	if evs := logEvents(t, p); len(evs) != 0 {
		t.Fatalf("history sync appended events: %+v", evs)
	}
}

func TestGroupInfoBecomesEvents(t *testing.T) {
	p := testProcessor(t)
	ctx := context.Background()
	group, _ := types.ParseJID("120363000000000010@g.us")
	actor, _ := types.ParseJID("919800000004@s.whatsapp.net")
	joiner, _ := types.ParseJID("919800000005@s.whatsapp.net")
	evt := &events.GroupInfo{
		JID: group, Sender: &actor, Timestamp: time.Unix(1700000000, 0),
		Join: []types.JID{joiner},
		Name: &types.GroupName{Name: "Renamed"},
	}
	p.Handle(evt)
	p.Handle(evt) // redelivered notification must not duplicate

	if msgs, _, _ := p.store.ListMessages(ctx, store.MessageFilter{}); len(msgs) != 0 {
		t.Fatalf("group changes must not become message rows: %d", len(msgs))
	}
	evs := logEvents(t, p)
	if len(evs) != 2 || evs[0].Type != evbus.GroupParticipantsChanged || evs[1].Type != evbus.GroupUpdated {
		t.Fatalf("events: %+v", evs)
	}
	var pc model.GroupParticipantsChanged
	_ = json.Unmarshal(evs[0].Data, &pc)
	if pc.Action != "join" || pc.Participants[0] != joiner.String() || pc.Actor != actor.String() || evs[0].Chat != group.String() {
		t.Fatalf("participants payload: %s", evs[0].Data)
	}
	var gu model.GroupUpdated
	_ = json.Unmarshal(evs[1].Data, &gu)
	if gu.Changes.Subject == nil || *gu.Changes.Subject != "Renamed" {
		t.Fatalf("group.updated payload: %s", evs[1].Data)
	}
	if c, err := p.store.GetChat(ctx, group.String()); err != nil || c.Name != "Renamed" {
		t.Fatalf("chat name not updated: %+v %v", c, err)
	}
}
