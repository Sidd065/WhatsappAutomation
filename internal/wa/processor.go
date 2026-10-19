package wa

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"whatsapp-automation/internal/config"
	evbus "whatsapp-automation/internal/events"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

// Processor turns whatsmeow events into state changes plus entries in the
// durable event log. Each WhatsApp event is applied in one transaction that
// commits before the event is acknowledged to WhatsApp.
type Processor struct {
	m     *Manager
	cfg   *config.Config
	store *store.Store
	hub   *evbus.Hub
	log   zerolog.Logger
	media *MediaService

	groupsMu      sync.RWMutex
	groups        map[types.JID]*types.GroupInfo
	lastGroupSync time.Time
	refreshMu     sync.Mutex
	refreshing    map[types.JID]bool

	altMu sync.Mutex
	alts  map[types.JID]types.JID // canonical DM chat -> LID, persisted on next chat upsert
}

func NewProcessor(m *Manager, cfg *config.Config, st *store.Store, hub *evbus.Hub, media *MediaService, log zerolog.Logger) *Processor {
	p := &Processor{
		m: m, cfg: cfg, store: st, hub: hub, media: media, log: log,
		groups:     map[types.JID]*types.GroupInfo{},
		refreshing: map[types.JID]bool{},
		alts:       map[types.JID]types.JID{},
	}
	m.OnEvent(p.Handle)
	return p
}

func (p *Processor) resolver() resolver { return resolver{cli: p.m.Client()} }

func (p *Processor) rememberAlt(canonical, alt types.JID) {
	p.altMu.Lock()
	p.alts[canonical] = alt
	p.altMu.Unlock()
}

func (p *Processor) takeAlt(canonical types.JID) string {
	p.altMu.Lock()
	defer p.altMu.Unlock()
	alt, ok := p.alts[canonical]
	if !ok {
		return ""
	}
	delete(p.alts, canonical)
	return alt.String()
}

// Handle is registered as a whatsmeow event handler. Returning false means
// the event could not be persisted; WhatsApp then redelivers it.
func (p *Processor) Handle(rawEvt any) bool {
	ctx := context.Background()
	switch evt := rawEvt.(type) {
	case *events.Message:
		return p.handleMessage(ctx, evt)
	case *events.Receipt:
		return p.handleReceipt(ctx, evt)
	case *events.GroupInfo:
		return p.handleGroupInfo(ctx, evt)
	case *events.JoinedGroup:
		return p.handleJoinedGroup(ctx, evt)
	case *events.HistorySync:
		p.handleHistorySync(ctx, evt)
	case *events.Presence:
		p.publishLive(evbus.Presence, "", p.resolver().PN(ctx, evt.From).String(), map[string]any{
			"jid":       p.resolver().PN(ctx, evt.From).String(),
			"online":    !evt.Unavailable,
			"last_seen": nullTime(evt.LastSeen),
		})
	case *events.ChatPresence:
		state := string(evt.State)
		if evt.State == types.ChatPresenceComposing && evt.Media == types.ChatPresenceMediaAudio {
			state = "recording"
		}
		sender, _ := p.resolver().canonicalUser(ctx, evt.Sender, evt.SenderAlt)
		chat := p.resolver().CanonicalChat(ctx, evt.Chat).String()
		p.publishLive(evbus.ChatPresence, chat, sender.String(), map[string]any{"chat": chat, "sender": sender.String(), "state": state})
	case *events.UndecryptableMessage:
		chat := p.resolver().CanonicalChat(ctx, evt.Info.Chat).String()
		sender := p.resolver().PN(ctx, evt.Info.Sender).String()
		p.publishLive(evbus.MessageUndecryptable, chat, sender, map[string]any{
			"id": evt.Info.ID, "chat": chat, "sender": sender, "timestamp": evt.Info.Timestamp, "is_unavailable": evt.IsUnavailable,
		})
	case *events.MarkChatAsRead:
		if evt.Action.GetRead() {
			_ = p.store.UpsertChat(ctx, store.ChatUpdate{JID: p.resolver().CanonicalChat(ctx, evt.JID).String(), ResetUnread: true})
		}
	case *events.DeleteChat:
		_ = p.store.DeleteChat(ctx, p.resolver().CanonicalChat(ctx, evt.JID).String())
	case *events.Connected:
		p.appendSession(ctx, evbus.SessionConnected, map[string]any{"jid": p.m.OwnJID().String()})
		go p.syncGroups(false)
	case *events.Disconnected:
		p.appendSession(ctx, evbus.SessionDisconnected, map[string]any{})
	case *events.LoggedOut:
		p.appendSession(ctx, evbus.SessionLoggedOut, map[string]any{"reason": evt.Reason.String()})
	case *events.PairSuccess:
		p.appendSession(ctx, evbus.SessionPaired, map[string]any{"jid": evt.ID.ToNonAD().String(), "platform": evt.Platform})
	}
	return true
}

func (p *Processor) appendSession(ctx context.Context, typ string, data any) {
	if _, err := p.store.AppendEvent(ctx, store.NewEvent{Type: typ, Data: data}); err != nil {
		p.log.Warn().Err(err).Str("type", typ).Msg("Appending session event failed")
	}
}

func (p *Processor) publishLive(typ, chat, sender string, data any) {
	b, _ := json.Marshal(data)
	p.hub.Publish(model.Event{Type: typ, Chat: chat, Sender: sender, Data: b})
}

func (p *Processor) handleMessage(ctx context.Context, evt *events.Message) bool {
	if p.cfg.IgnoreStatus && evt.Info.Chat == types.StatusBroadcastJID {
		return true
	}
	m, err := p.convertMessage(ctx, evt, model.SourceLive)
	if errors.Is(err, errSkip) {
		return true
	} else if err != nil {
		p.log.Warn().Err(err).Str("id", evt.Info.ID).Msg("Converting message failed")
		return true
	}
	m.RawProto = marshalRaw(evt.Message)
	p.enrich(ctx, m)
	var stored *model.Message
	err = p.store.InTx(ctx, func(ctx context.Context) error {
		var err error
		stored, err = p.ingest(ctx, m)
		return err
	})
	if err != nil {
		p.log.Error().Err(err).Str("id", m.ID).Msg("Storing message failed; asking WhatsApp to redeliver")
		return false
	}
	if stored != nil {
		p.afterStore(stored)
	}
	return true
}

// enrich fills display names. It reads outside any transaction, so call it
// before ingest.
func (p *Processor) enrich(ctx context.Context, m *model.Message) {
	m.ChatName = p.chatName(ctx, m.Chat, m.ChatType)
	if !m.FromMe && m.SenderName == "" {
		m.SenderName = p.contactName(ctx, m.Sender)
	}
}

// RecordSent stores a content message sent through the API (message.sent).
func (p *Processor) RecordSent(ctx context.Context, m *model.Message) error {
	p.enrich(ctx, m)
	return p.store.InTx(ctx, func(ctx context.Context) error {
		_, err := p.ingest(ctx, m)
		return err
	})
}

// ingest applies a converted message (incoming, from another of your
// devices, or sent through the API) to state and appends its event. It must
// run inside a transaction. It returns the stored message for new content
// messages.
func (p *Processor) ingest(ctx context.Context, m *model.Message) (*model.Message, error) {
	switch m.Type {
	case model.TypeReaction:
		_, err := p.applyReaction(ctx, Change{WAID: m.ID, Chat: m.Chat, TargetID: m.TargetID, Actor: m.Sender, FromMe: m.FromMe,
			At: m.Timestamp, Emoji: m.Reaction.Emoji, TargetSender: m.Reaction.TargetSender})
		return nil, err
	case model.TypeEdit:
		_, err := p.applyEdit(ctx, Change{WAID: m.ID, Chat: m.Chat, TargetID: m.TargetID, Actor: m.Sender, FromMe: m.FromMe,
			At: m.Timestamp, NewText: m.Edit.NewText})
		return nil, err
	case model.TypeRevoke:
		_, err := p.applyRevoke(ctx, Change{WAID: m.ID, Chat: m.Chat, TargetID: m.TargetID, Actor: m.Sender, FromMe: m.FromMe,
			At: m.Timestamp, ByAdmin: m.Revoke.ByAdmin, TargetSender: m.Revoke.TargetSender})
		return nil, err
	case model.TypePollVote:
		_, err := p.applyVote(ctx, Change{WAID: m.ID, Chat: m.Chat, TargetID: m.PollVote.PollID, Actor: m.Sender, FromMe: m.FromMe,
			At: m.Timestamp, Options: m.PollVote.SelectedOptions, UnknownHashes: m.PollVote.UnknownHashes})
		return nil, err
	case model.TypeEphemeral:
		// Disappearing-messages setting of a direct chat: chat state only.
		secs := m.Ephemeral.Seconds
		return nil, p.store.UpsertChat(ctx, store.ChatUpdate{JID: m.Chat, Type: m.ChatType, Ephemeral: &secs})
	}

	inserted, err := p.store.InsertMessage(ctx, m)
	if err != nil || !inserted {
		return nil, err // !inserted: redelivery of a message we already have
	}
	if m.Type == model.TypePoll && m.Poll != nil {
		if err := p.store.PutPoll(ctx, store.Poll{
			ID: m.ID, Chat: m.Chat, Sender: m.Sender, Question: m.Poll.Question,
			Options: m.Poll.Options, Selectable: int(m.Poll.SelectableCount), CreatedAt: m.Timestamp,
		}); err != nil {
			return nil, err
		}
	}
	if err := p.updateChat(ctx, m); err != nil {
		return nil, err
	}
	m.Status = model.StatusName(m.StatusInt)
	typ := evbus.MessageReceived
	if m.Source == model.SourceAPI {
		typ = evbus.MessageSent
	}
	if _, err := p.store.AppendEvent(ctx, store.NewEvent{Type: typ, Chat: m.Chat, Sender: m.Sender, FromMe: m.FromMe, Data: m}); err != nil {
		return nil, err
	}
	return m, nil
}

// afterStore runs once a new message is committed.
func (p *Processor) afterStore(m *model.Message) {
	if m.Media != nil && p.cfg.AutoDownloadMedia && m.Source == model.SourceLive && int64(m.Media.Size) <= p.cfg.MaxDownloadSize {
		p.media.Prefetch(m)
	}
	if p.cfg.AutoMarkRead && !m.FromMe && m.Source == model.SourceLive {
		go p.markRead(m)
	}
}

// Change is a modification of an existing message — a reaction, edit,
// deletion or poll vote — received from WhatsApp or made through the API.
type Change struct {
	WAID          string // ID of the protocol message carrying the change (for dedupe)
	Chat          string
	TargetID      string // message reacted to / edited / deleted, or the poll
	TargetSender  string
	Actor         string // who reacted, edited, deleted or voted
	FromMe        bool
	At            time.Time
	Emoji         string   // reaction ("" = removed)
	NewText       string   // edit
	ByAdmin       bool     // deletion by a group admin
	Options       []string // vote ("" = withdrawn)
	UnknownHashes []string // vote options that couldn't be decoded
}

// processedOnce marks the change's protocol message as processed; false
// means it was already applied (a redelivery).
func (p *Processor) processedOnce(ctx context.Context, kind string, c Change) (bool, error) {
	if c.WAID == "" {
		return true, nil
	}
	return p.store.MarkProcessed(ctx, kind+":"+c.Chat+":"+c.WAID)
}

// targetSender looks up the sender of a stored message.
func (p *Processor) targetSender(ctx context.Context, c Change) string {
	if c.TargetSender != "" {
		return c.TargetSender
	}
	if t, err := p.store.GetMessage(ctx, c.TargetID, c.Chat); err == nil {
		return t.Sender
	}
	return ""
}

func (p *Processor) applyReaction(ctx context.Context, c Change) (int64, error) {
	if first, err := p.processedOnce(ctx, "reaction", c); err != nil || !first {
		return 0, err
	}
	if err := p.store.PutReaction(ctx, c.Chat, c.TargetID, c.Actor, c.Emoji, c.At); err != nil {
		return 0, err
	}
	return p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.ReactionChanged, Chat: c.Chat, Sender: c.Actor, FromMe: c.FromMe,
		Data: model.ReactionChanged{
			MessageID: c.TargetID, Chat: c.Chat, Sender: c.Actor, Emoji: c.Emoji, Removed: c.Emoji == "",
			MessageSender: p.targetSender(ctx, c), ReactedAt: c.At,
		}})
}

func (p *Processor) applyEdit(ctx context.Context, c Change) (int64, error) {
	if first, err := p.processedOnce(ctx, "edit", c); err != nil || !first {
		return 0, err
	}
	data := model.MessageEdited{MessageID: c.TargetID, Chat: c.Chat, Sender: c.Actor, NewText: c.NewText, EditedAt: c.At}
	target, err := p.store.GetMessage(ctx, c.TargetID, c.Chat)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return 0, err
	}
	if target != nil {
		var newRaw []byte
		if target.Type == model.TypeText {
			newRaw = marshalRaw(&waE2E.Message{Conversation: &c.NewText})
		}
		if _, err := p.store.ApplyEdit(ctx, c.Chat, c.TargetID, c.NewText, newRaw); err != nil {
			return 0, err
		}
		target.Text = c.NewText
		if err := p.refreshPreview(ctx, c.Chat, c.TargetID, preview(target)); err != nil {
			return 0, err
		}
		if data.Message, err = p.store.GetMessage(ctx, c.TargetID, c.Chat); err != nil {
			return 0, err
		}
	}
	return p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.MessageEdited, Chat: c.Chat, Sender: c.Actor, FromMe: c.FromMe, Data: data})
}

func (p *Processor) applyRevoke(ctx context.Context, c Change) (int64, error) {
	if first, err := p.processedOnce(ctx, "revoke", c); err != nil || !first {
		return 0, err
	}
	data := model.MessageDeleted{MessageID: c.TargetID, Chat: c.Chat, Sender: c.Actor, MessageSender: p.targetSender(ctx, c), ByAdmin: c.ByAdmin, DeletedAt: c.At}
	if _, err := p.store.ApplyRevoke(ctx, c.Chat, c.TargetID); err != nil {
		return 0, err
	}
	if err := p.refreshPreview(ctx, c.Chat, c.TargetID, "🚫 This message was deleted"); err != nil {
		return 0, err
	}
	return p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.MessageDeleted, Chat: c.Chat, Sender: c.Actor, FromMe: c.FromMe, Data: data})
}

func (p *Processor) applyVote(ctx context.Context, c Change) (int64, error) {
	if first, err := p.processedOnce(ctx, "vote", c); err != nil || !first {
		return 0, err
	}
	data := model.PollVoted{PollID: c.TargetID, Chat: c.Chat, Voter: c.Actor, SelectedOptions: c.Options, UnknownHashes: c.UnknownHashes, VotedAt: c.At}
	if data.SelectedOptions == nil {
		data.SelectedOptions = []string{}
	}
	if poll, err := p.store.GetPoll(ctx, c.TargetID); err == nil {
		data.Question = poll.Question
	}
	if len(c.UnknownHashes) == 0 {
		if err := p.store.PutVote(ctx, c.TargetID, c.Actor, data.SelectedOptions, c.At); err != nil {
			return 0, err
		}
	}
	return p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.PollVoted, Chat: c.Chat, Sender: c.Actor, FromMe: c.FromMe, Data: data})
}

// RecordChange applies a change made through the API (kind: reaction, edit,
// revoke or vote) and returns the event's sequence number.
func (p *Processor) RecordChange(ctx context.Context, kind string, c Change) (int64, error) {
	var seq int64
	err := p.store.InTx(ctx, func(ctx context.Context) error {
		var err error
		switch kind {
		case model.TypeReaction:
			seq, err = p.applyReaction(ctx, c)
		case model.TypeEdit:
			seq, err = p.applyEdit(ctx, c)
		case model.TypeRevoke:
			seq, err = p.applyRevoke(ctx, c)
		case model.TypePollVote:
			seq, err = p.applyVote(ctx, c)
		default:
			err = fmt.Errorf("unknown change kind %q", kind)
		}
		return err
	})
	return seq, err
}

// refreshPreview rewrites the chat-list preview when the chat's last
// message was edited or deleted.
func (p *Processor) refreshPreview(ctx context.Context, chat, targetID, text string) error {
	c, err := p.store.GetChat(ctx, chat)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	if c.LastMessage == nil || c.LastMessage.ID != targetID || c.LastMessageAt == nil {
		return nil
	}
	lm := *c.LastMessage
	lm.Preview = text
	return p.store.UpsertChat(ctx, store.ChatUpdate{JID: c.JID, LastMessage: &lm, LastMessageAt: *c.LastMessageAt})
}

func (p *Processor) updateChat(ctx context.Context, m *model.Message) error {
	chatJID, _ := types.ParseJID(m.Chat)
	u := store.ChatUpdate{JID: m.Chat, Type: m.ChatType, AltJID: p.takeAlt(chatJID)}
	u.LastMessage = &model.ChatLastMessage{ID: m.ID, Type: m.Type, Preview: preview(m), FromMe: m.FromMe, Sender: m.Sender}
	u.LastMessageAt = m.Timestamp
	if m.Source == model.SourceLive {
		if m.FromMe {
			u.ResetUnread = true
		} else {
			u.IncrementUnread = true
		}
	} else if m.Source == model.SourceAPI {
		u.ResetUnread = true
	}
	if m.ChatType == model.ChatUser && !m.FromMe && m.SenderName != "" {
		u.Name = m.SenderName
	}
	if m.ExpirationSecs > 0 {
		v := m.ExpirationSecs
		u.Ephemeral = &v
	}
	return p.store.UpsertChat(ctx, u)
}

// decryptVote resolves an encrypted poll vote to option names.
func (p *Processor) decryptVote(ctx context.Context, evt *events.Message, m *model.Message) {
	vote, err := p.m.Client().DecryptPollVote(ctx, evt)
	if err != nil {
		p.log.Debug().Err(err).Str("id", m.ID).Msg("Decrypting poll vote failed")
		m.PollVote.UnknownHashes = []string{"undecryptable"}
		return
	}
	hashes := vote.GetSelectedOptions()
	poll, err := p.store.GetPoll(ctx, m.TargetID)
	if err != nil {
		for _, h := range hashes {
			m.PollVote.UnknownHashes = append(m.PollVote.UnknownHashes, hex.EncodeToString(h))
		}
		return
	}
	byHash := map[string]string{}
	for i, h := range whatsmeow.HashPollOptions(poll.Options) {
		byHash[string(h)] = poll.Options[i]
	}
	for _, h := range hashes {
		if name, ok := byHash[string(h)]; ok {
			m.PollVote.SelectedOptions = append(m.PollVote.SelectedOptions, name)
		} else {
			m.PollVote.UnknownHashes = append(m.PollVote.UnknownHashes, hex.EncodeToString(h))
		}
	}
}

func (p *Processor) handleReceipt(ctx context.Context, evt *events.Receipt) bool {
	r := p.resolver()
	chat := r.CanonicalChat(ctx, evt.Chat).String()
	var status int
	switch evt.Type {
	case types.ReceiptTypeDelivered:
		if evt.IsFromMe {
			return true // delivered to one of our own devices
		}
		status = model.StatusDelivered
	case types.ReceiptTypeRead:
		status = model.StatusRead
	case types.ReceiptTypePlayed:
		status = model.StatusPlayed
	case types.ReceiptTypeReadSelf, types.ReceiptTypePlayedSelf:
		// We read these messages on another device (e.g. the phone).
		_ = p.store.UpsertChat(ctx, store.ChatUpdate{JID: chat, ResetUnread: true})
		return true
	default:
		return true
	}
	if len(evt.MessageIDs) == 0 {
		return true
	}
	participant, _ := r.canonicalUser(ctx, evt.Sender, evt.SenderAlt)
	ids := make([]string, len(evt.MessageIDs))
	copy(ids, evt.MessageIDs)
	err := p.store.InTx(ctx, func(ctx context.Context) error {
		key := fmt.Sprintf("receipt:%s:%s:%d:%s:%d", chat, participant, status, ids[0], evt.Timestamp.Unix())
		if first, err := p.store.MarkProcessed(ctx, key); err != nil || !first {
			return err
		}
		// Only receipts for messages we sent and still store are interesting;
		// reactions, edits and deletions get receipts of their own too.
		ids, err := p.store.OutgoingIDs(ctx, chat, ids)
		if err != nil || len(ids) == 0 {
			return err
		}
		if err := p.store.UpdateStatus(ctx, chat, ids, status); err != nil {
			return err
		}
		if err := p.store.AddReceipt(ctx, chat, participant.String(), ids, status, evt.Timestamp); err != nil {
			return err
		}
		_, err = p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.ReceiptUpdated, Chat: chat, Sender: participant.String(),
			Data: model.ReceiptUpdated{Chat: chat, MessageIDs: ids, Status: model.StatusName(status), Participant: participant.String(), At: evt.Timestamp}})
		return err
	})
	if err != nil {
		p.log.Error().Err(err).Msg("Storing receipt failed; asking WhatsApp to redeliver")
		return false
	}
	return true
}

func (p *Processor) handleHistorySync(ctx context.Context, evt *events.HistorySync) {
	cli := p.m.Client()
	r := p.resolver()
	convs := evt.Data.GetConversations()
	stored := 0
	for _, conv := range convs {
		rawJID, err := types.ParseJID(conv.GetID())
		if err != nil {
			continue
		}
		if p.cfg.IgnoreStatus && rawJID == types.StatusBroadcastJID {
			continue
		}
		canonical, alt := rawJID.ToNonAD(), types.EmptyJID
		if rawJID.Server == types.HiddenUserServer {
			alt = rawJID
			if pn, err := types.ParseJID(conv.GetPnJID()); err == nil && pn.Server == types.DefaultUserServer {
				canonical = pn.ToNonAD()
			} else {
				canonical = r.PN(ctx, rawJID)
			}
		} else if lid, err := types.ParseJID(conv.GetLidJID()); err == nil && lid.Server == types.HiddenUserServer {
			alt = lid.ToNonAD()
		}
		u := store.ChatUpdate{JID: canonical.String(), Type: ChatTypeOf(canonical), Name: conv.GetName()}
		if !alt.IsEmpty() && alt != canonical {
			u.AltJID = alt.String()
		}
		if u.Name == "" && u.Type == model.ChatUser {
			u.Name = conv.GetDisplayName()
		}
		unread := int(conv.GetUnreadCount())
		u.Unread = &unread
		ts := conv.GetConversationTimestamp()
		if ts == 0 {
			ts = conv.GetLastMsgTimestamp()
		}
		if ts > 0 {
			u.LastMessageAt = time.Unix(int64(ts), 0)
		}
		if exp := conv.GetEphemeralExpiration(); exp > 0 {
			u.Ephemeral = &exp
		}
		if conv.ReadOnly != nil {
			ro := conv.GetReadOnly()
			u.ReadOnly = &ro
		}

		var newest *model.Message
		for _, hm := range conv.GetMessages() {
			webMsg := hm.GetMessage()
			if webMsg == nil {
				continue
			}
			msgEvt, err := cli.ParseWebMessage(rawJID, webMsg)
			if err != nil {
				continue
			}
			mm, err := p.convertMessage(ctx, msgEvt, model.SourceHistory)
			if err != nil || !model.ContentTypes[mm.Type] {
				continue
			}
			if newest == nil || mm.Timestamp.After(newest.Timestamp) {
				newest = mm
			}
			if mm.Type == model.TypePoll && mm.Poll != nil {
				// Keep poll definitions so later votes can be decoded.
				_ = p.store.PutPoll(ctx, store.Poll{ID: mm.ID, Chat: mm.Chat, Sender: mm.Sender, Question: mm.Poll.Question,
					Options: mm.Poll.Options, Selectable: int(mm.Poll.SelectableCount), CreatedAt: mm.Timestamp})
			}
			if p.cfg.StoreHistory {
				// History is state for queries and replies, not new activity:
				// no events are appended for it.
				mm.RawProto = marshalRaw(msgEvt.Message)
				if inserted, err := p.store.InsertMessage(ctx, mm); err == nil && inserted {
					stored++
				}
			}
		}
		if newest != nil {
			u.LastMessage = &model.ChatLastMessage{ID: newest.ID, Type: newest.Type, Preview: preview(newest), FromMe: newest.FromMe, Sender: newest.Sender}
			if newest.Timestamp.After(u.LastMessageAt) {
				u.LastMessageAt = newest.Timestamp
			}
		}
		if err := p.store.UpsertChat(ctx, u); err != nil {
			p.log.Warn().Err(err).Str("chat", u.JID).Msg("Storing chat from history sync failed")
		}
	}
	p.log.Info().
		Str("type", evt.Data.GetSyncType().String()).
		Int("conversations", len(convs)).
		Int("messages_stored", stored).
		Msg("Processed history sync")
}

// syncGroups refreshes metadata of all joined groups (at most every 10 min
// unless forced).
func (p *Processor) syncGroups(force bool) {
	p.groupsMu.Lock()
	if !force && time.Since(p.lastGroupSync) < 10*time.Minute {
		p.groupsMu.Unlock()
		return
	}
	p.lastGroupSync = time.Now()
	p.groupsMu.Unlock()

	time.Sleep(2 * time.Second) // let the connection settle
	cli, err := p.m.ReadyClient()
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	groups, err := cli.GetJoinedGroups(ctx)
	if err != nil {
		p.log.Warn().Err(err).Msg("Fetching joined groups failed")
		return
	}
	for _, g := range groups {
		if err := p.storeGroup(ctx, g); err != nil {
			p.log.Warn().Err(err).Msg("Storing group failed")
		}
	}
	p.log.Info().Int("groups", len(groups)).Msg("Synced group metadata")
}

// storeGroup caches group info and updates the chat row (joining the
// transaction in ctx, if any).
func (p *Processor) storeGroup(ctx context.Context, g *types.GroupInfo) error {
	p.groupsMu.Lock()
	p.groups[g.JID] = g
	p.groupsMu.Unlock()
	u := store.ChatUpdate{JID: g.JID.String(), Type: model.ChatGroup, Name: g.Name, Group: p.groupSummary(g)}
	eph := uint32(0)
	if g.IsEphemeral {
		eph = g.DisappearingTimer
	}
	u.Ephemeral = &eph
	if !g.GroupCreated.IsZero() {
		u.LastMessageAt = g.GroupCreated
	}
	return p.store.UpsertChat(ctx, u)
}

func (p *Processor) groupSummary(g *types.GroupInfo) *model.GroupSummary {
	own, ownLID := p.m.OwnJID(), p.m.OwnLID()
	s := &model.GroupSummary{
		Topic:            g.Topic,
		ParticipantCount: len(g.Participants),
		Announce:         g.IsAnnounce,
		Locked:           g.IsLocked,
		IsCommunity:      g.IsParent,
	}
	if s.ParticipantCount == 0 {
		s.ParticipantCount = g.ParticipantCount
	}
	if !g.LinkedParentJID.IsEmpty() {
		s.ParentJID = g.LinkedParentJID.String()
	}
	for _, part := range g.Participants {
		if part.JID.User == own.User || part.PhoneNumber.User == own.User || (!ownLID.IsEmpty() && (part.JID.User == ownLID.User || part.LID.User == ownLID.User)) {
			s.IsAdmin = part.IsAdmin || part.IsSuperAdmin
			break
		}
	}
	return s
}

// GroupInfo returns cached group info, fetching it if needed.
func (p *Processor) GroupInfo(ctx context.Context, jid types.JID, maxAge time.Duration) (*types.GroupInfo, error) {
	p.groupsMu.RLock()
	g := p.groups[jid]
	p.groupsMu.RUnlock()
	if g != nil && maxAge > 0 {
		return g, nil
	}
	cli, err := p.m.ReadyClient()
	if err != nil {
		if g != nil {
			return g, nil
		}
		return nil, err
	}
	g, err = cli.GetGroupInfo(ctx, jid)
	if err != nil {
		return nil, err
	}
	if err := p.storeGroup(ctx, g); err != nil {
		p.log.Warn().Err(err).Msg("Storing group failed")
	}
	return g, nil
}

func (p *Processor) refreshGroupLater(jid types.JID) {
	p.refreshMu.Lock()
	if p.refreshing[jid] {
		p.refreshMu.Unlock()
		return
	}
	p.refreshing[jid] = true
	p.refreshMu.Unlock()
	go func() {
		time.Sleep(3 * time.Second)
		p.refreshMu.Lock()
		delete(p.refreshing, jid)
		p.refreshMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := p.GroupInfo(ctx, jid, 0); err != nil {
			p.log.Debug().Err(err).Str("group", jid.String()).Msg("Refreshing group info failed")
		}
	}()
}

func (p *Processor) handleGroupInfo(ctx context.Context, evt *events.GroupInfo) bool {
	r := p.resolver()
	group := evt.JID.ToNonAD().String()
	actor := ""
	if evt.Sender != nil {
		alt := types.EmptyJID
		if evt.SenderPN != nil {
			alt = *evt.SenderPN
		}
		a, _ := r.canonicalUser(ctx, *evt.Sender, alt)
		actor = a.String()
	}
	fromMe := actor != "" && actor == p.m.OwnJID().String()
	at := evt.Timestamp
	if at.IsZero() {
		at = time.Now()
	}
	jids := func(list []types.JID) []string {
		out := make([]string, 0, len(list))
		for _, j := range list {
			out = append(out, r.PN(ctx, j).String())
		}
		sort.Strings(out)
		return out
	}
	var participantChanges []model.GroupParticipantsChanged
	addParts := func(action string, list []types.JID, reason string) {
		if len(list) > 0 {
			participantChanges = append(participantChanges, model.GroupParticipantsChanged{
				Group: group, Action: action, Participants: jids(list), Actor: actor, Reason: reason, At: at,
			})
		}
	}
	addParts("join", evt.Join, evt.JoinReason)
	addParts("leave", evt.Leave, "")
	addParts("promote", evt.Promote, "")
	addParts("demote", evt.Demote, "")

	var ch model.GroupChanges
	changed := false
	var ephemeral *uint32
	if evt.Name != nil {
		ch.Subject, changed = &evt.Name.Name, true
	}
	if evt.Topic != nil {
		ch.Description, changed = &evt.Topic.Topic, true
	}
	if evt.Announce != nil {
		ch.Announce, changed = &evt.Announce.IsAnnounce, true
	}
	if evt.Locked != nil {
		ch.Locked, changed = &evt.Locked.IsLocked, true
	}
	if evt.MembershipApprovalMode != nil {
		ch.JoinApproval, changed = &evt.MembershipApprovalMode.IsJoinApprovalRequired, true
	}
	if evt.Ephemeral != nil {
		secs := uint32(0)
		if evt.Ephemeral.IsEphemeral {
			secs = evt.Ephemeral.DisappearingTimer
		}
		ch.EphemeralSeconds, ephemeral, changed = &secs, &secs, true
	}
	if evt.NewInviteLink != nil {
		ch.InviteLinkReset, changed = true, true
	}
	if evt.Delete != nil {
		ch.Deleted, changed = true, true
	}
	if evt.Suspended || evt.Unsuspended {
		s := evt.Suspended
		ch.Suspended, changed = &s, true
	}
	if len(participantChanges) == 0 && !changed {
		return true
	}

	payload, _ := json.Marshal(struct {
		P []model.GroupParticipantsChanged
		C model.GroupChanges
	}{participantChanges, ch})
	key := systemID("group", group, actor, at.String(), string(payload))
	err := p.store.InTx(ctx, func(ctx context.Context) error {
		if first, err := p.store.MarkProcessed(ctx, key); err != nil || !first {
			return err
		}
		if ch.Subject != nil || ephemeral != nil {
			u := store.ChatUpdate{JID: group, Type: model.ChatGroup, Ephemeral: ephemeral}
			if ch.Subject != nil {
				u.Name = *ch.Subject
			}
			if err := p.store.UpsertChat(ctx, u); err != nil {
				return err
			}
		}
		for _, pc := range participantChanges {
			if _, err := p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.GroupParticipantsChanged, Chat: group, Sender: actor, FromMe: fromMe, Data: pc}); err != nil {
				return err
			}
		}
		if changed {
			if _, err := p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.GroupUpdated, Chat: group, Sender: actor, FromMe: fromMe,
				Data: model.GroupUpdated{Group: group, Actor: actor, At: at, Changes: ch}}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		p.log.Error().Err(err).Msg("Storing group change failed; asking WhatsApp to redeliver")
		return false
	}
	if len(participantChanges) > 0 || ch.Description != nil || ch.Announce != nil || ch.Locked != nil {
		p.refreshGroupLater(evt.JID.ToNonAD())
	}
	return true
}

func (p *Processor) handleJoinedGroup(ctx context.Context, evt *events.JoinedGroup) bool {
	g := evt.GroupInfo
	action := "added"
	if evt.Type == "new" {
		action = "created"
	} else if evt.Reason == "invite" {
		action = "joined_via_link"
	}
	actor := ""
	if evt.Sender != nil {
		alt := types.EmptyJID
		if evt.SenderPN != nil {
			alt = *evt.SenderPN
		}
		a, _ := p.resolver().canonicalUser(ctx, *evt.Sender, alt)
		actor = a.String()
	}
	at := time.Now()
	if evt.Type == "new" && !g.GroupCreated.IsZero() {
		at = g.GroupCreated
	}
	group := g.JID.String()
	err := p.store.InTx(ctx, func(ctx context.Context) error {
		key := systemID("joined", group, action, string(evt.CreateKey), at.Truncate(time.Minute).String())
		if first, err := p.store.MarkProcessed(ctx, key); err != nil || !first {
			return err
		}
		if err := p.storeGroup(ctx, &g); err != nil {
			return err
		}
		_, err := p.store.AppendEvent(ctx, store.NewEvent{Type: evbus.GroupJoined, Chat: group, Sender: actor,
			FromMe: actor == "" || actor == p.m.OwnJID().String(),
			Data:   model.GroupJoined{Group: group, Name: g.Name, Action: action, Actor: actor, At: at}})
		return err
	})
	if err != nil {
		p.log.Error().Err(err).Msg("Storing joined group failed; asking WhatsApp to redeliver")
		return false
	}
	return true
}

func (p *Processor) markRead(m *model.Message) {
	cli, err := p.m.ReadyClient()
	if err != nil {
		return
	}
	chat, err1 := types.ParseJID(m.Chat)
	sender, err2 := types.ParseJID(m.Sender)
	if err1 != nil || err2 != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cli.MarkRead(ctx, []types.MessageID{m.ID}, time.Now(), chat, sender); err != nil {
		p.log.Debug().Err(err).Msg("Auto mark-read failed")
		return
	}
	_ = p.store.UpsertChat(ctx, store.ChatUpdate{JID: m.Chat, ResetUnread: true})
}

// chatName returns a display name for a chat (group subject or contact name).
func (p *Processor) chatName(ctx context.Context, chat, chatType string) string {
	if chatType == model.ChatUser {
		if name := p.contactName(ctx, chat); name != "" {
			return name
		}
	}
	if c, err := p.store.GetChat(ctx, chat); err == nil && c.Name != "" {
		return c.Name
	}
	if chatType == model.ChatGroup {
		jid, err := types.ParseJID(chat)
		if err == nil {
			p.groupsMu.RLock()
			g := p.groups[jid]
			p.groupsMu.RUnlock()
			if g != nil {
				return g.Name
			}
		}
	}
	return ""
}

// contactName returns the best known name for a user JID.
func (p *Processor) contactName(ctx context.Context, jid string) string {
	j, err := types.ParseJID(jid)
	if err != nil || (j.Server != types.DefaultUserServer && j.Server != types.HiddenUserServer) {
		return ""
	}
	cli := p.m.Client()
	if cli.Store.Contacts == nil {
		return ""
	}
	info, err := cli.Store.Contacts.GetContact(ctx, j)
	if err == nil && info.Found {
		if name := bestContactName(info); name != "" {
			return name
		}
	}
	if alt := p.resolver().LID(ctx, j); !alt.IsEmpty() && alt != j {
		if info, err := cli.Store.Contacts.GetContact(ctx, alt); err == nil && info.Found {
			return bestContactName(info)
		}
	}
	return ""
}

func bestContactName(c types.ContactInfo) string {
	for _, n := range []string{c.FullName, c.FirstName, c.PushName, c.BusinessName} {
		if n != "" {
			return n
		}
	}
	return ""
}

// systemID builds a deterministic key from the given parts.
func systemID(kind string, parts ...string) string {
	h := sha1.Sum([]byte(strings.Join(parts, "|")))
	return fmt.Sprintf("sys_%s_%s", kind, hex.EncodeToString(h[:])[:20])
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// ResolvePN maps a LID to its phone-number JID when known.
func (p *Processor) ResolvePN(ctx context.Context, j types.JID) types.JID {
	return p.resolver().PN(ctx, j)
}
