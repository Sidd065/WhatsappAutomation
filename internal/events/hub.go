// Package events defines the event types of the durable log and the
// in-process hub for live-only events (presence, typing).
package events

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"whatsapp-automation/internal/model"
)

// Event types recorded in the durable log.
const (
	MessageReceived          = "message.received" // new message from someone else, or sent from another of your devices
	MessageSent              = "message.sent"     // sent through this API
	MessageEdited            = "message.edited"
	MessageDeleted           = "message.deleted" // deleted for everyone
	ReactionChanged          = "reaction.changed"
	PollVoted                = "poll.voted"
	ReceiptUpdated           = "receipt.updated"
	GroupParticipantsChanged = "group.participants_changed"
	GroupUpdated             = "group.updated"
	GroupJoined              = "group.joined"
	SessionConnected         = "session.connected"
	SessionDisconnected      = "session.disconnected"
	SessionLoggedOut         = "session.logged_out"
	SessionPaired            = "session.paired"
)

// Live-only event types: streamed over SSE as they happen, never stored.
const (
	Presence             = "presence"
	ChatPresence         = "chat.presence" // typing / recording
	MessageUndecryptable = "message.undecryptable"
)

var LogTypes = []string{
	MessageReceived, MessageSent, MessageEdited, MessageDeleted, ReactionChanged, PollVoted, ReceiptUpdated,
	GroupParticipantsChanged, GroupUpdated, GroupJoined,
	SessionConnected, SessionDisconnected, SessionLoggedOut, SessionPaired,
}

var LiveTypes = []string{Presence, ChatPresence, MessageUndecryptable}

// Filter matches event types. Entries are exact types ("message.sent"),
// prefixes ending in "*" ("message.*", "group.*") or "*" for everything.
// An empty filter matches everything.
type Filter []string

func (f Filter) Match(eventType string) bool {
	if len(f) == 0 {
		return true
	}
	for _, p := range f {
		if p == "*" || p == eventType || (strings.HasSuffix(p, "*") && strings.HasPrefix(eventType, strings.TrimSuffix(p, "*"))) {
			return true
		}
	}
	return false
}

// ValidateFilter rejects entries that can't match any known type (typos).
// allowLive controls whether live-only types are acceptable.
func ValidateFilter(f []string, allowLive bool) error {
	known := LogTypes
	if allowLive {
		known = append(append([]string{}, LogTypes...), LiveTypes...)
	}
	for _, p := range f {
		ok := false
		for _, t := range known {
			if (Filter{p}).Match(t) {
				ok = true
				break
			}
		}
		if !ok {
			return fmt.Errorf("unknown event type %q (known: %s; prefixes like message.* and * work too)", p, strings.Join(known, ", "))
		}
	}
	return nil
}

// Hub fans out live-only events to subscribers (the SSE stream).
type Hub struct {
	mu     sync.RWMutex
	subs   map[uint64]*Subscription
	nextID uint64
}

type Subscription struct {
	C       chan model.Event
	filter  Filter
	mu      sync.Mutex
	dropped uint64
}

func (s *Subscription) Dropped() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropped
}

func NewHub() *Hub { return &Hub{subs: map[uint64]*Subscription{}} }

// Subscribe registers a subscriber with a buffered channel. Events are
// dropped (and counted) for subscribers that fall behind.
func (h *Hub) Subscribe(filter Filter, buffer int) (*Subscription, func()) {
	sub := &Subscription{C: make(chan model.Event, buffer), filter: filter}
	h.mu.Lock()
	h.nextID++
	id := h.nextID
	h.subs[id] = sub
	h.mu.Unlock()
	var once sync.Once
	return sub, func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs, id)
			h.mu.Unlock()
		})
	}
}

// Publish delivers a live-only event to matching subscribers.
func (h *Hub) Publish(evt model.Event) {
	if evt.Timestamp.IsZero() {
		evt.Timestamp = time.Now()
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, sub := range h.subs {
		if !sub.filter.Match(evt.Type) {
			continue
		}
		select {
		case sub.C <- evt:
		default:
			sub.mu.Lock()
			sub.dropped++
			sub.mu.Unlock()
		}
	}
}
