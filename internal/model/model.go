// Package model holds the JSON shapes shared by the store, the WhatsApp event
// handler, webhooks and the REST API.
package model

import (
	"encoding/json"
	"time"
)

// Message types. Messages stored in the message table are always one of the
// ContentTypes; reactions, edits, deletions and votes are converted into
// events that update other state instead.
const (
	TypeText        = "text"
	TypeImage       = "image"
	TypeVideo       = "video"
	TypeAudio       = "audio"
	TypeVoice       = "voice" // push-to-talk voice note
	TypeDocument    = "document"
	TypeSticker     = "sticker"
	TypeLocation    = "location"
	TypeLiveLoc     = "live_location"
	TypeContact     = "contact" // one or more vCards
	TypePoll        = "poll"
	TypeButtonReply = "button_reply"
	TypeEvent       = "event" // WhatsApp calendar event
	TypeUnknown     = "unknown"

	// Conversion-only types: these never become message rows.
	TypePollVote  = "poll_vote"
	TypeReaction  = "reaction"
	TypeEdit      = "edit"
	TypeRevoke    = "revoke"
	TypeEphemeral = "ephemeral_setting"
)

// Chat types.
const (
	ChatUser       = "user"
	ChatGroup      = "group"
	ChatBroadcast  = "broadcast"
	ChatStatus     = "status"
	ChatNewsletter = "newsletter"
)

// Message sources.
const (
	SourceLive    = "whatsapp" // received from WhatsApp (incoming, or sent from another of your devices)
	SourceHistory = "history"  // from the initial history sync
	SourceAPI     = "api"      // sent through this server
)

// Delivery status of outgoing messages, ordered by progress.
const (
	StatusFailed    = -1
	StatusNone      = 0
	StatusSent      = 1
	StatusDelivered = 2
	StatusRead      = 3
	StatusPlayed    = 4
)

func StatusName(s int) string {
	switch s {
	case StatusFailed:
		return "failed"
	case StatusSent:
		return "sent"
	case StatusDelivered:
		return "delivered"
	case StatusRead:
		return "read"
	case StatusPlayed:
		return "played"
	}
	return ""
}

// ContentTypes are message types that represent new visible content (as
// opposed to reactions, edits, revocations and votes that modify others).
var ContentTypes = map[string]bool{
	TypeText: true, TypeImage: true, TypeVideo: true, TypeAudio: true, TypeVoice: true,
	TypeDocument: true, TypeSticker: true, TypeLocation: true, TypeLiveLoc: true,
	TypeContact: true, TypePoll: true, TypeButtonReply: true, TypeEvent: true, TypeUnknown: true,
}

type Message struct {
	ID          string `json:"id"`
	Chat        string `json:"chat"`
	ChatType    string `json:"chat_type"`
	ChatName    string `json:"chat_name,omitempty"`
	Sender      string `json:"sender"`
	SenderPhone string `json:"sender_phone,omitempty"`
	SenderLID   string `json:"sender_lid,omitempty"`
	SenderName  string `json:"sender_name,omitempty"`
	// Addressing is "lid" when WhatsApp addressed this message by LID rather
	// than phone number (newer groups and DMs).
	Addressing string    `json:"addressing,omitempty"`
	FromMe     bool      `json:"from_me"`
	Timestamp  time.Time `json:"timestamp"`
	Type       string    `json:"type"`
	Subtype    string    `json:"subtype,omitempty"`
	Text       string    `json:"text,omitempty"`

	Media       *Media         `json:"media,omitempty"`
	Location    *Location      `json:"location,omitempty"`
	Contacts    []Contact      `json:"contacts,omitempty"`
	Poll        *Poll          `json:"poll,omitempty"`
	ButtonReply *ButtonReply   `json:"button_reply,omitempty"`
	Event       *CalendarEvent `json:"event,omitempty"`

	Quoted      *Quoted  `json:"quoted,omitempty"`
	Mentions    []string `json:"mentions,omitempty"`
	IsForwarded bool     `json:"is_forwarded,omitempty"`
	IsViewOnce  bool     `json:"is_view_once,omitempty"`
	IsEphemeral bool     `json:"is_ephemeral,omitempty"`

	// Mutable state maintained by the store.
	Status    string            `json:"status,omitempty"`
	Edited    bool              `json:"edited,omitempty"`
	Revoked   bool              `json:"revoked,omitempty"`
	Reactions []ReactionSummary `json:"reactions,omitempty"`
	Source    string            `json:"source"`
	Received  time.Time         `json:"received_at"`
	Expires   time.Time         `json:"expires_at"`
	Raw       json.RawMessage   `json:"raw,omitempty"`

	// Conversion-only details of non-content messages (never stored as rows).
	PollVote  *PollVote  `json:"-"`
	Reaction  *Reaction  `json:"-"`
	Edit      *Edit      `json:"-"`
	Revoke    *Revoke    `json:"-"`
	Ephemeral *Ephemeral `json:"-"`

	// Internal fields (not serialized).
	Seq       int64  `json:"-"` // row id in the message table (pagination, media file names)
	TargetID  string `json:"-"` // message a reaction/edit/revoke/vote refers to
	StatusInt int    `json:"-"`
	RawProto  []byte `json:"-"` // serialized waE2E.Message
	MediaPath string `json:"-"`
	// Disappearing-message timer seen on this message (seconds).
	ExpirationSecs uint32 `json:"-"`
}

type Media struct {
	MimeType   string `json:"mime_type,omitempty"`
	FileName   string `json:"file_name,omitempty"`
	Size       uint64 `json:"size,omitempty"`
	Width      uint32 `json:"width,omitempty"`
	Height     uint32 `json:"height,omitempty"`
	Seconds    uint32 `json:"duration_seconds,omitempty"`
	PageCount  uint32 `json:"page_count,omitempty"`
	SHA256     string `json:"sha256,omitempty"`
	GIF        bool   `json:"gif,omitempty"`
	Animated   bool   `json:"animated,omitempty"`
	URL        string `json:"url,omitempty"` // API path to download the file
	Downloaded bool   `json:"downloaded"`
}

type Location struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Name      string  `json:"name,omitempty"`
	Address   string  `json:"address,omitempty"`
	URL       string  `json:"url,omitempty"`
	Live      bool    `json:"live,omitempty"`
	Accuracy  uint32  `json:"accuracy_meters,omitempty"`
	Caption   string  `json:"caption,omitempty"`
}

type Contact struct {
	Name   string   `json:"name"`
	Phones []string `json:"phones,omitempty"`
	VCard  string   `json:"vcard,omitempty"`
}

type Poll struct {
	Question        string   `json:"question"`
	Options         []string `json:"options"`
	SelectableCount uint32   `json:"selectable_count"`
}

type PollVote struct {
	PollID          string
	SelectedOptions []string
	// Hashes of options that could not be matched to a known poll.
	UnknownHashes []string
}

type Reaction struct {
	TargetID     string
	TargetSender string
	Emoji        string // empty means the reaction was removed
}

type ReactionSummary struct {
	Sender string    `json:"sender"`
	Emoji  string    `json:"emoji"`
	At     time.Time `json:"at"`
}

type Edit struct {
	TargetID string
	NewText  string
}

type Revoke struct {
	TargetID     string
	TargetSender string
	ByAdmin      bool
}

type Ephemeral struct {
	Seconds uint32 // 0 = disappearing messages turned off
}

type ButtonReply struct {
	ID          string `json:"id,omitempty"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
	Kind        string `json:"kind"` // button, list, template, interactive
}

type CalendarEvent struct {
	Name        string     `json:"name"`
	Description string     `json:"description,omitempty"`
	StartTime   *time.Time `json:"start_time,omitempty"`
	EndTime     *time.Time `json:"end_time,omitempty"`
	Location    *Location  `json:"location,omitempty"`
	JoinLink    string     `json:"join_link,omitempty"`
	Canceled    bool       `json:"canceled,omitempty"`
}

type Quoted struct {
	ID     string `json:"id"`
	Sender string `json:"sender,omitempty"`
	Chat   string `json:"chat,omitempty"`
	Type   string `json:"type,omitempty"`
	Text   string `json:"text,omitempty"`
}

type Receipt struct {
	Participant string    `json:"participant"`
	Status      string    `json:"status"`
	At          time.Time `json:"at"`
}

type Chat struct {
	JID              string           `json:"jid"`
	AltJID           string           `json:"alt_jid,omitempty"`
	Type             string           `json:"type"`
	Name             string           `json:"name,omitempty"`
	Phone            string           `json:"phone,omitempty"`
	LastMessageAt    *time.Time       `json:"last_message_at,omitempty"`
	LastMessage      *ChatLastMessage `json:"last_message,omitempty"`
	UnreadCount      int              `json:"unread_count"`
	Archived         bool             `json:"archived"`
	Pinned           bool             `json:"pinned"`
	MutedUntil       *time.Time       `json:"muted_until,omitempty"`
	EphemeralSeconds uint32           `json:"ephemeral_seconds,omitempty"`
	ReadOnly         bool             `json:"read_only,omitempty"`
	Group            *GroupSummary    `json:"group,omitempty"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

type ChatLastMessage struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Preview string `json:"preview,omitempty"`
	FromMe  bool   `json:"from_me"`
	Sender  string `json:"sender,omitempty"`
}

type GroupSummary struct {
	Topic            string `json:"topic,omitempty"`
	ParticipantCount int    `json:"participant_count,omitempty"`
	IsAdmin          bool   `json:"is_admin,omitempty"`
	Announce         bool   `json:"announce,omitempty"`
	Locked           bool   `json:"locked,omitempty"`
	IsCommunity      bool   `json:"is_community,omitempty"`
	ParentJID        string `json:"parent_jid,omitempty"`
}

// ---------------------------------------------------------------------------
// Event log

// Event is one entry of the durable event log, delivered identically by the
// events API, webhooks and the SSE stream. ID is the log sequence number:
// strictly increasing, so consumers can use it for ordering and dedupe.
// Live-only events (presence, typing) have no ID.
type Event struct {
	ID        int64           `json:"id,omitempty"`
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Chat      string          `json:"chat,omitempty"`
	Sender    string          `json:"sender,omitempty"`
	FromMe    bool            `json:"from_me"`
	Data      json.RawMessage `json:"data"`
	// Lease mode only.
	Attempt        int        `json:"attempt,omitempty"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
}

// MessageEdited is the data of message.edited.
type MessageEdited struct {
	MessageID string    `json:"message_id"`
	Chat      string    `json:"chat"`
	Sender    string    `json:"sender"`
	NewText   string    `json:"new_text"`
	EditedAt  time.Time `json:"edited_at"`
	// The updated message, when it is still in the message store.
	Message *Message `json:"message,omitempty"`
}

// MessageDeleted is the data of message.deleted (deleted for everyone).
type MessageDeleted struct {
	MessageID     string    `json:"message_id"`
	Chat          string    `json:"chat"`
	Sender        string    `json:"sender"` // who deleted it
	MessageSender string    `json:"message_sender,omitempty"`
	ByAdmin       bool      `json:"by_admin,omitempty"`
	DeletedAt     time.Time `json:"deleted_at"`
}

// ReactionChanged is the data of reaction.changed.
type ReactionChanged struct {
	MessageID     string    `json:"message_id"`
	Chat          string    `json:"chat"`
	Sender        string    `json:"sender"`
	Emoji         string    `json:"emoji"`
	Removed       bool      `json:"removed"`
	MessageSender string    `json:"message_sender,omitempty"`
	ReactedAt     time.Time `json:"reacted_at"`
}

// PollVoted is the data of poll.voted. An empty selection means the vote was
// withdrawn.
type PollVoted struct {
	PollID          string    `json:"poll_id"`
	Chat            string    `json:"chat"`
	Voter           string    `json:"voter"`
	Question        string    `json:"question,omitempty"`
	SelectedOptions []string  `json:"selected_options"`
	UnknownHashes   []string  `json:"unknown_option_hashes,omitempty"`
	VotedAt         time.Time `json:"voted_at"`
}

// ReceiptUpdated is the data of receipt.updated.
type ReceiptUpdated struct {
	Chat        string    `json:"chat"`
	MessageIDs  []string  `json:"message_ids"`
	Status      string    `json:"status"` // delivered, read, played
	Participant string    `json:"participant"`
	At          time.Time `json:"at"`
}

// GroupParticipantsChanged is the data of group.participants_changed.
type GroupParticipantsChanged struct {
	Group        string    `json:"group"`
	Action       string    `json:"action"` // join, leave, promote, demote
	Participants []string  `json:"participants"`
	Actor        string    `json:"actor,omitempty"`
	Reason       string    `json:"reason,omitempty"` // "invite" when joining via link
	At           time.Time `json:"at"`
}

// GroupUpdated is the data of group.updated.
type GroupUpdated struct {
	Group   string       `json:"group"`
	Actor   string       `json:"actor,omitempty"`
	At      time.Time    `json:"at"`
	Changes GroupChanges `json:"changes"`
}

type GroupChanges struct {
	Subject          *string `json:"subject,omitempty"`
	Description      *string `json:"description,omitempty"`
	Announce         *bool   `json:"announce,omitempty"`
	Locked           *bool   `json:"locked,omitempty"`
	JoinApproval     *bool   `json:"join_approval,omitempty"`
	EphemeralSeconds *uint32 `json:"ephemeral_seconds,omitempty"`
	InviteLinkReset  bool    `json:"invite_link_reset,omitempty"`
	Deleted          bool    `json:"deleted,omitempty"`
	Suspended        *bool   `json:"suspended,omitempty"`
}

// GroupJoined is the data of group.joined.
type GroupJoined struct {
	Group  string    `json:"group"`
	Name   string    `json:"name"`
	Action string    `json:"action"` // created, added, joined_via_link
	Actor  string    `json:"actor,omitempty"`
	At     time.Time `json:"at"`
}

// Consumer is a named reader of the event log with its own filters and
// acknowledged position.
type Consumer struct {
	Name         string     `json:"name"`
	Kind         string     `json:"kind"` // api, webhook
	Mode         string     `json:"mode"` // cursor, lease
	Types        []string   `json:"types"`
	Chats        []string   `json:"chats,omitempty"`
	Senders      []string   `json:"senders,omitempty"`
	FromMe       *bool      `json:"from_me,omitempty"`
	LeaseTimeout float64    `json:"lease_timeout_seconds,omitempty"`
	Cursor       int64      `json:"cursor"`
	Pending      int        `json:"pending"`
	InFlight     int        `json:"in_flight,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	LastAckAt    *time.Time `json:"last_ack_at,omitempty"`
	LastReadAt   *time.Time `json:"last_read_at,omitempty"`
}

type Webhook struct {
	ID        string        `json:"id"`
	URL       string        `json:"url"`
	Events    []string      `json:"events"`
	Chats     []string      `json:"chats,omitempty"`
	Senders   []string      `json:"senders,omitempty"`
	FromMe    *bool         `json:"from_me,omitempty"`
	Secret    string        `json:"-"`
	HasSecret bool          `json:"has_secret"`
	Enabled   bool          `json:"enabled"`
	FromEnv   bool          `json:"from_env,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
	Status    WebhookStatus `json:"status"`
}

// WebhookStatus is the delivery state of a webhook.
type WebhookStatus struct {
	State               string     `json:"state"`  // delivering, idle, retrying, disabled
	Cursor              int64      `json:"cursor"` // last delivered (or skipped) event id
	Pending             int        `json:"pending"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	FailingEventID      int64      `json:"failing_event_id,omitempty"`
	LastStatusCode      int        `json:"last_status_code,omitempty"`
	LastError           string     `json:"last_error,omitempty"`
	LastAttemptAt       *time.Time `json:"last_attempt_at,omitempty"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	NextRetryAt         *time.Time `json:"next_retry_at,omitempty"`
}
