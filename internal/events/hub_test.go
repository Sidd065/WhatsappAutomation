package events

import (
	"testing"

	"whatsapp-automation/internal/model"
)

func TestFilterMatch(t *testing.T) {
	cases := []struct {
		filter Filter
		typ    string
		want   bool
	}{
		{nil, MessageReceived, true},
		{Filter{"*"}, SessionConnected, true},
		{Filter{"message.received"}, MessageReceived, true},
		{Filter{"message.received"}, MessageSent, false},
		{Filter{"message.*"}, MessageDeleted, true},
		{Filter{"message.*"}, ReactionChanged, false},
		{Filter{"group.*"}, GroupParticipantsChanged, true},
		{Filter{"session.*", "poll.voted"}, PollVoted, true},
	}
	for _, c := range cases {
		if got := c.filter.Match(c.typ); got != c.want {
			t.Errorf("%v.Match(%s) = %v, want %v", c.filter, c.typ, got, c.want)
		}
	}
}

func TestValidateFilter(t *testing.T) {
	if err := ValidateFilter([]string{"message.*", "receipt.updated", "*"}, false); err != nil {
		t.Errorf("valid filter rejected: %v", err)
	}
	if err := ValidateFilter([]string{"mesage.received"}, false); err == nil {
		t.Error("typo should be rejected")
	}
	if err := ValidateFilter([]string{"presence"}, false); err == nil {
		t.Error("live-only types are not in the log")
	}
	if err := ValidateFilter([]string{"presence", "chat.presence"}, true); err != nil {
		t.Errorf("live types should be allowed for streams: %v", err)
	}
}

func TestHubDropsForSlowSubscribers(t *testing.T) {
	h := NewHub()
	fast, done1 := h.Subscribe(Filter{Presence}, 10)
	defer done1()
	slow, done2 := h.Subscribe(nil, 1)
	defer done2()
	for i := 0; i < 3; i++ {
		h.Publish(model.Event{Type: Presence})
	}
	h.Publish(model.Event{Type: ChatPresence})
	if len(fast.C) != 3 {
		t.Errorf("fast subscriber got %d events, want 3 (typing filtered out)", len(fast.C))
	}
	if slow.Dropped() != 3 {
		t.Errorf("slow subscriber dropped %d, want 3", slow.Dropped())
	}
	if ev := <-fast.C; ev.Timestamp.IsZero() || ev.ID != 0 {
		t.Errorf("live events get a timestamp and no log id: %+v", ev)
	}
}
