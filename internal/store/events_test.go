package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"whatsapp-automation/internal/model"
)

func appendN(t *testing.T, s *Store, evs ...NewEvent) []int64 {
	t.Helper()
	var seqs []int64
	for _, e := range evs {
		seq, err := s.AppendEvent(context.Background(), e)
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, seq)
	}
	return seqs
}

func TestAppendAndRead(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	if head, _ := s.Head(ctx); head != 0 {
		t.Fatalf("empty log head = %d", head)
	}
	seqs := appendN(t, s,
		NewEvent{Type: "message.received", Chat: "a@s.whatsapp.net", Sender: "a@s.whatsapp.net", Data: map[string]string{"text": "hi"}},
		NewEvent{Type: "message.sent", Chat: "a@s.whatsapp.net", Sender: "me@s.whatsapp.net", FromMe: true, Data: map[string]string{"text": "yo"}},
		NewEvent{Type: "session.connected", Data: map[string]string{}},
	)
	if seqs[0] != 1 || seqs[1] != 2 || seqs[2] != 3 {
		t.Fatalf("sequence numbers: %v", seqs)
	}
	res, err := s.ReadEvents(ctx, 0, EventFilter{}, 10)
	if err != nil || len(res.Events) != 3 || res.HasMore || res.Next != 3 {
		t.Fatalf("read all: %+v err=%v", res, err)
	}
	ev := res.Events[1]
	var data map[string]string
	if err := json.Unmarshal(ev.Data, &data); err != nil || data["text"] != "yo" || !ev.FromMe || ev.Sender != "me@s.whatsapp.net" || ev.Timestamp.IsZero() {
		t.Fatalf("event round trip: %+v (%s)", ev, ev.Data)
	}
	page, _ := s.ReadEvents(ctx, 0, EventFilter{}, 2)
	if len(page.Events) != 2 || !page.HasMore || page.Next != 2 {
		t.Fatalf("limited page: %+v", page)
	}
	if one, err := s.GetEvent(ctx, 2); err != nil || one.Type != "message.sent" {
		t.Fatalf("get event: %+v %v", one, err)
	}
	if _, err := s.GetEvent(ctx, 99); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing event: %v", err)
	}
}

func TestFiltersAndScanCursor(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	appendN(t, s,
		NewEvent{Type: "message.received", Chat: "a", Sender: "a"},
		NewEvent{Type: "receipt.updated", Chat: "a", Sender: "a"},
		NewEvent{Type: "message.sent", Chat: "b", Sender: "me", FromMe: true},
		NewEvent{Type: "message.received", Chat: "b", Sender: "x"},
		NewEvent{Type: "session.connected"},
	)
	notMe := false
	cases := []struct {
		name string
		f    EventFilter
		want []int64
	}{
		{"exact type", EventFilter{Types: []string{"message.received"}}, []int64{1, 4}},
		{"prefix", EventFilter{Types: []string{"message.*"}}, []int64{1, 3, 4}},
		{"star wins", EventFilter{Types: []string{"message.sent", "*"}}, []int64{1, 2, 3, 4, 5}},
		{"chat", EventFilter{Chats: []string{"b"}}, []int64{3, 4}},
		{"sender", EventFilter{Senders: []string{"a", "x"}}, []int64{1, 2, 4}},
		{"from_me=false and type", EventFilter{Types: []string{"message.*"}, FromMe: &notMe}, []int64{1, 4}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res, err := s.ReadEvents(ctx, 0, c.f, 10)
			if err != nil {
				t.Fatal(err)
			}
			var got []int64
			for _, e := range res.Events {
				got = append(got, e.ID)
			}
			if len(got) != len(c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("got %v want %v", got, c.want)
				}
			}
			if res.Next != 5 {
				t.Fatalf("a filtered read that returns everything it matched has scanned to the head; next=%d", res.Next)
			}
		})
	}
	// Nothing matches: next still advances to the head so consumers can ack past it.
	res, _ := s.ReadEvents(ctx, 0, EventFilter{Types: []string{"poll.voted"}}, 10)
	if len(res.Events) != 0 || res.Next != 5 {
		t.Fatalf("no matches: %+v", res)
	}
}

func TestTransactionAtomicityAndWakeup(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	signal := s.AppendSignal()
	boom := errors.New("boom")
	err := s.InTx(ctx, func(ctx context.Context) error {
		if _, err := s.AppendEvent(ctx, NewEvent{Type: "message.received"}); err != nil {
			return err
		}
		if _, err := s.InsertMessage(ctx, msg("M", "c", "c", model.TypeText, "x", false)); err != nil {
			return err
		}
		select {
		case <-signal:
			t.Error("readers must not be woken before commit")
		default:
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("InTx error = %v", err)
	}
	if res, _ := s.ReadEvents(ctx, 0, EventFilter{}, 10); len(res.Events) != 0 {
		t.Fatal("rolled-back event is visible")
	}
	if _, err := s.GetMessage(ctx, "M", ""); !errors.Is(err, ErrNotFound) {
		t.Fatal("rolled-back message is visible")
	}
	select {
	case <-signal:
		t.Fatal("a rollback must not wake readers")
	default:
	}

	err = s.InTx(ctx, func(ctx context.Context) error {
		// Nested InTx joins the outer transaction.
		return s.InTx(ctx, func(ctx context.Context) error {
			_, err := s.AppendEvent(ctx, NewEvent{Type: "message.received"})
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("commit did not wake readers")
	}
}

func TestMarkProcessed(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	if first, err := s.MarkProcessed(ctx, "reaction:c:ID1"); err != nil || !first {
		t.Fatalf("first: %v %v", first, err)
	}
	if first, err := s.MarkProcessed(ctx, "reaction:c:ID1"); err != nil || first {
		t.Fatalf("redelivery should be detected: %v %v", first, err)
	}
}

func TestPruneEvents(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	appendN(t, s, NewEvent{Type: "a"}, NewEvent{Type: "a"}, NewEvent{Type: "a"}, NewEvent{Type: "a"})
	// Without consumers, nothing is pruned before it expires.
	if n, err := s.PruneEvents(ctx); err != nil || n != 0 {
		t.Fatalf("prune without consumers: %d %v", n, err)
	}
	// With consumers, everything all of them acknowledged goes.
	if _, _, err := s.PutConsumer(ctx, ConsumerConfig{Name: "c1"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutConsumer(ctx, ConsumerConfig{Name: "c2"}, 0); err != nil {
		t.Fatal(err)
	}
	_, _ = s.AckCursor(ctx, "c1", 3)
	_, _ = s.AckCursor(ctx, "c2", 2)
	if n, err := s.PruneEvents(ctx); err != nil || n != 2 {
		t.Fatalf("prune acked by all: %d %v", n, err)
	}
	if oldest, _ := s.OldestSeq(ctx); oldest != 3 {
		t.Fatalf("oldest after prune = %d", oldest)
	}
	// Expired events go regardless of consumers; the head keeps counting.
	if _, err := s.db.Exec(`UPDATE events SET expires_at = 1`); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PruneEvents(ctx); err != nil || n != 2 {
		t.Fatalf("prune expired: %d %v", n, err)
	}
	seq := appendN(t, s, NewEvent{Type: "a"})[0]
	if seq != 5 {
		t.Fatalf("sequence numbers must not be reused after pruning: got %d", seq)
	}
}
