package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func ids(t *testing.T, res ReadResult) []int64 {
	t.Helper()
	var out []int64
	for _, e := range res.Events {
		out = append(out, e.ID)
	}
	return out
}

func equal(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCursorConsumer(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	appendN(t, s, NewEvent{Type: "message.received", Chat: "a"}, NewEvent{Type: "receipt.updated", Chat: "a"})

	// Created at the head ("latest"): only events after creation are delivered.
	head, _ := s.Head(ctx)
	c, created, err := s.PutConsumer(ctx, ConsumerConfig{Name: "bot", Filter: EventFilter{Types: []string{"message.*"}}}, head)
	if err != nil || !created || c.Cursor != 2 || c.Pending != 0 || c.Mode != ModeCursor {
		t.Fatalf("create: %+v created=%v err=%v", c, created, err)
	}
	appendN(t, s,
		NewEvent{Type: "message.received", Chat: "a"}, // 3
		NewEvent{Type: "receipt.updated", Chat: "a"},  // 4 (filtered out)
		NewEvent{Type: "message.sent", Chat: "b"},     // 5
		NewEvent{Type: "receipt.updated", Chat: "b"},  // 6 (filtered out)
	)
	_, res, err := s.ReadForConsumer(ctx, "bot", 10)
	if err != nil || !equal(ids(t, res), []int64{3, 5}) || res.Next != 6 {
		t.Fatalf("read: %v next=%d err=%v", ids(t, res), res.Next, err)
	}
	// Reading doesn't move the cursor.
	if _, again, _ := s.ReadForConsumer(ctx, "bot", 10); !equal(ids(t, again), []int64{3, 5}) {
		t.Fatalf("re-read: %v", ids(t, again))
	}
	if c, _ := s.ConsumerWithStats(ctx, "bot"); c.Pending != 2 {
		t.Fatalf("pending = %d", c.Pending)
	}
	// Ack up to the scan position skips the filtered-out tail too.
	cursor, err := s.AckCursor(ctx, "bot", res.Next)
	if err != nil || cursor != 6 {
		t.Fatalf("ack: %d %v", cursor, err)
	}
	// Acks never move backwards or past the head.
	if cursor, _ := s.AckCursor(ctx, "bot", 1); cursor != 6 {
		t.Fatalf("backwards ack moved cursor to %d", cursor)
	}
	if cursor, _ := s.AckCursor(ctx, "bot", 1000); cursor != 6 {
		t.Fatalf("ack beyond head moved cursor to %d", cursor)
	}
	if c, _ := s.ConsumerWithStats(ctx, "bot"); c.Pending != 0 || c.LastAckAt == nil {
		t.Fatalf("after ack: %+v", c)
	}

	// Updating filters keeps the position.
	c, created, err = s.PutConsumer(ctx, ConsumerConfig{Name: "bot", Filter: EventFilter{Types: []string{"*"}, Chats: []string{"b"}}}, 0)
	if err != nil || created || c.Cursor != 6 || len(c.Chats) != 1 {
		t.Fatalf("update: %+v created=%v err=%v", c, created, err)
	}
	if _, _, err := s.PutConsumer(ctx, ConsumerConfig{Name: "bot", Kind: KindWebhook}, 0); err == nil {
		t.Fatal("changing a consumer's kind must fail")
	}

	// "earliest": everything still in the log.
	c, _, _ = s.PutConsumer(ctx, ConsumerConfig{Name: "replayer", Filter: EventFilter{Senders: []string{}}}, 0)
	if c.Pending != 6 {
		t.Fatalf("earliest consumer pending = %d", c.Pending)
	}

	if err := s.DeleteConsumer(ctx, "bot"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetConsumer(ctx, "bot"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted consumer still exists: %v", err)
	}
}

func TestLeaseConsumer(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	if _, _, err := s.PutConsumer(ctx, ConsumerConfig{Name: "workers", Mode: ModeLease, LeaseTimeout: time.Minute,
		Filter: EventFilter{Types: []string{"message.received"}}}, 0); err != nil {
		t.Fatal(err)
	}
	appendN(t, s,
		NewEvent{Type: "message.received"}, // 1
		NewEvent{Type: "receipt.updated"},  // 2 (filtered out)
		NewEvent{Type: "message.received"}, // 3
		NewEvent{Type: "message.received"}, // 4
	)
	if _, _, err := s.ReadForConsumer(ctx, "nobody", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown consumer: %v", err)
	}

	// Two workers claim disjoint events.
	w1, err := s.Claim(ctx, "workers", 2, 0)
	if err != nil || len(w1) != 2 || w1[0].ID != 1 || w1[1].ID != 3 || w1[0].Attempt != 1 || w1[0].LeaseExpiresAt == nil {
		t.Fatalf("worker 1 claim: %+v err=%v", w1, err)
	}
	w2, _ := s.Claim(ctx, "workers", 10, 0)
	if len(w2) != 1 || w2[0].ID != 4 {
		t.Fatalf("worker 2 claim: %+v", w2)
	}
	if none, _ := s.Claim(ctx, "workers", 10, 0); len(none) != 0 {
		t.Fatalf("everything is leased, got %+v", none)
	}
	if c, _ := s.ConsumerWithStats(ctx, "workers"); c.InFlight != 3 || c.Pending != 3 {
		t.Fatalf("stats while leased: in_flight=%d pending=%d", c.InFlight, c.Pending)
	}

	// Acking 3 (but not 1) can't move the cursor past 1.
	acked, cursor, err := s.AckLeased(ctx, "workers", []int64{3})
	if err != nil || acked != 1 || cursor != 0 {
		t.Fatalf("ack 3: acked=%d cursor=%d err=%v", acked, cursor, err)
	}
	// Acking 1 moves the cursor over 1, the filtered-out 2, and the acked 3.
	_, cursor, _ = s.AckLeased(ctx, "workers", []int64{1})
	if cursor != 3 {
		t.Fatalf("cursor after acking 1 = %d, want 3", cursor)
	}

	// Nack makes an event claimable again right away, with a higher attempt.
	if released, err := s.Nack(ctx, "workers", []int64{4}, 0); err != nil || released != 1 {
		t.Fatalf("nack: %d %v", released, err)
	}
	again, _ := s.Claim(ctx, "workers", 10, 0)
	if len(again) != 1 || again[0].ID != 4 || again[0].Attempt != 2 {
		t.Fatalf("redelivery after nack: %+v", again)
	}
	// A nack with a delay hides the event until the delay passes.
	_, _ = s.Nack(ctx, "workers", []int64{4}, time.Hour)
	if hidden, _ := s.Claim(ctx, "workers", 10, 0); len(hidden) != 0 {
		t.Fatalf("delayed nack redelivered early: %+v", hidden)
	}
	_, _ = s.Nack(ctx, "workers", []int64{4}, 0)

	// Expired leases are redelivered.
	short, _ := s.Claim(ctx, "workers", 10, 30*time.Millisecond)
	if len(short) != 1 || short[0].ID != 4 {
		t.Fatalf("claim with short lease: %+v", short)
	}
	time.Sleep(60 * time.Millisecond)
	expired, _ := s.Claim(ctx, "workers", 10, 0)
	if len(expired) != 1 || expired[0].ID != 4 || expired[0].Attempt != 4 {
		t.Fatalf("redelivery after lease timeout: %+v", expired)
	}
	_, cursor, _ = s.AckLeased(ctx, "workers", []int64{4})
	if cursor != 4 {
		t.Fatalf("final cursor = %d", cursor)
	}
	if c, _ := s.ConsumerWithStats(ctx, "workers"); c.Pending != 0 || c.InFlight != 0 {
		t.Fatalf("drained consumer: %+v", c)
	}

	// Lease operations reject cursor consumers and vice versa.
	_, _, _ = s.PutConsumer(ctx, ConsumerConfig{Name: "plain"}, 0)
	if _, err := s.Claim(ctx, "plain", 1, 0); !errors.Is(err, ErrNotLeaseConsumer) {
		t.Fatalf("claim on cursor consumer: %v", err)
	}
}

func TestSetCursorReplays(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	appendN(t, s, NewEvent{Type: "a"}, NewEvent{Type: "a"}, NewEvent{Type: "a"})
	_, _, _ = s.PutConsumer(ctx, ConsumerConfig{Name: "c"}, 3)
	if err := s.SetCursor(ctx, "c", 1); err != nil {
		t.Fatal(err)
	}
	_, res, _ := s.ReadForConsumer(ctx, "c", 10)
	if !equal(ids(t, res), []int64{2, 3}) {
		t.Fatalf("replay: %v", ids(t, res))
	}
	if err := s.SetCursor(ctx, "missing", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing consumer: %v", err)
	}
}
