package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/model"
)

func newTestStore(t *testing.T, retention time.Duration) *Store {
	t.Helper()
	dir := t.TempDir()
	media := filepath.Join(dir, "media")
	if err := os.MkdirAll(media, 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := Open(filepath.Join(dir, "app.db"), media, retention, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func msg(id, chat, sender, typ, text string, fromMe bool) *model.Message {
	return &model.Message{
		ID: id, Chat: chat, Sender: sender, Type: typ, Text: text, FromMe: fromMe,
		ChatType: model.ChatUser, Timestamp: time.Now(), Source: model.SourceLive,
	}
}

func TestInsertDedupAndList(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	a := msg("A1", "1@s.whatsapp.net", "1@s.whatsapp.net", model.TypeText, "hello", false)
	ok, err := s.InsertMessage(ctx, a)
	if err != nil || !ok || a.Seq == 0 {
		t.Fatalf("insert: ok=%v err=%v seq=%d", ok, err, a.Seq)
	}
	if !a.Expires.After(a.Received) {
		t.Fatalf("expires_at not set: %v", a.Expires)
	}
	dup := msg("A1", "1@s.whatsapp.net", "1@s.whatsapp.net", model.TypeText, "hello", false)
	if ok, err := s.InsertMessage(ctx, dup); err != nil || ok {
		t.Fatalf("duplicate insert should be ignored: ok=%v err=%v", ok, err)
	}
	for i, id := range []string{"B1", "B2", "B3"} {
		m := msg(id, "2@s.whatsapp.net", "2@s.whatsapp.net", model.TypeText, "msg", i == 1)
		if _, err := s.InsertMessage(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	all, more, err := s.ListMessages(ctx, MessageFilter{Limit: 2})
	if err != nil || len(all) != 2 || !more || all[0].ID != "A1" {
		t.Fatalf("page 1: %d more=%v err=%v", len(all), more, err)
	}
	rest, more, err := s.ListMessages(ctx, MessageFilter{AfterSeq: all[1].Seq, Limit: 10})
	if err != nil || len(rest) != 2 || more {
		t.Fatalf("page 2: %d more=%v err=%v", len(rest), more, err)
	}
	notMe := false
	incoming, _, _ := s.ListMessages(ctx, MessageFilter{Chats: []string{"2@s.whatsapp.net"}, FromMe: &notMe})
	if len(incoming) != 2 {
		t.Fatalf("from_me filter: got %d", len(incoming))
	}
	desc, _, _ := s.ListMessages(ctx, MessageFilter{Desc: true, Limit: 1})
	if len(desc) != 1 || desc[0].ID != "B3" {
		t.Fatalf("desc order: %+v", desc)
	}
	found, _, _ := s.ListMessages(ctx, MessageFilter{Query: "hel"})
	if len(found) != 1 || found[0].ID != "A1" {
		t.Fatalf("query filter: %+v", found)
	}
}

func TestPruneRemovesExpiredStateAndMedia(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Minute)
	m := msg("old", "c@s.whatsapp.net", "c@s.whatsapp.net", model.TypeImage, "", false)
	m.Media = &model.Media{MimeType: "image/jpeg"}
	m.Received = time.Now().Add(-2 * time.Minute)
	if _, err := s.InsertMessage(ctx, m); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(s.mediaDir, "1_old.jpg")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMediaPath(ctx, m.Seq, "1_old.jpg"); err != nil {
		t.Fatal(err)
	}
	fresh := msg("new", "c@s.whatsapp.net", "c@s.whatsapp.net", model.TypeText, "hi", false)
	if _, err := s.InsertMessage(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	res, err := s.Prune(ctx)
	if err != nil || res.Messages != 1 {
		t.Fatalf("prune: %+v err=%v", res, err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("media file should be gone, stat err=%v", err)
	}
	if _, err := s.GetMessage(ctx, "new", ""); err != nil {
		t.Fatalf("fresh message should remain: %v", err)
	}
}

func TestReactionsEditsRevokes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	chat := "g@g.us"
	target := msg("T", chat, "a@s.whatsapp.net", model.TypeText, "original", false)
	if _, err := s.InsertMessage(ctx, target); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.PutReaction(ctx, chat, "T", "b@s.whatsapp.net", "👍", now))
	must(s.PutReaction(ctx, chat, "T", "c@s.whatsapp.net", "❤️", now.Add(time.Second)))
	must(s.PutReaction(ctx, chat, "T", "b@s.whatsapp.net", "😂", now.Add(2*time.Second))) // b changes reaction
	must(s.PutReaction(ctx, chat, "T", "b@s.whatsapp.net", "🙈", now.Add(-time.Second)))  // stale, ignored
	must(s.PutReaction(ctx, chat, "T", "c@s.whatsapp.net", "", now.Add(3*time.Second)))  // c removes reaction

	got, err := s.GetMessage(ctx, "T", chat)
	must(err)
	if len(got.Reactions) != 1 || got.Reactions[0].Emoji != "😂" || got.Reactions[0].Sender != "b@s.whatsapp.net" {
		t.Fatalf("reactions: %+v", got.Reactions)
	}
	if ok, err := s.ApplyEdit(ctx, chat, "T", "edited", nil); err != nil || !ok {
		t.Fatalf("edit: ok=%v err=%v", ok, err)
	}
	got, _ = s.GetMessage(ctx, "T", chat)
	if got.Text != "edited" || !got.Edited {
		t.Fatalf("after edit: %+v", got)
	}
	if ok, err := s.ApplyRevoke(ctx, chat, "T"); err != nil || !ok {
		t.Fatalf("revoke: ok=%v err=%v", ok, err)
	}
	got, _ = s.GetMessage(ctx, "T", chat)
	if !got.Revoked || got.Text != "" {
		t.Fatalf("after revoke: %+v", got)
	}
}

func TestStatusNeverRegresses(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	m := msg("S", "c@s.whatsapp.net", "me@s.whatsapp.net", model.TypeText, "x", true)
	m.StatusInt = model.StatusSent
	if _, err := s.InsertMessage(ctx, m); err != nil {
		t.Fatal(err)
	}
	_ = s.UpdateStatus(ctx, "c@s.whatsapp.net", []string{"S"}, model.StatusRead)
	_ = s.UpdateStatus(ctx, "c@s.whatsapp.net", []string{"S"}, model.StatusDelivered) // late delivery receipt
	got, _ := s.GetMessage(ctx, "S", "")
	if got.Status != "read" {
		t.Fatalf("status = %q, want read", got.Status)
	}
}

func TestChatUpsertMerges(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	jid := "91999@s.whatsapp.net"
	t1 := time.Now().Add(-time.Hour)
	t2 := time.Now()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.UpsertChat(ctx, ChatUpdate{JID: jid, Type: model.ChatUser, Name: "Alice", AltJID: "123@lid",
		LastMessage: &model.ChatLastMessage{ID: "new", Preview: "new"}, LastMessageAt: t2, IncrementUnread: true}))
	// An older message must not replace the newer preview.
	must(s.UpsertChat(ctx, ChatUpdate{JID: jid, LastMessage: &model.ChatLastMessage{ID: "old", Preview: "old"}, LastMessageAt: t1, IncrementUnread: true}))
	c, err := s.GetChat(ctx, jid)
	must(err)
	if c.LastMessage.ID != "new" || c.UnreadCount != 2 || c.Name != "Alice" {
		t.Fatalf("chat: %+v last=%+v", c, c.LastMessage)
	}
	if byAlt, err := s.GetChat(ctx, "123@lid"); err != nil || byAlt.JID != jid {
		t.Fatalf("lookup by alt jid: %+v %v", byAlt, err)
	}
	if got := s.ResolveChatJID(ctx, "123@lid"); got != jid {
		t.Fatalf("ResolveChatJID = %s", got)
	}
	must(s.UpsertChat(ctx, ChatUpdate{JID: jid, ResetUnread: true}))
	c, _ = s.GetChat(ctx, jid)
	if c.UnreadCount != 0 {
		t.Fatalf("unread not reset: %d", c.UnreadCount)
	}
}

func TestPollsAndVotes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	if err := s.PutPoll(ctx, Poll{ID: "P", Chat: "g@g.us", Sender: "me", Question: "Q?", Options: []string{"Yes", "No"}, Selectable: 1}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	_ = s.PutVote(ctx, "P", "a", []string{"Yes"}, now)
	_ = s.PutVote(ctx, "P", "a", []string{"No"}, now.Add(time.Second))   // changed vote
	_ = s.PutVote(ctx, "P", "a", []string{"Yes"}, now.Add(-time.Second)) // stale, ignored
	votes, err := s.ListVotes(ctx, "P")
	if err != nil || len(votes) != 1 || votes[0].Options[0] != "No" {
		t.Fatalf("votes: %+v err=%v", votes, err)
	}
}

func TestIdempotency(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t, time.Hour)
	if _, _, found, _ := s.GetIdempotent(ctx, "k"); found {
		t.Fatal("unexpected hit")
	}
	if err := s.PutIdempotent(ctx, "k", 200, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	status, body, found, err := s.GetIdempotent(ctx, "k")
	if err != nil || !found || status != 200 || string(body) != `{"ok":true}` {
		t.Fatalf("got %d %s %v %v", status, body, found, err)
	}
}

func TestMigrationFromV1(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	// Build a v1 database containing data.
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`CREATE TABLE schema_version (version INTEGER NOT NULL)`,
		`INSERT INTO schema_version (version) VALUES (1)`,
		migrations[0],
		`INSERT INTO messages (id, chat, sender, type, ts, received_at, expires_at, source, payload) VALUES ('R', 'c', 's', 'reaction', 1, 1, 1, 'whatsapp', '{}')`,
		`INSERT INTO chats (jid, type, updated_at) VALUES ('c', 'user', 1)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	_ = db.Close()

	s, err := Open(path, t.TempDir(), time.Hour, zerolog.Nop())
	if err != nil {
		t.Fatalf("upgrading v1: %v", err)
	}
	defer s.Close()
	var version, messages, chats int
	if err := s.db.QueryRow(`SELECT version FROM schema_version`).Scan(&version); err != nil || version != len(migrations) {
		t.Fatalf("schema version = %d (%v), want %d", version, err, len(migrations))
	}
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&messages)
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM chats`).Scan(&chats)
	if messages != 0 || chats != 0 {
		t.Fatalf("v1 test data should be discarded: messages=%d chats=%d", messages, chats)
	}
	if _, err := s.AppendEvent(context.Background(), NewEvent{Type: "session.connected"}); err != nil {
		t.Fatalf("event log unusable after upgrade: %v", err)
	}
}
