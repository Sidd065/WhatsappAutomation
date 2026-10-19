---
name: whatsapp-automation
description: Send WhatsApp messages and react to WhatsApp activity through the self-hosted WhatsApp Automation REST API (base URL in $WA_API_URL, API key in $WA_API_KEY). Use when asked to message a person or group on WhatsApp; send images, videos, voice notes, documents, stickers, locations, contacts or polls; reply, react, edit, delete or forward messages; look up chats, messages, contacts or groups; download attachments; or build a bot, worker pool, webhook receiver or live stream that consumes incoming WhatsApp events.
---

# WhatsApp Automation API

This REST API drives one WhatsApp account, which is linked to the server as a
device (like WhatsApp Web). Everything happens over HTTP.

- **Base URL:** `$WA_API_URL`. Never hardcode it, and never assume a default.
- **API key:** `$WA_API_KEY`, sent as `Authorization: Bearer $WA_API_KEY` (or
  `X-API-Key`). Never print it, log it or put it in a URL. The only exception
  is browser pages, which take `?key=`.

If either variable is unset, ask the user for it. Don't guess.

**References:**
- [reference.md](reference.md): every endpoint, the event payloads and the
  error codes.
- The server's own spec (authoritative):
  `curl -s -H "Authorization: Bearer $WA_API_KEY" "$WA_API_URL/openapi.yaml"`.
- Human docs: `$WA_API_URL/docs`.

## Ground rules

- **Messages reach real people and can't be taken back once seen.**
  - Only message recipients the user named or approved for the task.
  - Confirm before contacting someone for the first time, or before any
    bulk send.
  - Unsolicited bulk messages get the number banned by WhatsApp.
- **Make retries safe.** Give every send or action you might repeat an
  `Idempotency-Key` header that is unique to the logical message, such as
  `reply-<event id>`. Repeating it returns the first response instead of
  sending twice.
- **Don't change things you weren't asked to change:** group settings,
  members, names or photos, blocking, or read state.
- **Check the session before sending.** `GET /api/session` must report
  `"state": "connected"`.
  - `logged_out` (or a `409 not_logged_in` error) means the account owner has
    to link a phone at `$WA_API_URL/pair`. Tell them; you can't fix it.
  - `connecting` or `disconnected` (or `503 not_connected`) is temporary.
    Retry shortly.

## Calling the API

`scripts/wa`, in this skill's directory, wraps curl with the base URL, the
auth header and error handling:

```bash
wa=<this skill's directory>/scripts/wa
$wa GET /api/session
$wa POST /api/send/text '{"to": "+91 98765 43210", "text": "Hello 👋"}'
$wa POST /api/send/text '{"to": "...", "text": "..."}' -H 'Idempotency-Key: order-1234-shipped'
$wa POST /api/send/image '' -F to=919876543210 -F caption=Hi -F file=@photo.jpg   # multipart upload
$wa GET /api/messages/3EB0C767D82B0D9B3A3F/media -o photo.jpg                     # binary download
```

Usage is `wa METHOD PATH [JSON_BODY | @file.json] [extra curl args…]`. The
response body goes to stdout and `HTTP <status>` to stderr. On 4xx or 5xx it
exits non-zero but still prints the error body. Plain curl works too:

```bash
curl -sS -H "Authorization: Bearer $WA_API_KEY" -H "Content-Type: application/json" "$WA_API_URL/api/..."
```

## Recipients

These forms work anywhere a chat or person is expected: `to`, `chat`,
`{jid}` and `participants`.

| You write | Meaning |
|---|---|
| `+91 98765 43210`, `919876543210` | A phone number in international format (punctuation is ignored) |
| `919876543210@s.whatsapp.net` | A user JID |
| `120363012345678901@g.us` | A group (find it with `GET /api/groups?q=<name>`) |
| `me` | The account's own "Message yourself" chat |
| `…@lid` | A user's anonymous ID, which appears in some groups |

In URL paths, use digits-only numbers or JIDs, without `+` or spaces. A number
that isn't on WhatsApp fails with `422 not_on_whatsapp`. Check in advance with
`POST /api/contacts/check {"phones": ["+91 98765 43210"]}`.

## Sending

Every `POST /api/send/*` endpoint takes `to` plus type-specific fields. It
returns `{"message": {…, "id": "<WhatsApp id>"}, "warnings": […]}`. Keep
`message.id`, because replies, reactions, edits and deletes refer to it.

| Endpoint | Fields |
|---|---|
| `text` | `text`, `link_preview` (default true) |
| `image`, `video`, `audio`, `voice`, `document`, `sticker` | The source: `url`, `base64` (or a `data:` URI), or a multipart `file`. Plus `caption`, `filename`, `mime_type`, `view_once`, `gif` (video) |
| `media` | Any file. The type is picked from its MIME type |
| `location` | `latitude`, `longitude`, `name`, `address` |
| `contact` | `name` + `phone` (with `organization` and `email`), or `contacts: [...]`, or `vcard` |
| `poll` | `question`, `options` (2–12), `multiple_answers` |

**Options on every send:**
- `reply_to`: quote a message by id. Add `reply_to_sender` if the message
  isn't stored here.
- `mentions`: phones or JIDs to @mention. `@919876543210` written in the text
  is also detected automatically.
- `mention_all`: notify everyone in a group.
- `simulate_typing`: show *typing…* briefly before sending.
- `forwarded`: mark the message as forwarded.

**Media conversion** is automatic.
- `voice` sends a push-to-talk voice note, converted to OGG/Opus with a
  waveform. `audio` sends an audio file.
- Videos become H.264 MP4, and stickers become 512×512 WebP.

**Status posts (stories)** use `POST /api/status/text {"text": …}` and
`POST /api/status/media`. They have no `to`.

## Acting on existing messages

| Call | Body | Notes |
|---|---|---|
| `POST /api/messages/{id}/react` | `{"emoji": "👍"}` | `""` removes your reaction |
| `POST /api/messages/{id}/edit` | `{"text": "…"}` | Your own messages, within 15 minutes |
| `POST /api/messages/{id}/revoke` | `{}` | Delete for everyone |
| `POST /api/messages/{id}/forward` | `{"to": "…"}` | Accepts the send options |
| `POST /api/messages/{id}/vote` | `{"options": ["Red"]}` | `[]` withdraws your vote |
| `POST /api/messages/{id}/read` | – | Blue ticks; only when asked |

If the message isn't stored (it's older than the retention window, or the
server never saw it), add `"chat"` and `"sender"` (`"me"` for your own
messages). Actions return `{"id", "timestamp", "event_id", "message"}`.

## Looking things up

- `GET /api/chats?q=&unread=true&type=group`: chats with `name`,
  `last_message`, `unread_count`, `archived`, `pinned` and `muted_until`.
- `GET /api/chats/{jid}/messages?limit=50`: newest first. Get the next page
  with `cursor=<next_cursor>`.
- `GET /api/messages?chat=&sender=&type=image,video&since=&q=<text>`: search
  stored messages.
- `GET /api/messages/{id}/media`: the attachment bytes (`?download=true`
  sends it as an attachment). `GET /api/messages/{id}/receipts` shows who
  received or read it.
- `GET /api/polls/{id}`: the live tally. `GET /api/groups/{jid}`: members and
  settings. `GET /api/contacts?q=`: the address book.

Messages are kept only for the server's retention window (default 24 h). The
event log is the way to *notice* new activity. Don't poll these endpoints for
that.

## Reacting to activity: the event log

Everything that happens on the account is appended to an ordered, durable log:

```json
{"id": 42, "type": "message.received", "timestamp": "…", "chat": "…@g.us", "sender": "…@s.whatsapp.net",
 "from_me": false, "data": { "id": "3EB0…", "type": "text", "text": "hi", "quoted": null, … }}
```

**Event types:**
- `message.received`: an incoming message, or one sent from the owner's phone
  (`from_me: true`).
- `message.sent`: a message sent through the API.
- `message.edited`, `message.deleted`, `reaction.changed`, `poll.voted`.
- `receipt.updated`: delivered, read or played, for your messages.
- `group.participants_changed`, `group.updated`, `group.joined`.
- `session.connected`, `session.disconnected`, `session.logged_out`,
  `session.paired`.

The `data` shape for each type is in [reference.md](reference.md).

**Delivery guarantees:**
- `id` only increases, and it is the same on every transport, so dedupe on
  it.
- Delivery is **at-least-once**, so make handlers idempotent.

**Pick one way to consume:**

1. **Look once, without state:**
   `GET /api/events?after=<id>&types=message.received&from_me=false&limit=100`.
   Pass the returned `next_cursor` as `after` next time.
2. **A named consumer, in cursor mode.** This is the default for a script or
   bot, and the server keeps your unacknowledged events.
   ```bash
   $wa POST /api/consumers '{"name": "my-bot", "types": ["message.received"], "from_me": false}'
   while :; do
     page=$($wa GET "/api/events?consumer=my-bot&wait=60s")   # long-poll, up to 90s
     # … handle each of .events[], keyed on .id …
     $wa POST /api/events/ack "{\"consumer\": \"my-bot\", \"up_to_seq\": $(jq .next_cursor <<<"$page")}" >/dev/null
   done
   ```
   - **Filters:** `types` (exact, or prefixes like `message.*`), `chats`,
     `senders` and `from_me`.
   - **Starting point:** `start` is `latest` (the default), `earliest`, or an
     event id.
   - **Reads don't move the cursor**, so after a crash you get the same page
     again.
   - **Acknowledge `next_cursor`**, even when a page is empty. It also skips
     events your filters don't match.
3. **A lease consumer**, for several competing workers. Create it with
   `"mode": "lease"` (and `"lease_timeout": "2m"`).
   - Workers `POST /api/events/claim {"consumer", "limit", "wait"}`.
   - Each claimed event is then either acknowledged
     (`POST /api/events/ack {"consumer", "ids": […]}`) or released
     (`POST /api/events/nack {"consumer", "ids": […], "delay": "30s"}`).
   - Leases that expire are handed out again, with `attempt` + 1.
4. **A webhook**, to push events to your HTTP endpoint:
   `POST /api/webhooks {"url": "https://…", "events": ["message.*"], "secret": "…"}`.
   - **Delivery:** one event at a time, in order. Any 2xx response counts as
     success. Failures retry with backoff until the event expires, even
     across server restarts.
   - **Verify** `X-Signature-256` = `sha256=` + HMAC-SHA256(secret,
     `X-Timestamp` + `"."` + raw body).
   - **Status and replay:** `GET /api/webhooks` shows each webhook's
     `status`: its state, `pending` count and `last_error`. `POST /api/webhooks/{id}/replay {"from_seq": N}` redelivers.
5. **SSE**, for a live view:
   `GET /api/events/stream?types=message.*` (EventSource can pass `?key=`).
   - **Resume** with `Last-Event-ID` or `?after=<id>`.
   - **Live-only events:** this is the only transport that also carries
     `presence`, `chat.presence` (typing) and `message.undecryptable`.

Delete consumers and webhooks you no longer need
(`DELETE /api/consumers/{name}`, `DELETE /api/webhooks/{id}`). An abandoned
consumer holds back cleanup of the log until the retention window ends.

**Replying to an event** (a common pattern): send with
`to = event.chat`, `reply_to = event.data.id`, and the header
`Idempotency-Key: reply-<event.id>`. Skip events with `from_me: true` so the
bot doesn't answer itself.

## Errors

Errors come as `{"error": {"code": "...", "message": "..."}}`.

| Status / code | What to do |
|---|---|
| `503 not_connected`, `504 timeout`, `429 whatsapp_rate_limited` | Retry with backoff, using the same `Idempotency-Key` |
| `422 not_on_whatsapp` | Wrong number. Don't retry |
| `409 not_logged_in` | The owner must link a phone at `$WA_API_URL/pair` |
| `404 message_not_found` | Pass `chat` and `sender`, or the message expired |
| `410 media_expired` | WhatsApp no longer has the file |
| `400 bad_request` | The message names the bad field |
| `401 unauthorized` | Wrong or missing `WA_API_KEY` |

**Limits:**
- A long-poll `wait` is at most 90 s.
- Uploads are at most 100 MB.
- Sends share a rate limit (60 per minute, burst 10, by default). Requests
  wait for a slot rather than failing.
