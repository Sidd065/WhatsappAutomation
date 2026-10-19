# WhatsApp Automation API reference

This is a condensed reference. The authoritative version is
`$WA_API_URL/openapi.yaml` (it needs the API key) or `$WA_API_URL/docs`.

**Notation:**
- Paths are relative to `$WA_API_URL`.
- `*` marks a required field.
- `{jid}` takes any recipient form: a phone number, a JID, or `me`.
- Every endpoint except `/healthz` needs `Authorization: Bearer $WA_API_KEY`.
- Endpoints marked 🔁 accept an `Idempotency-Key` header.

## Session and profile

| Method | Path | Body / params |
|---|---|---|
| GET | `/healthz` | Public liveness check |
| GET | `/api/server` | Version, session, storage stats and settings |
| GET | `/api/session` | `state` (`connected`, `connecting`, `disconnected` (reconnecting), `pairing` or `logged_out`), `phone`, `push_name` |
| POST | `/api/session/pair` | Start QR pairing (`GET /api/session/qr?format=png` gets the code). The `/pair?key=` page is easier |
| POST | `/api/session/pair/phone` | `phone*` returns an 8-character link code |
| POST | `/api/session/logout`, `/api/session/reconnect` | – |
| PUT | `/api/session/presence` | `state*`: `available` or `unavailable` |
| GET | `/api/profile` | Your own profile |
| PUT | `/api/profile/name`, `/api/profile/about` | `name*` or `text*` |

## Sending 🔁

All send endpoints accept these options: `to*`, `reply_to`, `reply_to_sender`,
`mentions[]`, `mention_all`, `simulate_typing`, `forwarded`. They respond with
`{"message": Message, "warnings": [...]}` and append a `message.sent` event.

| Path | Fields |
|---|---|
| `/api/send/text` | `text*`, `link_preview` (default true) |
| `/api/send/image`, `/video`, `/audio`, `/voice`, `/document`, `/sticker`, `/media` | One of `url`, `base64` (a `data:` URI is fine) or a multipart `file`. Also `caption`, `filename`, `mime_type`, `view_once`, `gif`, `voice` |
| `/api/send/location` | `latitude*`, `longitude*`, `name`, `address`, `url` |
| `/api/send/contact` | `name` + `phone` (+ `organization`, `email`), or `contacts: [{name, phone, phones[], organization, email, vcard}]`, or `vcard` |
| `/api/send/poll` | `question*`, `options*` (2–12), `multiple_answers` |
| `/api/status/text` | `text*`, `background_color`, `font` (no `to`) |
| `/api/status/media` | `url` / `base64` / `file`, `caption` (no `to`) |

Multipart requests use the same field names as JSON, with lists given
comma-separated. Media is converted as needed: voice notes become OGG/Opus,
videos become H.264 MP4, stickers become WebP, and odd image formats become
JPEG.

## Messages 🔁 (actions)

| Method | Path | Body / params |
|---|---|---|
| GET | `/api/messages` | `chat`, `sender`, `type` (comma-separated), `from_me`, `since`, `until`, `q` (text search), `limit`, `order` (`desc` default), `cursor`, `raw` |
| GET | `/api/messages/{id}` | `chat` (when an id is ambiguous), `raw` |
| GET | `/api/messages/{id}/media` | Returns the file bytes; `download=true` sends it as an attachment |
| GET | `/api/messages/{id}/receipts` | Per-participant delivered/read/played |
| POST | `/api/messages/{id}/react` | `emoji*` (`""` removes it) |
| POST | `/api/messages/{id}/edit` | `text*` (your own message, within 15 minutes) |
| POST | `/api/messages/{id}/revoke` | – (deletes for everyone) |
| POST | `/api/messages/{id}/forward` | `to*` plus the send options |
| POST | `/api/messages/{id}/vote` | `options*` (`[]` withdraws the vote) |
| POST | `/api/messages/{id}/read` | – |
| GET | `/api/polls/{id}` | `{poll, results: [{option, votes, voters[]}], total_voters}` |

Actions take optional `chat` and `sender` (`me` for your own messages) when
the message isn't stored. They return
`{"id", "timestamp", "event_id", "message"}`. The list endpoints return
`{"messages": [...], "next_cursor", "has_more"}`.

**Message fields:**
- **Identity:** `id`, `chat`, `chat_type` (`user`, `group`…), `chat_name`.
- **Sender:** `sender`, `sender_phone`, `sender_lid`, `sender_name`,
  `from_me`, `timestamp`.
- **Content:**
  - `type`: `text`, `image`, `video`, `audio`, `voice`, `document`,
    `sticker`, `location`, `live_location`, `contact`, `poll`,
    `button_reply`, `event` or `unknown`.
  - `subtype`, and `text` (which also holds captions).
  - `media`: `{mime_type, file_name, size, width, height, duration_seconds,
    page_count, url, downloaded}`.
  - `location`, `contacts`, `poll`.
- **Context:** `quoted` (`{id, sender, type, text}`, present when the message
  is a reply), `mentions`, `is_forwarded`, `is_view_once`.
- **State:** `status` (your messages only: `sent`, `delivered`, `read`,
  `played` or `failed`), `edited`, `revoked`, `reactions[]`.
- **Bookkeeping:** `source` (`whatsapp`, `history` or `api`),
  `received_at`, `expires_at`.

## Chats, contacts, groups

| Method | Path | Body / params |
|---|---|---|
| GET | `/api/chats` | `q`, `type`, `unread`, `archived`, `pinned`, `limit`, `offset` returns `{chats, total}` |
| GET | `/api/chats/{jid}` | One chat (with live group details) |
| GET | `/api/chats/{jid}/messages` | `limit`, `cursor`, `type`, `from_me`, `order` |
| POST | `/api/chats/{jid}/read` | Mark read |
| POST | `/api/chats/{jid}/presence` | `state*`: `typing`, `recording` or `paused` |
| PUT | `/api/chats/{jid}/archive`, `/pin`, `/mute` | `archived*`, `pinned*`, `muted*` (+ `duration`) |
| PUT | `/api/chats/{jid}/disappearing` | `timer*`: `off`, `24h`, `7d` or `90d` |
| GET | `/api/contacts` | `q`, `address_book` |
| POST | `/api/contacts/check` | `phones*[]` returns which numbers are on WhatsApp (`jid`, `lid`) |
| GET | `/api/contacts/{jid}`, `/picture`, `/business` | Details, profile picture (`format=image`), business profile |
| PUT | `/api/contacts/{jid}/block` | `blocked*` |
| POST | `/api/contacts/{jid}/subscribe-presence` | Get `presence` events (SSE) for a contact |
| GET | `/api/blocklist` | – |
| GET | `/api/groups` | `q`, `participants` returns `{groups, total}` |
| POST | `/api/groups` | `name*`, `participants[]` |
| POST | `/api/groups/join` | `invite*` (an invite link) |
| GET | `/api/groups/invite-info` | `invite*` |
| GET | `/api/groups/{jid}` | Members and settings |
| PUT | `/api/groups/{jid}/name`, `/description`, `/photo`, `/settings` | `name*`, `description*`, `url`/`base64`/`remove`, `announce`/`locked`/`join_approval`/`member_add_mode` |
| POST | `/api/groups/{jid}/participants` | `action*` (`add`, `remove`, `promote` or `demote`), `participants*[]` |
| GET | `/api/groups/{jid}/invite-link` | `reset=true` revokes the old link |
| POST | `/api/groups/{jid}/leave` | – |
| GET/POST | `/api/groups/{jid}/requests` | List requests, or `{action*: approve or reject, participants*[]}` |

## Events

| Method | Path | Body / params |
|---|---|---|
| GET | `/api/events` | `consumer` (cursor mode), **or** an ad-hoc read with `after`, `types`, `chat`, `sender`, `from_me`. Also `limit` and `wait` (≤ 90s) |
| GET | `/api/events/{id}`, `/api/events/types` | One event; the list of types |
| POST | `/api/events/ack` | `consumer*` + `up_to_seq` (cursor mode) **or** `ids[]` (lease mode) |
| POST | `/api/events/claim` | `consumer*`, `limit`, `wait`, `lease_timeout` (lease mode) |
| POST | `/api/events/nack` | `consumer*`, `ids*[]`, `delay` |
| GET | `/api/events/stream` | SSE: `types`, `chat`, `after`, or the `Last-Event-ID` header |
| GET/POST | `/api/consumers` | List with `pending`/`in_flight`, or create/update `{name*, mode (cursor or lease), types[], chats[], senders[], from_me, start (latest, earliest or an id), lease_timeout}` |
| GET/DELETE | `/api/consumers/{name}` | – |
| GET/POST | `/api/webhooks` | List with `status` (`state`: `delivering`, `idle`, `retrying` or `disabled`; also `pending`, `consecutive_failures`, `last_error`, `next_retry_at`), or create `{url*, events[] (default *), chats[], senders[], from_me, secret, enabled, start}` |
| GET/PATCH/DELETE | `/api/webhooks/{id}` | – |
| POST | `/api/webhooks/{id}/test`, `/replay` | Test delivery; replay with `{from_seq*}` |

A page looks like `{"events": [Event], "next_cursor", "has_more"}`. Each
Event is `{id, type, timestamp, chat, sender, from_me, data}`. Claimed events
also carry `attempt` and `lease_expires_at`.

**Webhook deliveries:**
- **Method:** a POST of a single Event as JSON.
- **Headers:** `X-Webhook-ID`, `X-Event-ID`, `X-Event-Type`,
  `X-Delivery-Attempt`, `X-Timestamp`, and `X-Signature-256` when a secret is
  set. The signature is `sha256=` + hex(HMAC-SHA256(secret, X-Timestamp + "."
  + body)).
- **Retries:** after 2s, 10s, 30s, 1m, 2m, 5m, then every 10m, in order.

### Event `data` by type

| Type | `data` |
|---|---|
| `message.received`, `message.sent` | A Message (see above) |
| `message.edited` | `{message_id, chat, sender, new_text, edited_at, message}` (`message` is the updated Message, when stored) |
| `message.deleted` | `{message_id, chat, sender, message_sender, by_admin, deleted_at}` |
| `reaction.changed` | `{message_id, chat, sender, message_sender, emoji, removed, reacted_at}` |
| `poll.voted` | `{poll_id, chat, voter, question, selected_options[], unknown_option_hashes[], voted_at}` (an empty selection means the vote was withdrawn) |
| `receipt.updated` | `{chat, participant, message_ids[], status (delivered, read or played), at}` |
| `group.participants_changed` | `{group, action (join, leave, promote or demote), participants[], actor, reason, at}` |
| `group.updated` | `{group, actor, at, changes}`, where `changes` holds only the fields that changed: `subject`, `description`, `announce`, `locked`, `join_approval`, `ephemeral_seconds`, `invite_link_reset`, `deleted`, `suspended` |
| `group.joined` | `{group, name, action (created, added or joined_via_link), actor, at}` |
| `session.*` | Small status objects |
| `presence`, `chat.presence`, `message.undecryptable` | SSE only, with no `id` |

## Errors

Errors look like `{"error": {"code", "message"}}`.

| Status | Codes |
|---|---|
| 400 | `bad_request` |
| 401 | `unauthorized` |
| 403 | `forbidden`, `whatsapp_forbidden` (for example, not an admin) |
| 404 | `not_found`, `message_not_found`, `no_media` |
| 409 | `not_logged_in`, `already_logged_in` |
| 410 | `media_expired` |
| 413 | `too_large` |
| 422 | `not_on_whatsapp`, `whatsapp_rejected` |
| 429 | `whatsapp_rate_limited` |
| 503 | `not_connected` |
| 504 | `timeout` |
