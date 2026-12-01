# WhatsApp Automation Server

A self-hosted REST API for automating one WhatsApp account, built on
[whatsmeow](https://github.com/tulir/whatsmeow) (Go). It links to your number
as a "linked device" (like WhatsApp Web), so your phone keeps working
normally.

- **Send** text (with link previews and @mentions), images, videos, GIFs,
  voice notes, audio, documents, stickers, locations, contact cards, polls and
  status updates; reply, react, edit, delete for everyone, forward, vote.
  Media can be a URL, base64, or a file upload, and is converted automatically
  (voice notes → OGG/Opus with waveform, videos → H.264 MP4, stickers → WebP).
- **React to activity** through a **durable event log**: every incoming
  message, reaction, edit, deletion, poll vote, receipt and group change is
  recorded in order before WhatsApp is acknowledged. Consume it with
  **named consumers** (long-polling, with cursor or lease/worker-pool
  semantics), **webhooks** (signed, ordered, retried across restarts) or
  **Server-Sent Events** (resumable).
- **Chats** with metadata (name, last message, unread count, archived,
  pinned, muted, disappearing timer, group info), **contacts**, number checks,
  profile pictures, blocking, and full **group** management.
- Idempotent sends, a global rate limiter, API-key auth, and interactive docs
  at **`/docs`** (a guide plus a request runner) generated from the OpenAPI spec.

> ⚠️ This is an unofficial client. WhatsApp bans numbers that send spam or
> unsolicited bulk messages. Use it for automation people opted into, keep
> the rate limit conservative, and don't use a number you can't afford to lose.

**Documentation:** open `/docs?key=<API key>` on the running server. It's the
complete guide: quick start, concepts, every endpoint with examples, and a
"try it" client. Classic Swagger UI is at `/docs/swagger`, and the raw spec at
`/openapi.yaml`. This README covers running and operating the server.

**Claude Code:** `CLAUDE.md` gives Claude the project context.
`.claude/skills/whatsapp-automation/` is a skill that teaches Claude to *use*
the API: sending, looking things up, and consuming events. It reads the server
address from `WA_API_URL` and the key from `WA_API_KEY`. It loads
automatically in this repo. To use it from other projects, copy it into your
personal skills with `cp -r .claude/skills/whatsapp-automation ~/.claude/skills/`.

---

## Running it

### Locally (Go 1.26+)

```bash
go build -o bin/waserver ./cmd/waserver
./bin/waserver
```

Settings come from environment variables or a `.env` file in the working
directory (see [`.env.example`](.env.example)). `ffmpeg`/`ffprobe` on the
`PATH` enable media conversion. Without them, media is sent as-is.

On first start the server generates an **API key**. It's printed in the log
and saved to `data/api_key`, unless you set `WA_API_KEY`. Every request except
`/healthz` needs it: `Authorization: Bearer <key>` (or `X-API-Key`).

### With Docker

```bash
cp .env.example .env      # then fill in what you need
docker compose up -d --build
docker compose logs -f whatsapp
```

`docker-compose.yml` runs the server and a Cloudflare Tunnel next to it (see
below). The tunnel needs `CLOUDFLARE_TUNNEL_TOKEN` in `.env`; delete the
`tunnel` service if you don't use one. Everything persistent lives in `./data`.

To run several numbers on one host (one container each) with all traffic
through the SQY VPN, see [`deploy/gcp/`](deploy/gcp/README.md).

### Link your phone (once)

Open **`/pair?key=<API key>`** and scan the QR code from WhatsApp → Settings →
Linked devices → Link a device. Alternatively, click "Link with phone number"
to get an 8-character code (handy when the page is open on the phone itself).
The session is saved in `data/whatsmeow.db` and survives restarts. It ends only
if you log out (`POST /api/session/logout`) or remove the device on the phone.

---

## Public hosting (Cloudflare Tunnel)

This deployment is published at **https://openai-call-analysis.squareyards.com**
through a Cloudflare Tunnel. The tunnel's ingress routes that hostname to
`http://localhost:8081`, so:

- `.env` sets `WA_LISTEN_ADDR=127.0.0.1:8081`. The server only listens
  locally, so the tunnel is the only way in from outside.
- `.env` holds `CLOUDFLARE_TUNNEL_TOKEN` and `WA_API_KEY`. The file is
  gitignored and readable only by its owner.
- `scripts/tunnel.sh` runs the tunnel (`cloudflared tunnel --no-autoupdate run
  --token …`). In Docker, the `tunnel` service does the same, sharing the
  server container's network so `localhost:8081` reaches it.

Cloudflare terminates TLS, so clients use `https://`. All access is API-key
protected; only `/healthz` is public. Cloudflare limits request bodies to
100 MB and gives up on responses that take longer than 100 s to start, which is
why long-polls are capped at 90 s.

On this machine both run as **systemd user services** (no root needed; they
start at boot and keep running while logged out):

```bash
systemctl --user status waserver wa-tunnel        # state
journalctl --user -u waserver -f                  # server logs
systemctl --user restart waserver                 # after rebuilding bin/waserver
systemctl --user disable --now waserver wa-tunnel # stop hosting
```

The unit files live in `deploy/systemd-user/` (copy them to
`~/.config/systemd/user/`). `deploy/waserver.service` is a system-wide
variant.

---

## How it fits together

```
WhatsApp ──► whatsmeow ──► processor ──┬─► state: messages, chats, reactions, receipts, polls
                                       └─► event log (same transaction, before the ack)
                                                 │
                    ┌────────────────────────────┼─────────────────────────────┐
             named consumers               webhooks (each one a           SSE stream
       GET /api/events + ack, or        consumer with a stored cursor;    (resume with
       claim/ack/nack (lease mode)      ordered, signed, retried)         Last-Event-ID)
```

- **State tables** answer questions ("what's in this chat?", "who read my
  message?") and back replies, forwards and media downloads.
- **The event log** is how you *react* to what happens. Event types:
  `message.received`, `message.sent`, `message.edited`, `message.deleted`,
  `reaction.changed`, `poll.voted`, `receipt.updated`,
  `group.participants_changed`, `group.updated`, `group.joined`, `session.*`.
  Event ids only increase and are the same on every transport, so dedupe on
  them. Typing and presence updates are live-only (SSE).
- **Retention**: messages and events are kept for `WA_MESSAGE_RETENTION`
  (default 24 h). Events are pruned earlier once every consumer, webhooks
  included, has acknowledged them.

A minimal consumer loop:

```bash
curl -X POST $BASE/api/consumers -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"name": "my-bot", "types": ["message.received"], "from_me": false}'

while true; do
  page=$(curl -s "$BASE/api/events?consumer=my-bot&wait=60s" -H "Authorization: Bearer $KEY")
  echo "$page" | jq -c '.events[]'            # process events
  cursor=$(echo "$page" | jq '.next_cursor')
  curl -s -X POST $BASE/api/events/ack -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
    -d "{\"consumer\": \"my-bot\", \"up_to_seq\": $cursor}" >/dev/null
done
```

`/docs` has the full details: lease mode for worker pools, webhook signature
verification, SSE in the browser, recipes and the error codes.

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `WA_LISTEN_ADDR` | `:8080` | HTTP listen address (`127.0.0.1:8081` behind the tunnel) |
| `WA_DATA_DIR` | `./data` | Session, database, media cache |
| `WA_API_KEY` | generated | API key; generated and saved to `data/api_key` if unset |
| `WA_LOG_LEVEL` / `WA_LOG_JSON` | `info` / `false` | Logging |
| `WA_DEVICE_NAME` | `WhatsApp Automation` | Name in Linked devices |
| `WA_MESSAGE_RETENTION` | `24h` | How long messages and events are kept |
| `WA_CLEANUP_INTERVAL` | `5m` | How often expired data is pruned |
| `WA_STORE_HISTORY` | `false` | Also store history-sync messages (no events are created for them) |
| `WA_IGNORE_STATUS` | `true` | Ignore contacts' status updates |
| `WA_AUTO_DOWNLOAD_MEDIA` | `false` | Download media on arrival instead of on request |
| `WA_MAX_DOWNLOAD_SIZE` / `WA_MAX_UPLOAD_SIZE` | `100MB` | Media size limits |
| `WA_SEND_RATE_PER_MINUTE` / `WA_SEND_BURST` | `60` / `10` | Global send rate limit (0 = unlimited) |
| `WA_FETCH_TIMEOUT` | `60s` | Timeout for fetching media URLs |
| `WA_NUMBER_CHECK_CACHE` | `24h` | Cache for "is this number on WhatsApp" |
| `WA_FFMPEG_PATH` | `ffmpeg` | ffmpeg binary (ffprobe alongside) |
| `WA_PRESENCE` | `unavailable` | Presence after connecting: `available`, `unavailable`, `none` |
| `WA_AUTO_MARK_READ` | `false` | Send read receipts for every incoming message |
| `WA_WEBHOOK_URL` / `WA_WEBHOOK_SECRET` / `WA_WEBHOOK_EVENTS` / `WA_WEBHOOK_TIMEOUT` | – / – / `*` / `15s` | A webhook defined by the environment (in addition to `/api/webhooks`) |
| `CLOUDFLARE_TUNNEL_TOKEN` | – | Used by `scripts/tunnel.sh` and the compose `tunnel` service |

`WA_PRESENCE=unavailable` keeps notifications arriving on your phone. With
`available`, WhatsApp treats the linked device as active and mutes the phone,
but you receive typing and presence updates.

---

## Operating notes

- **Data directory:** `data/whatsmeow.db` holds the session keys. Anyone with
  it can act as your WhatsApp account, so protect and back it up like a
  password. `data/app.db` holds the event log, consumers, webhooks and state.
  `data/media/` is the attachment cache. Files are created owner-only.
- **One process per session:** two servers on the same `data/` disconnect each
  other (`stream replaced` in the logs).
- **Reliability:** an incoming event is acknowledged to WhatsApp only after
  its state changes and log entry have been committed together. A crash causes
  a redelivery (deduplicated), never a lost or half-recorded event. Messages
  that arrive while the server is down are delivered on reconnect.
- **The chat list** is built from the history WhatsApp sends right after
  pairing, the joined-groups list, and every message since. WhatsApp has no
  "list chats" call for linked devices.
- **Phone numbers vs LIDs:** WhatsApp increasingly addresses people by an
  anonymous ID (`…@lid`). The server maps these to phone numbers whenever
  WhatsApp shares the mapping. The LID is still available as `sender_lid` /
  `alt_jid`.
- **Staying linked:** WhatsApp logs out a linked device it considers
  inactive (here about five weeks after pairing), and sending messages doesn't
  count as activity. The "Last active" time under Linked devices only moves
  when the device sends a `unified_session` ping, which official clients send
  while open. The server sends one on every connect and at least once a day,
  without going online, so `WA_PRESENCE=unavailable` is safe long term. To
  check, open WhatsApp → Linked devices: "Last active" should be within the
  last day.
- **Updates:** WhatsApp changes its protocol regularly. If the logs say the
  client is outdated, update whatsmeow
  (`go get go.mau.fi/whatsmeow@latest && go build ./...`).

## Development

```bash
make test      # unit tests (store, event log, consumers/leases, processor, webhooks, API, OpenAPI coverage)
make race      # the same with the race detector
make lint      # go vet + gofmt check
```

```
cmd/waserver/        entry point
internal/config/     environment configuration
internal/wa/         whatsmeow session, event processing, sending, media
internal/store/      SQLite: event log, consumers/leases, webhooks, messages, chats, polls
internal/events/     event types and the live (SSE-only) hub
internal/webhook/    webhook workers (log consumers with retries)
internal/api/        HTTP handlers, pairing page, OpenAPI spec, docs pages
scripts/tunnel.sh    runs the Cloudflare Tunnel from .env
deploy/              systemd units (systemd-user/ for user services); gcp/ = GCP VM setup + runbook
.claude/skills/      Claude Code skill for using the API (SKILL.md, reference.md, scripts/wa)
CLAUDE.md            project context for Claude Code
```
