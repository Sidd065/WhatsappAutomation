# CLAUDE.md

A self-hosted REST API (Go) that links **one WhatsApp account** as a linked
device through [whatsmeow](https://github.com/tulir/whatsmeow). It can send
every message type and records everything that happens on the account in a
**durable event log**. Clients read the log through named consumers
(long-polling, cursor or lease mode), webhooks or SSE.

- `README.md`: running, hosting and operating the server.
- `internal/api/openapi.yaml`: the user-facing API guide, served at `/docs`.
- `.claude/skills/whatsapp-automation/`: a skill for *using* the API from
  any project. It takes the base URL and key from `WA_API_URL` and
  `WA_API_KEY`.

## Commands

The Go toolchain is in `~/.local/go/bin`, which isn't on `PATH`, so run
`export PATH=$HOME/.local/go/bin:$PATH` first.

```bash
go build -o bin/waserver ./cmd/waserver     # or: make build
make test                                   # go test ./...
make race                                   # CGO_ENABLED=1 go test -race ./...
make lint                                   # go vet + gofmt check
go test ./internal/api -run TestOpenAPI     # after touching the spec or routes
```

`TestOpenAPI*` validates the spec with kin-openapi and checks that every
`/api/` route is documented, in both directions. It also catches YAML keys
split by an unquoted `: ` or comma, so quote such descriptions.

### The dev-box deployment

The server and tunnel run as **systemd user services** (lingering is enabled):

```bash
export XDG_RUNTIME_DIR=/run/user/$(id -u)   # needed in non-login shells
systemctl --user restart waserver           # after rebuilding bin/waserver
systemctl --user status waserver wa-tunnel
journalctl --user -u waserver -f
```

- **Hosting:** published at `https://openai-call-analysis.squareyards.com`
  through a remotely managed Cloudflare Tunnel whose ingress routes to
  `http://localhost:8081`. The server must listen on `127.0.0.1:8081`
  (`WA_LISTEN_ADDR` in `.env`).
- **One process per session:** only one process may use `data/` at a time.
  Two sessions kick each other off with `stream replaced`. Stop the service
  before running another server against `data/`.
- **Killing processes:** use `pkill -x waserver` or a PID. `pkill -f` matches
  your own shell command and kills it.
- **Leave other tunnels alone:** another, unrelated cloudflared runs on this
  machine (a quick tunnel to :8787). Don't touch it.

### The GCP deployment (vm-whatsapp-dev-01)

Two numbers, one container each: `docker-compose.gcp.yml` runs `wa1` on host
port 8081 (`data/wa1`) and `wa2` on 8082 (`data/wa2`); `.env` selects that
file and holds `WA1_API_KEY` / `WA2_API_KEY`. All egress goes through the SQY
VPN with a kill switch, and no Cloudflare Tunnel runs there.
`deploy/gcp/README.md` covers the host setup, rollouts and operations.

## Secrets and personal data

- **Gitignored:** `.env` (`CLOUDFLARE_TUNNEL_TOKEN`, `WA_API_KEY`,
  `WA_LISTEN_ADDR`, mode 0600) and `data/`. `data/` holds `whatsmeow.db`
  (session keys, which give full control of the account), `app.db`,
  `api_key` and the `media/` cache.
- **Never print the tunnel token or the API key.** Read the key into a
  variable: `KEY=$(cat data/api_key)`.
- **No real data in the repo.** Tests and spec examples use fictional
  values: `919876543210`, `9198000000xx`, `120363012345678901@g.us`,
  `123456789012345@lid`. Never commit real phone numbers, JIDs, names or
  keys.

## Live testing rules

- **The linked account** is a dedicated test account.
- **Recipients:** message *only* the owner's approved test recipients, which
  are the owner's own number and the "Test" group. They're deliberately not
  written in the repo; local Claude memory has them, otherwise ask the owner.
- **The Test group has other members:** never change its name, photo,
  settings or members, and don't act on their messages beyond observing.
- **Calls:** WhatsApp calling is out of scope.
- **Local env for the skill:**
  `export WA_API_URL=http://127.0.0.1:8081 WA_API_KEY=$(cat data/api_key)`.

## Layout

```
cmd/waserver/        main: config, store, WhatsApp manager, webhook dispatcher, HTTP server; `healthcheck` subcommand
internal/config/     env/.env configuration (WA_*)
internal/wa/         manager.go (client lifecycle, pairing), processor.go (incoming events → state + log),
                     send.go (all sends + react/edit/revoke/vote), convert.go (protobuf → model.Message),
                     media.go (fetch/convert with ffmpeg, upload/download), jid.go (recipient parsing)
internal/store/      SQLite app DB: store.go (open, migrations, InTx, prune), events.go (the log),
                     consumers.go (cursors, leases), webhooks.go, messages.go, chats.go, polls.go
internal/events/     event type constants, filters, and the in-memory hub for live-only events
internal/webhook/    dispatcher: one ordered worker per webhook, signed deliveries, persisted retries
internal/api/        handlers per area, auth/idempotency/rate-limit middleware, pair page, docs pages, openapi.yaml
internal/model/      JSON types shared by the API, the log payloads and the store
deploy/              systemd units (systemd-user/ runs on dev-box); gcp/ = GCP VM setup + runbook
scripts/tunnel.sh    runs cloudflared with the token from .env
```

## Invariants: don't break these

- **Ack after store.** The whatsmeow client runs with `SynchronousAck`,
  `EnableDecryptedEventBuffer` and `AddEventHandlerWithSuccessStatus`.
  `Processor.Handle` returns `false` when persisting fails, and WhatsApp then
  redelivers. Never report success before the state change and its event
  have committed.
- **One transaction per incoming event.** `Store.InTx` puts the `*sql.Tx` in
  the context, and every store method uses `s.conn(ctx)`, so nested calls
  join the same transaction.
  - Side effects belong in `afterCommit` hooks. Examples are waking
    long-pollers (`notifyAppend`) and deleting media files.
  - The app DB has a single connection (`SetMaxOpenConns(1)`), so never make
    network calls (whatsmeow, HTTP) inside `InTx`. Do enrichment before the
    transaction starts.
- **The event log.** It lives in the `events` table.
  - **ids:** each event's `seq` comes from AUTOINCREMENT and only increases.
    It is the event id on every transport: the consumer API, webhooks
    (`X-Event-ID`) and the SSE `id:`.
  - **Head:** read from `sqlite_sequence`.
  - **Dedupe:** redeliveries are deduplicated with `processedOnce` /
    `MarkProcessed` (the `event_dedupe` table).
  - **next_cursor** is the *scan* position, which can be past events that
    didn't match the filter. Consumers acknowledge `next_cursor`, not the last
    event id.
- **State vs events.**
  - `messages`, `chats`, `reactions`, `receipts`, `polls` and `poll_votes`
    are state, used for queries, replies, forwards and media.
  - Reactions, edits, deletes, votes and group changes are *events that update
    state*, never message rows.
  - `receipt.updated` is only emitted for stored outgoing messages
    (`OutgoingIDs`). That drops receipts for protocol messages.
- **Live-only types.** `presence`, `chat.presence` and
  `message.undecryptable` go through `events.Hub` to SSE only, and never into
  the log.
- **Webhooks.** Each webhook is a consumer named `webhook:<id>`.
  - **Delivery:** one event at a time, in order, signed with HMAC-SHA256 over
    `"<X-Timestamp>.<body>"`.
  - **Retries:** backoff 2s, 10s, 30s, 1m, 2m, 5m, then 10m. Failure state and
    `next_retry_at` are persisted and honored after a restart.
- **Pruning.** Events go when `WA_MESSAGE_RETENTION` expires, or earlier
  once every consumer's cursor has passed them.
- **Migrations.** They're the numbered `migrations` slice in
  `internal/store/store.go`. Append a new version; never edit one that has
  shipped.
- **Long-polls** are capped at 90s, because Cloudflare cuts origin responses
  that take more than 100s to start.
- **SQLite** uses `modernc.org/sqlite` (pure Go) with WAL,
  `busy_timeout(15000)` and `_txlock=immediate`. The last one prevents
  SQLITE_BUSY when a read transaction upgrades to a write.
- **Locking.** Never hold `Manager.mu` while calling into whatsmeow, because
  whatsmeow calls back into event handlers. `resetDevice` swaps the client
  under the lock and disconnects it outside.
- **LIDs.** WhatsApp addresses many users by LID (`…@lid`).
  - Output prefers phone-number JIDs when the mapping is known, with the LID
    in `sender_lid` / `alt_jid`.
  - `IsOnWhatsApp` returns the LID as `JID`, so use `resp.PhoneNumber`.
- **Stay active.** `newClient` sets `UnifiedSessionInterval` and `keepActive`
  re-sends the `unified_session` ping daily. Without it WhatsApp's "Last
  active" for the device stays at the pairing time (sends don't count) and the
  device is logged out for inactivity after about five weeks. If a whatsmeow
  upgrade changes `DangerousInternals().SendUnifiedSession`, keep a daily ping.

## Conventions

- **Errors.** Handlers return errors such as `errBadRequest(...)` or a
  mapped whatsmeow error. The API writes `{"error": {"code", "message"}}`.
  Codes are listed in the spec's *Errors* section.
- **Idempotency.** Send and action endpoints are wrapped in `s.idempotent`,
  which honors the `Idempotency-Key` header.
- **New endpoints.** Register the route in `server.go`, document it in
  `openapi.yaml` (or the test fails), and add a handler test in
  `internal/api/api_test.go`.
- **Docs pages.** `/docs` is Scalar and `/docs/swagger` is Swagger UI. Both
  are pinned CDN versions. `/openapi.yaml` gets its server URL from
  `X-Forwarded-Proto`/`Host`. Only `/healthz` is public; everything else
  needs the key (`Authorization: Bearer`, `X-API-Key`, or `?key=` for browser
  pages).
