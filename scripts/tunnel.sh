#!/usr/bin/env bash
# Publishes the server through the Cloudflare Tunnel configured in .env.
# The tunnel's public hostname routes to http://localhost:8081, so the server
# must listen there (WA_LISTEN_ADDR=127.0.0.1:8081 in .env).
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
# shellcheck disable=SC1091
. ./.env
set +a
: "${CLOUDFLARE_TUNNEL_TOKEN:?set CLOUDFLARE_TUNNEL_TOKEN in .env}"
exec cloudflared tunnel --no-autoupdate run --token "$CLOUDFLARE_TUNNEL_TOKEN"
