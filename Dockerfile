# syntax=docker/dockerfile:1

FROM golang:1.27-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Pure-Go SQLite driver: no cgo needed.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/waserver ./cmd/waserver

FROM debian:trixie-slim
# ffmpeg converts voice notes (OGG/Opus), videos (H.264 MP4) and stickers (WebP).
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates ffmpeg tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin wa \
 && mkdir -p /data && chown wa /data
COPY --from=build /out/waserver /usr/local/bin/waserver
USER wa
ENV WA_DATA_DIR=/data \
    WA_LISTEN_ADDR=:8080
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD ["waserver", "healthcheck"]
ENTRYPOINT ["waserver"]
