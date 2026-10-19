// Command waserver runs the WhatsApp automation REST server.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/api"
	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/events"
	"whatsapp-automation/internal/store"
	"whatsapp-automation/internal/wa"
	"whatsapp-automation/internal/webhook"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	// Session keys and messages live in the data dir: keep new files private.
	setPrivateUmask()

	cfg, err := config.Load()
	if err != nil {
		l := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr})
		l.Fatal().Err(err).Msg("Invalid configuration")
	}
	log := newLogger(cfg)

	if cfg.APIKeyGenerated {
		log.Warn().Str("api_key", cfg.APIKey).Str("saved_to", cfg.APIKeyPath()).
			Msg("Generated a new API key (set WA_API_KEY to choose your own)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(cfg.AppDBPath(), cfg.MediaDir(), cfg.MessageRetention, log.With().Str("component", "store").Logger())
	if err != nil {
		log.Fatal().Err(err).Msg("Opening message store")
	}
	defer st.Close()

	mgr, err := wa.NewManager(ctx, cfg, log)
	if err != nil {
		log.Fatal().Err(err).Msg("Initializing WhatsApp client")
	}

	hub := events.NewHub()
	media := wa.NewMediaService(mgr, st, cfg, log.With().Str("component", "media").Logger())
	proc := wa.NewProcessor(mgr, cfg, st, hub, media, log.With().Str("component", "events").Logger())
	sender := wa.NewSender(mgr, proc, media, st, hub, cfg, log.With().Str("component", "send").Logger())
	hooks := webhook.New(cfg, st, log.With().Str("component", "webhooks").Logger())

	media.Start(ctx, 2)
	go st.RunJanitor(ctx, cfg.CleanupInterval)
	if err := hooks.Start(ctx); err != nil {
		log.Fatal().Err(err).Msg("Starting webhook dispatcher")
	}

	srv := api.NewServer(api.Deps{
		Config: cfg, Log: log, Manager: mgr, Processor: proc, Sender: sender,
		Media: media, Store: st, Hub: hub, Webhooks: hooks,
	})
	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		log.Info().Str("addr", cfg.ListenAddr).Msg("HTTP server listening")
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal().Err(err).Msg("HTTP server failed")
		}
	}()

	if err := mgr.Start(); err != nil {
		log.Error().Err(err).Msg("Starting WhatsApp connection failed (will keep serving the API)")
	}

	<-ctx.Done()
	log.Info().Msg("Shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	hooks.Stop()
	mgr.Stop()
}

// healthcheck probes the local /healthz endpoint (used by the Docker
// HEALTHCHECK, so the image doesn't need curl).
func healthcheck() int {
	addr := os.Getenv("WA_LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + addr + "/healthz")
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func newLogger(cfg *config.Config) zerolog.Logger {
	level, err := zerolog.ParseLevel(cfg.LogLevel)
	if err != nil || level == zerolog.NoLevel {
		level = zerolog.InfoLevel
	}
	zerolog.TimeFieldFormat = time.RFC3339
	var log zerolog.Logger
	if cfg.LogJSON {
		log = zerolog.New(os.Stderr)
	} else {
		log = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"})
	}
	return log.Level(level).With().Timestamp().Logger()
}
