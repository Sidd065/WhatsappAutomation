// Package config loads server configuration from environment variables
// (optionally seeded from a .env file in the working directory).
package config

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddr string
	DataDir    string
	APIKey     string
	// APIKeyGenerated is true when the key was freshly generated on this start.
	APIKeyGenerated bool
	LogLevel        string
	LogJSON         bool
	DeviceName      string

	MessageRetention time.Duration
	CleanupInterval  time.Duration
	// StoreHistory controls whether messages from the initial history sync are
	// put into the message store (they are always used for chat metadata).
	StoreHistory bool
	// IgnoreStatus drops status updates (stories) posted by contacts.
	IgnoreStatus bool

	AutoDownloadMedia bool
	MaxDownloadSize   int64
	MaxUploadSize     int64
	FetchTimeout      time.Duration

	SendRatePerMinute int
	SendBurst         int

	AutoMarkRead       bool
	PresenceOnConnect  string
	FFmpegPath         string
	NumberCheckCache   time.Duration
	WebhookURL         string
	WebhookSecret      string
	WebhookEvents      []string
	WebhookTimeout     time.Duration
	WebhookMaxAttempts int
}

func Load() (*Config, error) {
	loadDotEnv(".env")

	c := &Config{
		ListenAddr:         env("WA_LISTEN_ADDR", ":8080"),
		DataDir:            env("WA_DATA_DIR", "./data"),
		APIKey:             env("WA_API_KEY", ""),
		LogLevel:           strings.ToLower(env("WA_LOG_LEVEL", "info")),
		DeviceName:         env("WA_DEVICE_NAME", "WhatsApp Automation"),
		PresenceOnConnect:  strings.ToLower(env("WA_PRESENCE", "unavailable")),
		FFmpegPath:         env("WA_FFMPEG_PATH", "ffmpeg"),
		WebhookURL:         env("WA_WEBHOOK_URL", ""),
		WebhookSecret:      env("WA_WEBHOOK_SECRET", ""),
		WebhookEvents:      splitList(env("WA_WEBHOOK_EVENTS", "*")),
		WebhookMaxAttempts: 6,
	}
	var err error
	parse := func(f func() error) {
		if err == nil {
			err = f()
		}
	}
	parse(func() (e error) { c.LogJSON, e = envBool("WA_LOG_JSON", false); return })
	parse(func() (e error) { c.MessageRetention, e = envDuration("WA_MESSAGE_RETENTION", 24*time.Hour); return })
	parse(func() (e error) { c.CleanupInterval, e = envDuration("WA_CLEANUP_INTERVAL", 5*time.Minute); return })
	parse(func() (e error) { c.StoreHistory, e = envBool("WA_STORE_HISTORY", false); return })
	parse(func() (e error) { c.IgnoreStatus, e = envBool("WA_IGNORE_STATUS", true); return })
	parse(func() (e error) { c.AutoDownloadMedia, e = envBool("WA_AUTO_DOWNLOAD_MEDIA", false); return })
	parse(func() (e error) { c.MaxDownloadSize, e = envSize("WA_MAX_DOWNLOAD_SIZE", 100<<20); return })
	parse(func() (e error) { c.MaxUploadSize, e = envSize("WA_MAX_UPLOAD_SIZE", 100<<20); return })
	parse(func() (e error) { c.FetchTimeout, e = envDuration("WA_FETCH_TIMEOUT", 60*time.Second); return })
	parse(func() (e error) { c.SendRatePerMinute, e = envInt("WA_SEND_RATE_PER_MINUTE", 60); return })
	parse(func() (e error) { c.SendBurst, e = envInt("WA_SEND_BURST", 10); return })
	parse(func() (e error) { c.AutoMarkRead, e = envBool("WA_AUTO_MARK_READ", false); return })
	parse(func() (e error) { c.NumberCheckCache, e = envDuration("WA_NUMBER_CHECK_CACHE", 24*time.Hour); return })
	parse(func() (e error) { c.WebhookTimeout, e = envDuration("WA_WEBHOOK_TIMEOUT", 15*time.Second); return })
	if err != nil {
		return nil, err
	}

	switch c.PresenceOnConnect {
	case "available", "unavailable", "none":
	default:
		return nil, fmt.Errorf("WA_PRESENCE must be one of available, unavailable, none (got %q)", c.PresenceOnConnect)
	}
	if c.MessageRetention < time.Minute {
		return nil, errors.New("WA_MESSAGE_RETENTION must be at least 1m")
	}
	if c.CleanupInterval < time.Second {
		return nil, errors.New("WA_CLEANUP_INTERVAL must be at least 1s")
	}

	if err := os.MkdirAll(c.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("creating data dir: %w", err)
	}
	if err := os.MkdirAll(c.MediaDir(), 0o700); err != nil {
		return nil, fmt.Errorf("creating media dir: %w", err)
	}
	if c.APIKey == "" {
		if err := c.loadOrGenerateAPIKey(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Config) WhatsmeowDBPath() string { return filepath.Join(c.DataDir, "whatsmeow.db") }
func (c *Config) AppDBPath() string       { return filepath.Join(c.DataDir, "app.db") }
func (c *Config) MediaDir() string        { return filepath.Join(c.DataDir, "media") }
func (c *Config) APIKeyPath() string      { return filepath.Join(c.DataDir, "api_key") }

func (c *Config) loadOrGenerateAPIKey() error {
	data, err := os.ReadFile(c.APIKeyPath())
	if err == nil {
		c.APIKey = strings.TrimSpace(string(data))
		if c.APIKey != "" {
			return nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("reading api key file: %w", err)
	}
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	c.APIKey = hex.EncodeToString(buf)
	c.APIKeyGenerated = true
	if err := os.WriteFile(c.APIKeyPath(), []byte(c.APIKey+"\n"), 0o600); err != nil {
		return fmt.Errorf("writing api key file: %w", err)
	}
	return nil
}

// loadDotEnv sets variables from a KEY=VALUE file without overriding
// variables already present in the environment. Missing file is not an error.
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if len(val) >= 2 && (val[0] == '"' && val[len(val)-1] == '"' || val[0] == '\'' && val[len(val)-1] == '\'') {
			val = val[1 : len(val)-1]
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func envBool(key string, def bool) (bool, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: invalid boolean %q", key, v)
	}
	return b, nil
}

func envInt(key string, def int) (int, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	i, err := strconv.Atoi(v)
	if err != nil || i < 0 {
		return 0, fmt.Errorf("%s: invalid non-negative integer %q", key, v)
	}
	return i, nil
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration %q (examples: 30s, 15m, 24h)", key, v)
	}
	return d, nil
}

// envSize parses sizes like "100MB", "512KB", "1GB" or plain bytes.
func envSize(key string, def int64) (int64, error) {
	v := strings.ToUpper(env(key, ""))
	if v == "" {
		return def, nil
	}
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10}, {"B", 1}} {
		if strings.HasSuffix(v, u.suffix) {
			mult = u.mult
			v = strings.TrimSpace(strings.TrimSuffix(v, u.suffix))
			break
		}
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s: invalid size (examples: 16MB, 512KB)", key)
	}
	return n * mult, nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
