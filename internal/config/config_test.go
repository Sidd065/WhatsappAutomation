package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEnvSize(t *testing.T) {
	cases := map[string]int64{"": 7, "100": 100, "16MB": 16 << 20, "512kb": 512 << 10, "1GB": 1 << 30, "10 B": 10}
	for in, want := range cases {
		t.Setenv("X_SIZE", in)
		got, err := envSize("X_SIZE", 7)
		if err != nil || got != want {
			t.Errorf("envSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	t.Setenv("X_SIZE", "lots")
	if _, err := envSize("X_SIZE", 0); err == nil {
		t.Error("invalid size accepted")
	}
}

func TestLoadDefaultsAndGeneratedKey(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("WA_DATA_DIR", filepath.Join(dir, "data"))
	t.Setenv("WA_API_KEY", "")
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.MessageRetention != 24*time.Hour || c.SendRatePerMinute != 60 || c.PresenceOnConnect != "unavailable" || !c.IgnoreStatus {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if !c.APIKeyGenerated || len(c.APIKey) != 48 {
		t.Fatalf("api key not generated: %q", c.APIKey)
	}
	info, err := os.Stat(c.APIKeyPath())
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("api key file: %v %v", info, err)
	}
	again, err := Load()
	if err != nil || again.APIKey != c.APIKey || again.APIKeyGenerated {
		t.Fatalf("key should be reused: %+v %v", again, err)
	}
}

func TestDotEnvDoesNotOverrideEnvironment(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	env := "# comment\nWA_LOG_LEVEL=debug\nexport WA_DEVICE_NAME=\"From File\"\nWA_SEND_BURST=3\n"
	if err := os.WriteFile(".env", []byte(env), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WA_DATA_DIR", filepath.Join(dir, "data"))
	t.Setenv("WA_API_KEY", "k")
	t.Setenv("WA_SEND_BURST", "5") // real environment wins
	// Variables only set by the .env file must be cleaned up after the test.
	for _, k := range []string{"WA_LOG_LEVEL", "WA_DEVICE_NAME"} {
		old, had := os.LookupEnv(k)
		_ = os.Unsetenv(k)
		t.Cleanup(func() {
			if had {
				_ = os.Setenv(k, old)
			} else {
				_ = os.Unsetenv(k)
			}
		})
	}
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.LogLevel != "debug" || c.DeviceName != "From File" || c.SendBurst != 5 {
		t.Fatalf("got level=%s name=%s burst=%d", c.LogLevel, c.DeviceName, c.SendBurst)
	}
}

func TestInvalidValuesRejected(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("WA_DATA_DIR", filepath.Join(dir, "data"))
	t.Setenv("WA_API_KEY", "k")
	for k, v := range map[string]string{"WA_PRESENCE": "online", "WA_MESSAGE_RETENTION": "10s", "WA_AUTO_MARK_READ": "maybe"} {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, v)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), k) {
				t.Fatalf("expected error mentioning %s, got %v", k, err)
			}
		})
	}
}
