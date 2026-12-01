package wa

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"whatsapp-automation/internal/config"
)

// A linked device that never sends a unified_session ping keeps its pairing
// time as "Last active" and WhatsApp logs it out for inactivity after about
// five weeks, however much it sends. Every client must ping at least daily.
func TestClientsStayActive(t *testing.T) {
	if activeInterval <= 0 || activeInterval > 7*24*time.Hour {
		t.Fatalf("activeInterval = %v, want a positive interval of at most a week", activeInterval)
	}
	cfg := &config.Config{DataDir: t.TempDir(), DeviceName: "test"}
	mgr, err := NewManager(context.Background(), cfg, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Stop)
	if got := mgr.Client().UnifiedSessionInterval; got != activeInterval {
		t.Fatalf("UnifiedSessionInterval = %v, want %v", got, activeInterval)
	}
	// A logout swaps in a client for a fresh device; it must keep pinging too.
	mgr.resetDevice()
	if got := mgr.Client().UnifiedSessionInterval; got != activeInterval {
		t.Fatalf("after resetDevice: UnifiedSessionInterval = %v, want %v", got, activeInterval)
	}
}
