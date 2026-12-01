// Package wa owns the whatsmeow client: session persistence, pairing,
// connection lifecycle and fan-out of WhatsApp events to the rest of the app.
package wa

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mdp/qrterminal/v3"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	_ "modernc.org/sqlite"

	"whatsapp-automation/internal/config"
)

// Session states reported by Status.
const (
	StateLoggedOut    = "logged_out"   // no session and no pairing in progress
	StatePairing      = "pairing"      // pairing websocket open, QR / pair code available
	StateConnecting   = "connecting"   // session exists, connecting to WhatsApp
	StateConnected    = "connected"    // session exists and the socket is authenticated
	StateDisconnected = "disconnected" // session exists, socket is down (auto-reconnect in progress)
)

// activeInterval is how often this linked device tells WhatsApp it is in use,
// with the unified_session ping that official clients send while open.
// WhatsApp's "Last active" for a linked device only moves on that ping:
// whatsmeow sends it when pairing and when presence becomes available, and
// sending messages doesn't count. With WA_PRESENCE=unavailable nothing else
// refreshes it, so WhatsApp logs the device out for inactivity about five
// weeks after pairing.
const activeInterval = 24 * time.Hour

var (
	ErrNotLoggedIn     = errors.New("not logged in: pair a phone first (see /pair or POST /api/session/pair)")
	ErrNotConnected    = errors.New("not connected to WhatsApp right now (reconnecting); try again shortly")
	ErrAlreadyLoggedIn = errors.New("already logged in; log out first to pair a different phone")
)

// EventHandler receives every whatsmeow event. Returning false marks the
// event as not handled; for messages that means WhatsApp will redeliver it.
type EventHandler func(evt any) bool

type Manager struct {
	cfg       *config.Config
	log       zerolog.Logger
	waLog     waLog.Logger
	container *sqlstore.Container

	mu             sync.RWMutex
	client         *whatsmeow.Client
	pairing        *pairingSession
	lastError      string
	connectedSince time.Time
	handlers       []EventHandler
	keepActiveOnce sync.Once

	ctx    context.Context
	cancel context.CancelFunc
}

func (ps *pairingSession) finish() { ps.doneOnce.Do(func() { close(ps.done) }) }

type pairingSession struct {
	ready     chan struct{} // closed when the first QR code arrives (socket is up)
	readyOnce sync.Once
	done      chan struct{}
	doneOnce  sync.Once
	qrCode    string
	qrExpires time.Time
	pairCode  string
	pairPhone string
	startedAt time.Time
}

// Status is a snapshot of the session for the API.
type Status struct {
	State          string         `json:"state"`
	LoggedIn       bool           `json:"logged_in"`
	Connected      bool           `json:"connected"`
	JID            string         `json:"jid,omitempty"`
	LID            string         `json:"lid,omitempty"`
	Phone          string         `json:"phone,omitempty"`
	PushName       string         `json:"push_name,omitempty"`
	BusinessName   string         `json:"business_name,omitempty"`
	Platform       string         `json:"platform,omitempty"`
	ConnectedSince *time.Time     `json:"connected_since,omitempty"`
	Pairing        *PairingStatus `json:"pairing,omitempty"`
	LastError      string         `json:"last_error,omitempty"`
}

type PairingStatus struct {
	QRAvailable bool       `json:"qr_available"`
	QRExpiresAt *time.Time `json:"qr_expires_at,omitempty"`
	PairCode    string     `json:"pair_code,omitempty"`
	PairPhone   string     `json:"pair_phone,omitempty"`
	StartedAt   time.Time  `json:"started_at"`
}

func NewManager(ctx context.Context, cfg *config.Config, log zerolog.Logger) (*Manager, error) {
	store.SetOSInfo(cfg.DeviceName, [3]uint32{1, 0, 0})
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()

	wlog := waLog.Zerolog(log.With().Str("component", "whatsmeow").Logger())
	dsn := "file:" + cfg.WhatsmeowDBPath() +
		"?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(15000)&_pragma=synchronous(NORMAL)" +
		// Immediate transactions take the write lock up front (waiting on
		// busy_timeout) instead of failing with SQLITE_BUSY when a deferred
		// read transaction later tries to upgrade to a write.
		"&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening session db: %w", err)
	}
	container := sqlstore.NewWithDB(db, "sqlite", wlog.Sub("store"))
	if err := container.Upgrade(ctx); err != nil {
		return nil, fmt.Errorf("upgrading session db: %w", err)
	}
	m := &Manager{cfg: cfg, log: log, waLog: wlog, container: container}
	m.ctx, m.cancel = context.WithCancel(context.Background())

	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading device: %w", err)
	}
	m.client = m.newClient(device)
	return m, nil
}

func (m *Manager) newClient(device *store.Device) *whatsmeow.Client {
	cli := whatsmeow.NewClient(device, m.waLog.Sub("client"))
	cli.EnableAutoReconnect = true
	cli.InitialAutoReconnect = true
	// Only ack messages to WhatsApp once our handlers have persisted them, and
	// keep decrypted plaintext buffered so redeliveries can still be decrypted.
	cli.SynchronousAck = true
	cli.EnableDecryptedEventBuffer = true
	cli.UseRetryMessageStore = true
	cli.AutomaticMessageRerequestFromPhone = true
	// Send the unified_session ping on every (re)connect, at most once per
	// activeInterval; keepActive covers connections that stay up for days.
	cli.UnifiedSessionInterval = activeInterval
	cli.BackgroundEventCtx = m.ctx
	cli.AddEventHandlerWithSuccessStatus(m.dispatch)
	return cli
}

// OnEvent registers an app-level handler. Must be called before Start.
func (m *Manager) OnEvent(h EventHandler) {
	m.mu.Lock()
	m.handlers = append(m.handlers, h)
	m.mu.Unlock()
}

// Client returns the current whatsmeow client. It is replaced after a logout,
// so callers should not cache it across requests.
func (m *Manager) Client() *whatsmeow.Client {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.client
}

// ReadyClient returns the client if it is logged in and connected.
func (m *Manager) ReadyClient() (*whatsmeow.Client, error) {
	cli := m.Client()
	if cli.Store.ID == nil {
		return nil, ErrNotLoggedIn
	}
	if !cli.IsConnected() || !cli.IsLoggedIn() {
		return nil, ErrNotConnected
	}
	return cli, nil
}

// OwnJID returns the logged-in account's phone-number JID (without device).
func (m *Manager) OwnJID() types.JID {
	cli := m.Client()
	if cli.Store.ID == nil {
		return types.EmptyJID
	}
	return cli.Store.ID.ToNonAD()
}

// OwnLID returns the logged-in account's LID (without device), if known.
func (m *Manager) OwnLID() types.JID {
	cli := m.Client()
	if cli.Store.ID == nil {
		return types.EmptyJID
	}
	return cli.Store.LID.ToNonAD()
}

func (m *Manager) Start() error {
	m.keepActiveOnce.Do(func() { go m.keepActive() })
	cli := m.Client()
	if cli.Store.ID == nil {
		m.log.Info().Msg("No WhatsApp session yet. Open /pair in a browser or call POST /api/session/pair to link a phone.")
		_, err := m.StartPairing()
		return err
	}
	m.log.Info().Str("jid", cli.Store.ID.String()).Msg("Restoring saved WhatsApp session")
	return cli.ConnectContext(m.ctx)
}

// Reconnect drops and re-establishes the WhatsApp socket.
func (m *Manager) Reconnect() error {
	cli := m.Client()
	if cli.Store.ID == nil {
		return ErrNotLoggedIn
	}
	cli.Disconnect()
	return cli.ConnectContext(m.ctx)
}

func (m *Manager) Stop() {
	m.cancel()
	m.Client().Disconnect()
	if err := m.container.Close(); err != nil {
		m.log.Warn().Err(err).Msg("Closing session db")
	}
}

// StartPairing opens a pairing websocket (QR codes start flowing) if one isn't
// already open. It returns once the socket is up and the first QR is available.
func (m *Manager) StartPairing() (*pairingSession, error) {
	m.mu.Lock()
	cli := m.client
	if cli.Store.ID != nil {
		m.mu.Unlock()
		return nil, ErrAlreadyLoggedIn
	}
	if m.pairing != nil {
		ps := m.pairing
		m.mu.Unlock()
		return ps, m.waitReady(ps)
	}
	ps := &pairingSession{ready: make(chan struct{}), done: make(chan struct{}), startedAt: time.Now()}
	m.pairing = ps
	m.lastError = ""
	m.mu.Unlock()

	// Never hold m.mu while calling into whatsmeow: its event dispatch holds
	// whatsmeow's handler lock and calls back into m.dispatch.
	fail := func(err error) (*pairingSession, error) {
		m.mu.Lock()
		if m.pairing == ps {
			m.pairing = nil
		}
		m.lastError = err.Error()
		m.mu.Unlock()
		ps.finish()
		return nil, err
	}
	if cli.IsConnected() {
		// A previous pairing socket is still winding down.
		cli.Disconnect()
	}
	qrCh, err := cli.GetQRChannel(m.ctx)
	if err != nil {
		return fail(fmt.Errorf("starting pairing: %w", err))
	}
	go m.runPairing(cli, ps, qrCh)
	if err := cli.ConnectContext(m.ctx); err != nil {
		// Non-retryable failure: the QR channel never closes on its own, so
		// discard this client (and its handlers) for a clean retry later.
		m.log.Error().Err(err).Msg("Connecting for pairing failed")
		m.resetDevice()
		return fail(fmt.Errorf("connecting to WhatsApp: %w", err))
	}
	return ps, m.waitReady(ps)
}

func (m *Manager) waitReady(ps *pairingSession) error {
	select {
	case <-ps.ready:
		return nil
	case <-ps.done:
		m.mu.RLock()
		defer m.mu.RUnlock()
		if m.client.Store.ID != nil {
			return nil
		}
		if m.lastError != "" {
			return errors.New(m.lastError)
		}
		return errors.New("pairing session ended before a QR code was received")
	case <-time.After(30 * time.Second):
		return errors.New("timed out waiting for WhatsApp to provide a QR code")
	}
}

func (m *Manager) runPairing(cli *whatsmeow.Client, ps *pairingSession, qrCh <-chan whatsmeow.QRChannelItem) {
	defer func() {
		m.mu.Lock()
		if m.pairing == ps {
			m.pairing = nil
		}
		m.mu.Unlock()
		ps.finish()
	}()
	for item := range qrCh {
		switch item.Event {
		case whatsmeow.QRChannelEventCode:
			m.mu.Lock()
			ps.qrCode = item.Code
			ps.qrExpires = time.Now().Add(item.Timeout)
			m.mu.Unlock()
			ps.readyOnce.Do(func() { close(ps.ready) })
			fmt.Println("\nScan this QR code in WhatsApp > Linked devices > Link a device (expires in", item.Timeout.Round(time.Second), "):")
			qrterminal.GenerateHalfBlock(item.Code, qrterminal.L, os.Stdout)
			m.log.Info().Str("valid_for", item.Timeout.String()).Msg("New pairing QR code available")
		case whatsmeow.QRChannelSuccess.Event:
			m.log.Info().Msg("Pairing successful")
		case whatsmeow.QRChannelTimeout.Event:
			m.setLastError("pairing timed out (no QR scan / code entry in time); request a new QR to retry")
			m.log.Warn().Msg("Pairing timed out")
		case whatsmeow.QRChannelEventError:
			m.setLastError(fmt.Sprintf("pairing failed: %v", item.Error))
			m.log.Error().Err(item.Error).Msg("Pairing failed")
		case whatsmeow.QRChannelEventPasskeyRequest:
			m.setLastError("this account requires passkey verification to link devices, which this server cannot perform; disable it on the phone or link via QR")
			m.log.Error().Msg("Pairing requires a passkey, which is unsupported")
		case whatsmeow.QRChannelEventPasskeyResponse:
			if err := cli.SendPasskeyConfirmation(m.ctx); err != nil {
				m.setLastError("passkey confirmation failed: " + err.Error())
			}
		default:
			m.setLastError("pairing ended: " + item.Event)
			m.log.Warn().Str("event", item.Event).Msg("Pairing ended unexpectedly")
		}
	}
}

// PairPhone requests an 8-character linking code for the given phone number.
// The user enters it on the phone under Linked devices > Link with phone number.
func (m *Manager) PairPhone(ctx context.Context, phone string) (string, error) {
	digits := onlyDigits(phone)
	if len(digits) < 7 {
		return "", errors.New("phone must be in international format including country code, e.g. 919876543210")
	}
	ps, err := m.StartPairing()
	if err != nil {
		return "", err
	}
	code, err := m.Client().PairPhone(ctx, digits, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
	if err != nil {
		return "", fmt.Errorf("requesting pairing code: %w", err)
	}
	m.mu.Lock()
	ps.pairCode = code
	ps.pairPhone = digits
	m.mu.Unlock()
	return code, nil
}

// CurrentQR returns the active QR payload, or false if none is available.
func (m *Manager) CurrentQR() (string, time.Time, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ps := m.pairing
	if ps == nil || ps.qrCode == "" || time.Now().After(ps.qrExpires) {
		return "", time.Time{}, false
	}
	return ps.qrCode, ps.qrExpires, true
}

// Logout unlinks this device from the account and prepares a fresh device so
// a new pairing can start.
func (m *Manager) Logout(ctx context.Context) error {
	cli := m.Client()
	if cli.Store.ID == nil {
		return ErrNotLoggedIn
	}
	err := cli.Logout(ctx)
	if err != nil {
		m.log.Warn().Err(err).Msg("Logout request failed; clearing local session anyway")
		cli.Disconnect()
		if delErr := cli.Store.Delete(ctx); delErr != nil {
			return fmt.Errorf("logout failed (%v) and deleting local session failed: %w", err, delErr)
		}
	}
	m.resetDevice()
	return nil
}

// resetDevice replaces the client with one backed by a brand-new device.
func (m *Manager) resetDevice() {
	fresh := m.newClient(m.container.NewDevice())
	m.mu.Lock()
	old := m.client
	m.client = fresh
	m.pairing = nil
	m.connectedSince = time.Time{}
	m.mu.Unlock()
	old.RemoveEventHandlers()
	old.Disconnect()
}

func (m *Manager) Status() Status {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cli := m.client
	st := Status{LastError: m.lastError}
	st.Connected = cli.IsConnected() && cli.IsLoggedIn()
	if cli.Store.ID != nil {
		st.LoggedIn = true
		st.JID = cli.Store.ID.ToNonAD().String()
		st.Phone = cli.Store.ID.User
		if !cli.Store.LID.IsEmpty() {
			st.LID = cli.Store.LID.ToNonAD().String()
		}
		st.PushName = cli.Store.PushName
		st.BusinessName = cli.Store.BusinessName
		st.Platform = cli.Store.Platform
		switch {
		case st.Connected:
			st.State = StateConnected
			if !m.connectedSince.IsZero() {
				t := m.connectedSince
				st.ConnectedSince = &t
			}
		case cli.IsConnected():
			st.State = StateConnecting
		default:
			st.State = StateDisconnected
		}
	} else if ps := m.pairing; ps != nil {
		st.State = StatePairing
		p := &PairingStatus{StartedAt: ps.startedAt, PairCode: ps.pairCode, PairPhone: ps.pairPhone}
		if ps.qrCode != "" && time.Now().Before(ps.qrExpires) {
			p.QRAvailable = true
			t := ps.qrExpires
			p.QRExpiresAt = &t
		}
		st.Pairing = p
	} else {
		st.State = StateLoggedOut
	}
	return st
}

func (m *Manager) setLastError(msg string) {
	m.mu.Lock()
	m.lastError = msg
	m.mu.Unlock()
}

// dispatch is the single whatsmeow event handler; it tracks connection state
// and forwards every event to the registered app handlers.
func (m *Manager) dispatch(evt any) bool {
	switch e := evt.(type) {
	case *events.Connected:
		m.mu.Lock()
		m.connectedSince = time.Now()
		m.lastError = ""
		m.mu.Unlock()
		m.log.Info().Msg("Connected to WhatsApp")
		go m.afterConnect()
	case *events.Disconnected:
		m.log.Warn().Msg("Disconnected from WhatsApp (auto-reconnect enabled)")
	case *events.PairSuccess:
		m.log.Info().Str("jid", e.ID.String()).Str("platform", e.Platform).Msg("Device linked")
	case *events.LoggedOut:
		m.log.Error().Str("reason", e.Reason.String()).Msg("Logged out by WhatsApp or from the phone; pairing is required again")
		m.setLastError("logged out: " + e.Reason.String())
		go m.resetDevice()
	case *events.StreamReplaced:
		m.log.Error().Msg("Another process connected with this same session; this one was disconnected. Run only one instance per session.")
		m.setLastError("stream replaced by another connection using the same session")
	case *events.TemporaryBan:
		m.log.Error().Str("ban", e.String()).Msg("Account temporarily banned by WhatsApp")
		m.setLastError("temporary ban: " + e.String())
	case *events.ConnectFailure:
		m.log.Error().Str("reason", e.Reason.String()).Str("message", e.Message).Msg("Connect failure")
		m.setLastError("connect failure: " + e.Reason.String())
	case *events.ClientOutdated:
		m.log.Error().Msg("WhatsApp says this client version is outdated; update whatsmeow (go get go.mau.fi/whatsmeow@latest)")
		m.setLastError("client outdated: update whatsmeow")
	}

	m.mu.RLock()
	handlers := m.handlers
	m.mu.RUnlock()
	ok := true
	for _, h := range handlers {
		if !h(evt) {
			ok = false
		}
	}
	return ok
}

func (m *Manager) afterConnect() {
	cli := m.Client()
	switch m.cfg.PresenceOnConnect {
	case "available", "unavailable":
		// PushName is needed for presence; it arrives via app state shortly
		// after the first connect, so retry briefly.
		for i := 0; i < 10; i++ {
			if cli.Store.PushName != "" {
				break
			}
			select {
			case <-time.After(2 * time.Second):
			case <-m.ctx.Done():
				return
			}
		}
		p := types.PresenceUnavailable
		if m.cfg.PresenceOnConnect == "available" {
			p = types.PresenceAvailable
		}
		if err := cli.SendPresence(m.ctx, p); err != nil {
			m.log.Debug().Err(err).Msg("Sending initial presence failed")
		}
	}
}

// keepActive repeats the unified_session ping while a connection stays up:
// whatsmeow only sends it on connect. The library skips the send until
// activeInterval has passed since the last one, so checking hourly is cheap
// and keeps "Last active" at most about a day old.
func (m *Manager) keepActive() {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
			if cli := m.Client(); cli.IsConnected() && cli.IsLoggedIn() {
				// DangerousInternals is the only way to send the ping without
				// marking the account online, which SendPresence(available) does.
				//lint:ignore SA1019 whatsmeow has no public API for this
				cli.DangerousInternals().SendUnifiedSession(true)
			}
		}
	}
}

func onlyDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
