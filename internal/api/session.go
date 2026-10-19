package api

import (
	_ "embed"
	"encoding/base64"
	"net/http"
	"time"

	"github.com/skip2/go-qrcode"
)

//go:embed pair.html
var pairPage string

const unauthorizedPage = `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>API key required</title>
<body style="font-family:system-ui,sans-serif;max-width:34rem;margin:4rem auto;padding:0 1rem;line-height:1.5">
<h1>API key required</h1><p>Add your API key to the address, e.g. <code>/pair?key=&lt;API key&gt;</code> or
<code>/docs?key=&lt;API key&gt;</code>. API clients send it as <code>Authorization: Bearer &lt;key&gt;</code>.</p></body>`

func (s *Server) handlePairPage(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	_, err := w.Write([]byte(pairPage))
	return err
}

func (s *Server) handleSessionStatus(w http.ResponseWriter, r *http.Request) error {
	return writeJSON(w, http.StatusOK, s.wa.Status())
}

type qrResponse struct {
	Code      string    `json:"code"`
	PNGBase64 string    `json:"png_base64"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (s *Server) currentQR(start bool) (*qrResponse, []byte, error) {
	code, exp, ok := s.wa.CurrentQR()
	if !ok && start {
		if _, err := s.wa.StartPairing(); err != nil {
			return nil, nil, err
		}
		code, exp, ok = s.wa.CurrentQR()
	}
	if !ok {
		return nil, nil, errNotFound("no QR code available right now; start pairing with POST /api/session/pair")
	}
	png, err := qrcode.Encode(code, qrcode.Medium, 320)
	if err != nil {
		return nil, nil, err
	}
	return &qrResponse{Code: code, PNGBase64: base64.StdEncoding.EncodeToString(png), ExpiresAt: exp}, png, nil
}

// handleStartPairing opens a pairing session (if needed) and returns the QR.
func (s *Server) handleStartPairing(w http.ResponseWriter, r *http.Request) error {
	qr, _, err := s.currentQR(true)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, qr)
}

// handleQR returns the current QR as JSON, or as a PNG with ?format=png.
// It starts a pairing session when none is active and no account is linked.
func (s *Server) handleQR(w http.ResponseWriter, r *http.Request) error {
	qr, png, err := s.currentQR(!s.wa.Status().LoggedIn)
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Query().Get("format") == "png" {
		w.Header().Set("Content-Type", "image/png")
		_, err = w.Write(png)
		return err
	}
	return writeJSON(w, http.StatusOK, qr)
}

func (s *Server) handlePairPhone(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Phone string `json:"phone"`
	}
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	if req.Phone == "" {
		return errBadRequest("phone is required (international format, e.g. 919876543210)")
	}
	code, err := s.wa.PairPhone(r.Context(), req.Phone)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{
		"code":         code,
		"instructions": "On the phone: WhatsApp > Settings > Linked devices > Link a device > Link with phone number instead, then enter this code.",
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) error {
	if err := s.wa.Logout(r.Context()); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleReconnect(w http.ResponseWriter, r *http.Request) error {
	if err := s.wa.Reconnect(); err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
