package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"whatsapp-automation/internal/wa"
)

// sendResponse wraps wa.Result for the API.
func sendOK(w http.ResponseWriter, res *wa.Result) error {
	return writeJSON(w, http.StatusOK, res)
}

type sendTextReq struct {
	wa.Options
	Text        string `json:"text"`
	LinkPreview *bool  `json:"link_preview,omitempty"`
}

func (s *Server) handleSendText(w http.ResponseWriter, r *http.Request) error {
	var req sendTextReq
	if _, err := s.decodeSend(r, &req); err != nil {
		return err
	}
	preview := req.LinkPreview == nil || *req.LinkPreview
	res, err := s.sender.SendText(r.Context(), req.Options, req.Text, preview)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

type sendMediaReq struct {
	wa.Options
	URL      string `json:"url,omitempty"`
	Base64   string `json:"base64,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	FileName string `json:"filename,omitempty"`
	Caption  string `json:"caption,omitempty"`
	ViewOnce bool   `json:"view_once,omitempty"`
	GIF      bool   `json:"gif,omitempty"`
	Voice    bool   `json:"voice,omitempty"`
}

func (s *Server) handleSendMedia(kind string) handlerFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		var req sendMediaReq
		file, err := s.decodeSend(r, &req)
		if err != nil {
			return err
		}
		in := &wa.MediaInput{URL: req.URL, Base64: req.Base64, MimeType: req.MimeType, FileName: req.FileName}
		if file != nil {
			in.Data = file.data
			in.MimeType = firstNonEmpty(req.MimeType, file.mimeType)
			in.FileName = firstNonEmpty(req.FileName, file.name)
		}
		if kind == "sticker" && req.Caption != "" {
			return errBadRequest("stickers can't have captions")
		}
		if (kind == "audio" || kind == "voice") && req.Caption != "" {
			return errBadRequest("audio messages can't have captions")
		}
		res, err := s.sender.SendMedia(r.Context(), req.Options, kind, in, wa.MediaOptions{
			Caption: req.Caption, FileName: in.FileName, ViewOnce: req.ViewOnce, GIF: req.GIF, Voice: req.Voice,
		})
		if err != nil {
			return err
		}
		return sendOK(w, res)
	}
}

type sendLocationReq struct {
	wa.Options
	wa.LocationInput
}

func (s *Server) handleSendLocation(w http.ResponseWriter, r *http.Request) error {
	var req sendLocationReq
	if _, err := s.decodeSend(r, &req); err != nil {
		return err
	}
	res, err := s.sender.SendLocation(r.Context(), req.Options, req.LocationInput)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

type sendContactReq struct {
	wa.Options
	Contacts []wa.ContactInput `json:"contacts,omitempty"`
	// Single-contact shorthand.
	Name         string `json:"name,omitempty"`
	Phone        string `json:"phone,omitempty"`
	Organization string `json:"organization,omitempty"`
	Email        string `json:"email,omitempty"`
	VCard        string `json:"vcard,omitempty"`
}

func (s *Server) handleSendContact(w http.ResponseWriter, r *http.Request) error {
	var req sendContactReq
	if _, err := s.decodeSend(r, &req); err != nil {
		return err
	}
	contacts := req.Contacts
	if req.Name != "" || req.Phone != "" || req.VCard != "" {
		contacts = append([]wa.ContactInput{{Name: req.Name, Phone: req.Phone, Organization: req.Organization, Email: req.Email, VCard: req.VCard}}, contacts...)
	}
	res, err := s.sender.SendContacts(r.Context(), req.Options, contacts)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

type sendPollReq struct {
	wa.Options
	Question        string   `json:"question"`
	Choices         []string `json:"options"`
	MultipleAnswers bool     `json:"multiple_answers,omitempty"`
}

func (s *Server) handleSendPoll(w http.ResponseWriter, r *http.Request) error {
	var req sendPollReq
	if _, err := s.decodeSend(r, &req); err != nil {
		return err
	}
	res, err := s.sender.SendPoll(r.Context(), req.Options, req.Question, req.Choices, req.MultipleAnswers)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

type statusTextReq struct {
	Text            string `json:"text"`
	BackgroundColor string `json:"background_color,omitempty"`
	Font            int32  `json:"font,omitempty"`
}

func (s *Server) handleStatusText(w http.ResponseWriter, r *http.Request) error {
	var req statusTextReq
	if err := decodeJSON(r, &req); err != nil {
		return err
	}
	var argb uint32
	if req.BackgroundColor != "" {
		hex := strings.TrimPrefix(req.BackgroundColor, "#")
		v, err := strconv.ParseUint(hex, 16, 32)
		if err != nil || (len(hex) != 6 && len(hex) != 8) {
			return errBadRequest("background_color must look like #RRGGBB or #AARRGGBB")
		}
		argb = uint32(v)
		if len(hex) == 6 {
			argb |= 0xFF000000
		}
	}
	if req.Font < 0 || req.Font > 10 {
		return errBadRequest("font must be between 0 and 10")
	}
	res, err := s.sender.StatusText(r.Context(), req.Text, argb, req.Font)
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

func (s *Server) handleStatusMedia(w http.ResponseWriter, r *http.Request) error {
	var req sendMediaReq
	file, err := s.decodeSend(r, &req)
	if err != nil {
		return err
	}
	if req.To != "" && req.To != "status" {
		return errBadRequest("status updates don't take 'to'")
	}
	req.Options = wa.Options{To: "status"}
	in := &wa.MediaInput{URL: req.URL, Base64: req.Base64, MimeType: req.MimeType, FileName: req.FileName}
	if file != nil {
		in.Data, in.MimeType, in.FileName = file.data, firstNonEmpty(req.MimeType, file.mimeType), firstNonEmpty(req.FileName, file.name)
	}
	res, err := s.sender.SendMedia(r.Context(), req.Options, "auto", in, wa.MediaOptions{Caption: req.Caption})
	if err != nil {
		return err
	}
	return sendOK(w, res)
}

// ---------------------------------------------------------------------------
// Request decoding (JSON or multipart/form-data)

type uploadedFile struct {
	name     string
	mimeType string
	data     []byte
}

// boolFields / listFields / numberFields tell the multipart decoder how to
// convert form values into JSON types.
var (
	boolFields   = map[string]bool{"view_once": true, "gif": true, "voice": true, "simulate_typing": true, "mention_all": true, "link_preview": true, "forwarded": true, "multiple_answers": true}
	listFields   = map[string]bool{"mentions": true, "options": true}
	numberFields = map[string]bool{"latitude": true, "longitude": true}
)

// decodeSend decodes a send request from JSON or multipart/form-data. For
// multipart, the first file part is returned and the other fields are
// decoded into dst as if they were JSON.
func (s *Server) decodeSend(r *http.Request, dst any) (*uploadedFile, error) {
	ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if ct != "multipart/form-data" {
		return nil, decodeJSON(r, dst)
	}
	r.Body = http.MaxBytesReader(nil, r.Body, s.cfg.MaxUploadSize+(1<<20))
	mr, err := r.MultipartReader()
	if err != nil {
		return nil, errBadRequest("invalid multipart body: %v", err)
	}
	fields := map[string]any{}
	var file *uploadedFile
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		} else if err != nil {
			return nil, errBadRequest("invalid multipart body: %v", err)
		}
		name := part.FormName()
		if part.FileName() != "" {
			if file != nil {
				part.Close()
				return nil, errBadRequest("only one file per request is supported")
			}
			data, err := io.ReadAll(io.LimitReader(part, s.cfg.MaxUploadSize+1))
			part.Close()
			if err != nil {
				return nil, err
			}
			if int64(len(data)) > s.cfg.MaxUploadSize {
				return nil, &apiError{http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("file exceeds %d bytes (WA_MAX_UPLOAD_SIZE)", s.cfg.MaxUploadSize)}
			}
			mt := part.Header.Get("Content-Type")
			if mt == "application/octet-stream" {
				mt = ""
			}
			file = &uploadedFile{name: part.FileName(), mimeType: mt, data: data}
			continue
		}
		raw, err := io.ReadAll(io.LimitReader(part, 1<<20))
		part.Close()
		if err != nil {
			return nil, err
		}
		val := string(raw)
		switch {
		case boolFields[name]:
			b, err := strconv.ParseBool(strings.TrimSpace(val))
			if err != nil {
				return nil, errBadRequest("field %s: expected true or false", name)
			}
			fields[name] = b
		case listFields[name]:
			list, _ := fields[name].([]string)
			for _, item := range strings.Split(val, ",") {
				if item = strings.TrimSpace(item); item != "" {
					list = append(list, item)
				}
			}
			fields[name] = list
		case numberFields[name]:
			f, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
			if err != nil {
				return nil, errBadRequest("field %s: expected a number", name)
			}
			fields[name] = f
		default:
			fields[name] = val
		}
	}
	buf, _ := json.Marshal(fields)
	dec := json.NewDecoder(bytes.NewReader(buf))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return nil, errBadRequest("invalid form fields: %v", err)
	}
	return file, nil
}

// ---------------------------------------------------------------------------
// Idempotency

type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func (k *keyedMutex) lock(key string) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = map[string]*sync.Mutex{}
	}
	l, ok := k.locks[key]
	if !ok {
		l = &sync.Mutex{}
		k.locks[key] = l
	}
	k.mu.Unlock()
	l.Lock()
	return func() {
		l.Unlock()
		k.mu.Lock()
		delete(k.locks, key)
		k.mu.Unlock()
	}
}

type bufferedWriter struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func (b *bufferedWriter) Header() http.Header         { return b.header }
func (b *bufferedWriter) Write(p []byte) (int, error) { return b.buf.Write(p) }
func (b *bufferedWriter) WriteHeader(code int)        { b.status = code }

// idempotent replays the stored response when a request repeats an
// Idempotency-Key, so retried sends never produce duplicate messages.
func (s *Server) idempotent(h handlerFunc) handlerFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" {
			return h(w, r)
		}
		if len(key) > 200 {
			return errBadRequest("Idempotency-Key must be at most 200 characters")
		}
		key = r.URL.Path + "|" + key
		unlock := s.idem.lock(key)
		defer unlock()
		if status, body, found, err := s.store.GetIdempotent(r.Context(), key); err != nil {
			return err
		} else if found {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Idempotent-Replayed", "true")
			w.WriteHeader(status)
			_, err := w.Write(body)
			return err
		}
		bw := &bufferedWriter{header: http.Header{}}
		if err := h(bw, r); err != nil {
			return err // failures are not cached, so the client can retry
		}
		if bw.status == 0 {
			bw.status = http.StatusOK
		}
		if bw.status < 300 {
			if err := s.store.PutIdempotent(r.Context(), key, bw.status, bw.buf.Bytes()); err != nil {
				s.log.Warn().Err(err).Msg("Storing idempotent response failed")
			}
		}
		for k, v := range bw.header {
			w.Header()[k] = v
		}
		w.WriteHeader(bw.status)
		_, err := w.Write(bw.buf.Bytes())
		return err
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
