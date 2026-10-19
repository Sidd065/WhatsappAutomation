package wa

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	_ "golang.org/x/image/bmp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"

	"whatsapp-automation/internal/config"
	"whatsapp-automation/internal/model"
	"whatsapp-automation/internal/store"
)

var (
	ErrMediaGone = errors.New("this media is no longer available on WhatsApp's servers")
	ErrNoMedia   = errors.New("message has no downloadable media")
)

// MediaService downloads/caches incoming media and prepares outgoing media.
type MediaService struct {
	m       *Manager
	store   *store.Store
	cfg     *config.Config
	log     zerolog.Logger
	sf      singleflight.Group
	jobs    chan *model.Message
	ffmpeg  string
	ffprobe string
	httpc   *http.Client
}

func NewMediaService(m *Manager, st *store.Store, cfg *config.Config, log zerolog.Logger) *MediaService {
	ms := &MediaService{
		m: m, store: st, cfg: cfg, log: log,
		jobs:  make(chan *model.Message, 256),
		httpc: &http.Client{Timeout: cfg.FetchTimeout},
	}
	if p, err := exec.LookPath(cfg.FFmpegPath); err == nil {
		ms.ffmpeg = p
		probe := filepath.Join(filepath.Dir(p), "ffprobe")
		if pp, err := exec.LookPath(probe); err == nil {
			ms.ffprobe = pp
		} else if pp, err := exec.LookPath("ffprobe"); err == nil {
			ms.ffprobe = pp
		}
	}
	if ms.ffmpeg == "" || ms.ffprobe == "" {
		log.Warn().Msg("ffmpeg/ffprobe not found: voice notes, video and sticker conversion are disabled (media is sent as-is)")
	}
	return ms
}

func (ms *MediaService) HasFFmpeg() bool { return ms.ffmpeg != "" && ms.ffprobe != "" }

// Start runs background workers for automatic media downloads.
func (ms *MediaService) Start(ctx context.Context, workers int) {
	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case m := <-ms.jobs:
					dctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
					if _, err := ms.Fetch(dctx, m); err != nil {
						ms.log.Debug().Err(err).Str("id", m.ID).Msg("Automatic media download failed")
					}
					cancel()
				}
			}
		}()
	}
}

// Prefetch queues a background download (dropped if the queue is full).
func (ms *MediaService) Prefetch(m *model.Message) {
	select {
	case ms.jobs <- m:
	default:
	}
}

// FilePath returns the absolute path of a cached media file.
func (ms *MediaService) FilePath(name string) string {
	return filepath.Join(ms.cfg.MediaDir(), filepath.Base(name))
}

// Fetch returns the cached file name for a message's media, downloading it
// from WhatsApp first if necessary.
func (ms *MediaService) Fetch(ctx context.Context, m *model.Message) (string, error) {
	if m.Media == nil {
		return "", ErrNoMedia
	}
	if m.MediaPath != "" {
		if _, err := os.Stat(ms.FilePath(m.MediaPath)); err == nil {
			return m.MediaPath, nil
		}
	}
	v, err, _ := ms.sf.Do(strconv.FormatInt(m.Seq, 10), func() (any, error) {
		return ms.download(ctx, m)
	})
	if err != nil {
		return "", err
	}
	return v.(string), nil
}

func (ms *MediaService) download(ctx context.Context, m *model.Message) (string, error) {
	raw, err := ms.store.GetRaw(ctx, m.Seq)
	if err != nil {
		return "", err
	}
	if len(raw) == 0 {
		return "", ErrNoMedia
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return "", fmt.Errorf("decoding stored message: %w", err)
	}
	dl := downloadable(&msg)
	if dl == nil {
		return "", ErrNoMedia
	}
	cli, err := ms.m.ReadyClient()
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("%d_%s%s", m.Seq, sanitizeName(m.ID), extensionFor(m.Media.MimeType, m.Media.FileName))
	tmp, err := os.CreateTemp(ms.cfg.MediaDir(), ".dl-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	err = cli.DownloadToFile(ctx, dl, tmp)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		if errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) {
			return "", ErrMediaGone
		}
		return "", fmt.Errorf("downloading media: %w", err)
	}
	if err := os.Rename(tmp.Name(), ms.FilePath(name)); err != nil {
		return "", err
	}
	if err := ms.store.SetMediaPath(ctx, m.Seq, name); err != nil {
		return "", err
	}
	m.MediaPath = name
	return name, nil
}

// downloadable returns the media sub-message of msg, if any.
func downloadable(msg *waE2E.Message) whatsmeow.DownloadableMessage {
	switch {
	case msg.ImageMessage != nil:
		return msg.ImageMessage
	case msg.InstantImageMessage != nil:
		return msg.InstantImageMessage
	case msg.VideoMessage != nil:
		return msg.VideoMessage
	case msg.PtvMessage != nil:
		return msg.PtvMessage
	case msg.AudioMessage != nil:
		return msg.AudioMessage
	case msg.DocumentMessage != nil:
		return msg.DocumentMessage
	case msg.DocumentWithCaptionMessage.GetMessage().GetDocumentMessage() != nil:
		return msg.DocumentWithCaptionMessage.GetMessage().GetDocumentMessage()
	case msg.StickerMessage != nil:
		return msg.StickerMessage
	}
	return nil
}

// ---------------------------------------------------------------------------
// Outgoing media

// MediaInput is media supplied by an API caller: a URL to fetch, base64
// data (optionally a data: URI), or raw bytes from a multipart upload.
type MediaInput struct {
	URL      string `json:"url,omitempty"`
	Base64   string `json:"base64,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	FileName string `json:"filename,omitempty"`
	Data     []byte `json:"-"`
}

func (in *MediaInput) Empty() bool {
	return in == nil || (in.URL == "" && in.Base64 == "" && len(in.Data) == 0)
}

// Prepared is media ready for upload.
type Prepared struct {
	Data      []byte
	MimeType  string
	FileName  string
	Width     uint32
	Height    uint32
	Seconds   uint32
	Thumbnail []byte
	Waveform  []byte
	Animated  bool
	Warnings  []string
}

// Load fetches/decodes the input and detects its MIME type.
func (ms *MediaInputLoader) Load(ctx context.Context, in *MediaInput) (*Prepared, error) {
	if in.Empty() {
		return nil, errors.New("media is required: provide url, base64, or upload a file")
	}
	p := &Prepared{FileName: in.FileName}
	var declared string
	switch {
	case len(in.Data) > 0:
		p.Data = in.Data
		declared = in.MimeType
	case in.Base64 != "":
		data, mt, err := decodeBase64(in.Base64)
		if err != nil {
			return nil, err
		}
		p.Data, declared = data, firstNonEmpty(in.MimeType, mt)
	default:
		data, mt, name, err := ms.fetchURL(ctx, in.URL)
		if err != nil {
			return nil, err
		}
		p.Data, declared = data, firstNonEmpty(in.MimeType, mt)
		if p.FileName == "" {
			p.FileName = name
		}
	}
	if int64(len(p.Data)) > ms.maxSize {
		return nil, fmt.Errorf("media is %d bytes, larger than the %d byte limit (WA_MAX_UPLOAD_SIZE)", len(p.Data), ms.maxSize)
	}
	if len(p.Data) == 0 {
		return nil, errors.New("media is empty")
	}
	p.MimeType = detectMime(p.Data, p.FileName, declared)
	return p, nil
}

// MediaInputLoader fetches media inputs; split out so it is testable
// without a WhatsApp client.
type MediaInputLoader struct {
	httpc   *http.Client
	maxSize int64
}

func (ms *MediaService) Loader() *MediaInputLoader {
	return &MediaInputLoader{httpc: ms.httpc, maxSize: ms.cfg.MaxUploadSize}
}

func (ms *MediaInputLoader) fetchURL(ctx context.Context, rawURL string) ([]byte, string, string, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, "", "", fmt.Errorf("invalid media url %q (must be http or https)", rawURL)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", "", err
	}
	req.Header.Set("User-Agent", "whatsapp-automation/1.0")
	resp, err := ms.httpc.Do(req)
	if err != nil {
		return nil, "", "", fmt.Errorf("fetching media url: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, "", "", fmt.Errorf("fetching media url: HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength > ms.maxSize {
		return nil, "", "", fmt.Errorf("media at url is %d bytes, larger than the %d byte limit", resp.ContentLength, ms.maxSize)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, ms.maxSize+1))
	if err != nil {
		return nil, "", "", fmt.Errorf("reading media url: %w", err)
	}
	if int64(len(data)) > ms.maxSize {
		return nil, "", "", fmt.Errorf("media at url is larger than the %d byte limit", ms.maxSize)
	}
	name := ""
	if cd := resp.Header.Get("Content-Disposition"); cd != "" {
		if _, params, err := mime.ParseMediaType(cd); err == nil {
			name = params["filename"]
		}
	}
	if name == "" {
		name = path.Base(u.Path)
		if name == "/" || name == "." {
			name = ""
		}
	}
	mt := resp.Header.Get("Content-Type")
	if mt == "application/octet-stream" || mt == "binary/octet-stream" {
		mt = ""
	}
	return data, mt, name, nil
}

func decodeBase64(s string) ([]byte, string, error) {
	mt := ""
	if strings.HasPrefix(s, "data:") {
		header, payload, ok := strings.Cut(s, ",")
		if !ok {
			return nil, "", errors.New("invalid data URI")
		}
		mt = strings.TrimSuffix(strings.TrimPrefix(header, "data:"), ";base64")
		s = payload
	}
	s = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, s)
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if data, err := enc.DecodeString(s); err == nil {
			return data, mt, nil
		}
	}
	return nil, "", errors.New("invalid base64 media data")
}

var extMime = map[string]string{
	".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp", ".gif": "image/gif",
	".mp4": "video/mp4", ".3gp": "video/3gpp", ".mov": "video/quicktime", ".webm": "video/webm", ".mkv": "video/x-matroska",
	".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".aac": "audio/aac", ".ogg": "audio/ogg", ".opus": "audio/ogg",
	".oga": "audio/ogg", ".wav": "audio/wav", ".amr": "audio/amr", ".flac": "audio/flac",
	".pdf": "application/pdf", ".txt": "text/plain", ".csv": "text/csv", ".json": "application/json", ".zip": "application/zip",
	".doc": "application/msword", ".xls": "application/vnd.ms-excel", ".ppt": "application/vnd.ms-powerpoint",
	".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	".apk":  "application/vnd.android.package-archive",
}

func detectMime(data []byte, filename, declared string) string {
	declared = strings.TrimSpace(declared)
	if declared != "" && declared != "application/octet-stream" {
		if declared == "application/ogg" {
			return "audio/ogg"
		}
		return declared
	}
	if ext := strings.ToLower(filepath.Ext(filename)); ext != "" {
		if mt, ok := extMime[ext]; ok {
			return mt
		}
		if mt := mime.TypeByExtension(ext); mt != "" {
			return mt
		}
	}
	mt := http.DetectContentType(data)
	switch {
	case mt == "application/ogg":
		return "audio/ogg"
	case strings.HasPrefix(mt, "text/plain"):
		return "text/plain"
	case mt == "audio/wave":
		return "audio/wav"
	}
	return mt
}

// extensionFor picks a file extension for a MIME type.
func extensionFor(mimeType, filename string) string {
	if ext := filepath.Ext(filename); ext != "" && len(ext) <= 6 {
		return strings.ToLower(ext)
	}
	base := strings.TrimSpace(strings.Split(mimeType, ";")[0])
	for ext, mt := range map[string]string{".jpg": "image/jpeg", ".ogg": "audio/ogg", ".mp4": "video/mp4", ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".webp": "image/webp", ".pdf": "application/pdf"} {
		if mt == base {
			return ext
		}
	}
	if exts, err := mime.ExtensionsByType(base); err == nil && len(exts) > 0 {
		return exts[0]
	}
	return ".bin"
}

// PrepareImage normalizes an image for WhatsApp: JPEG/PNG are kept,
// other formats are converted to JPEG; very large images are downscaled.
func (ms *MediaService) PrepareImage(p *Prepared) error {
	img, format, err := image.Decode(bytes.NewReader(p.Data))
	if err != nil {
		return fmt.Errorf("could not decode image (%s): %w", p.MimeType, err)
	}
	b := img.Bounds()
	const maxSide = 4096
	needsReencode := format != "jpeg" && format != "png"
	if b.Dx() > maxSide || b.Dy() > maxSide {
		img = resize(img, maxSide)
		needsReencode = true
		p.Warnings = append(p.Warnings, fmt.Sprintf("image downscaled from %dx%d to fit %dpx", b.Dx(), b.Dy(), maxSide))
	}
	if needsReencode {
		data, err := encodeJPEG(img, 88)
		if err != nil {
			return err
		}
		p.Data, p.MimeType = data, "image/jpeg"
		p.FileName = strings.TrimSuffix(p.FileName, filepath.Ext(p.FileName)) + ".jpg"
	} else if format == "jpeg" {
		p.MimeType = "image/jpeg"
	} else {
		p.MimeType = "image/png"
	}
	nb := img.Bounds()
	p.Width, p.Height = uint32(nb.Dx()), uint32(nb.Dy())
	p.Thumbnail, _ = encodeJPEG(resize(img, 96), 60)
	return nil
}

// Thumbnail returns a small JPEG thumbnail for arbitrary image data.
func Thumbnail(data []byte, maxSide int) ([]byte, int, int, error) {
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, 0, 0, err
	}
	t := resize(img, maxSide)
	out, err := encodeJPEG(t, 70)
	return out, t.Bounds().Dx(), t.Bounds().Dy(), err
}

func resize(img image.Image, maxSide int) image.Image {
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= maxSide && h <= maxSide {
		return img
	}
	if w >= h {
		h = max(1, h*maxSide/w)
		w = maxSide
	} else {
		w = max(1, w*maxSide/h)
		h = maxSide
	}
	dst := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.CatmullRom.Scale(dst, dst.Bounds(), img, b, draw.Over, nil)
	return dst
}

func encodeJPEG(img image.Image, quality int) ([]byte, error) {
	// Flatten transparency onto white so transparent PNG/WebP don't turn black.
	b := img.Bounds()
	flat := image.NewRGBA(b)
	draw.Draw(flat, b, &image.Uniform{C: color.White}, image.Point{}, draw.Src)
	draw.Draw(flat, b, img, b.Min, draw.Over)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, flat, &jpeg.Options{Quality: quality}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// PrepareVideo makes sure the video is an H.264/AAC MP4 (when ffmpeg is
// available) and extracts duration, dimensions and a thumbnail.
func (ms *MediaService) PrepareVideo(ctx context.Context, p *Prepared, gif bool) error {
	if !ms.HasFFmpeg() {
		if p.MimeType != "video/mp4" && p.MimeType != "video/3gpp" {
			p.Warnings = append(p.Warnings, "ffmpeg not available; video sent without conversion and may not play")
		}
		return nil
	}
	return ms.withTemp(p.Data, extensionFor(p.MimeType, p.FileName), func(dir, in string) error {
		info, err := ms.probe(ctx, in)
		if err != nil {
			return fmt.Errorf("could not read video: %w", err)
		}
		src := in
		if gif || p.MimeType != "video/mp4" || info.videoCodec != "h264" || (info.audioCodec != "" && info.audioCodec != "aac") {
			out := filepath.Join(dir, "out.mp4")
			args := []string{"-i", in, "-c:v", "libx264", "-preset", "veryfast", "-crf", "26", "-pix_fmt", "yuv420p",
				"-vf", "scale='min(1280,iw)':-2,scale=trunc(iw/2)*2:trunc(ih/2)*2", "-movflags", "+faststart"}
			if gif || info.audioCodec == "" {
				args = append(args, "-an")
			} else {
				args = append(args, "-c:a", "aac", "-b:a", "128k")
			}
			if err := ms.run(ctx, append(args, out)...); err != nil {
				return fmt.Errorf("converting video: %w", err)
			}
			data, err := os.ReadFile(out)
			if err != nil {
				return err
			}
			p.Data, p.MimeType, src = data, "video/mp4", out
			p.FileName = strings.TrimSuffix(p.FileName, filepath.Ext(p.FileName)) + ".mp4"
			if info, err = ms.probe(ctx, out); err != nil {
				return err
			}
		}
		p.Width, p.Height, p.Seconds = info.width, info.height, uint32(info.duration+0.5)
		seek := "0.5"
		if info.duration < 1 {
			seek = "0"
		}
		thumb := filepath.Join(dir, "thumb.jpg")
		if err := ms.run(ctx, "-ss", seek, "-i", src, "-frames:v", "1", "-vf", "scale=96:-2", "-q:v", "5", thumb); err == nil {
			p.Thumbnail, _ = os.ReadFile(thumb)
		}
		return nil
	})
}

// PrepareAudio converts voice notes to OGG/Opus (with waveform) and other
// audio to a WhatsApp-playable format, and fills in the duration.
func (ms *MediaService) PrepareAudio(ctx context.Context, p *Prepared, voice bool) error {
	if !ms.HasFFmpeg() {
		if voice && !strings.HasPrefix(p.MimeType, "audio/ogg") {
			p.Warnings = append(p.Warnings, "ffmpeg not available; voice note sent without conversion to OGG/Opus and may not play")
		}
		if voice {
			p.MimeType = "audio/ogg; codecs=opus"
		}
		return nil
	}
	return ms.withTemp(p.Data, extensionFor(p.MimeType, p.FileName), func(dir, in string) error {
		info, err := ms.probe(ctx, in)
		if err != nil {
			return fmt.Errorf("could not read audio: %w", err)
		}
		src := in
		switch {
		case voice && !(info.audioCodec == "opus" && strings.Contains(info.format, "ogg")):
			out := filepath.Join(dir, "out.ogg")
			if err := ms.run(ctx, "-i", in, "-vn", "-c:a", "libopus", "-b:a", "32k", "-ac", "1", "-ar", "48000", "-application", "voip", "-f", "ogg", out); err != nil {
				return fmt.Errorf("converting voice note: %w", err)
			}
			src = out
		case !voice && !playableAudio(p.MimeType, info.audioCodec):
			out := filepath.Join(dir, "out.m4a")
			if err := ms.run(ctx, "-i", in, "-vn", "-c:a", "aac", "-b:a", "128k", "-f", "ipod", out); err != nil {
				return fmt.Errorf("converting audio: %w", err)
			}
			src = out
			p.MimeType = "audio/mp4"
			p.FileName = strings.TrimSuffix(p.FileName, filepath.Ext(p.FileName)) + ".m4a"
		}
		if src != in {
			data, err := os.ReadFile(src)
			if err != nil {
				return err
			}
			p.Data = data
			if info, err = ms.probe(ctx, src); err != nil {
				return err
			}
		}
		if voice {
			p.MimeType = "audio/ogg; codecs=opus"
			p.Waveform = ms.waveform(ctx, src)
		}
		p.Seconds = uint32(info.duration + 0.5)
		return nil
	})
}

func playableAudio(mimeType, codec string) bool {
	base := strings.TrimSpace(strings.Split(mimeType, ";")[0])
	switch base {
	case "audio/mpeg", "audio/mp4", "audio/aac", "audio/amr":
		return true
	case "audio/ogg":
		return codec == "opus"
	}
	return false
}

// waveform computes the 64-sample amplitude envelope (0-100) WhatsApp shows
// on voice notes.
func (ms *MediaService) waveform(ctx context.Context, in string) []byte {
	cmd := exec.CommandContext(ctx, ms.ffmpeg, "-v", "error", "-i", in, "-ac", "1", "-ar", "8000", "-f", "s16le", "-")
	pcm, err := cmd.Output()
	if err != nil || len(pcm) < 128 {
		return nil
	}
	n := len(pcm) / 2
	const buckets = 64
	peaks := make([]float64, buckets)
	maxPeak := 0.0
	for i := 0; i < buckets; i++ {
		start, end := i*n/buckets, (i+1)*n/buckets
		var sum float64
		for j := start; j < end; j++ {
			v := float64(int16(binary.LittleEndian.Uint16(pcm[j*2:])))
			sum += v * v
		}
		if end > start {
			peaks[i] = sum / float64(end-start)
		}
		if peaks[i] > maxPeak {
			maxPeak = peaks[i]
		}
	}
	out := make([]byte, buckets)
	if maxPeak == 0 {
		return out
	}
	for i, pk := range peaks {
		out[i] = byte(100 * pk / maxPeak)
	}
	return out
}

// PrepareSticker converts the input to a 512x512 WebP sticker.
func (ms *MediaService) PrepareSticker(ctx context.Context, p *Prepared) error {
	if p.MimeType == "image/webp" {
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(p.Data)); err == nil && cfg.Width == 512 && cfg.Height == 512 {
			p.Width, p.Height = 512, 512
			p.Animated = bytes.Contains(p.Data[:min(len(p.Data), 64)], []byte("ANIM"))
			return nil
		}
	}
	if !ms.HasFFmpeg() {
		if p.MimeType == "image/webp" {
			p.Warnings = append(p.Warnings, "ffmpeg not available; sticker not resized to 512x512")
			return nil
		}
		return errors.New("stickers must be WebP images (ffmpeg is needed to convert other formats)")
	}
	animated := p.MimeType == "image/gif" || strings.HasPrefix(p.MimeType, "video/")
	return ms.withTemp(p.Data, extensionFor(p.MimeType, p.FileName), func(dir, in string) error {
		out := filepath.Join(dir, "out.webp")
		vf := "scale=512:512:force_original_aspect_ratio=decrease,format=rgba,pad=512:512:(ow-iw)/2:(oh-ih)/2:color=0x00000000"
		var args []string
		if animated {
			args = []string{"-t", "8", "-i", in, "-vf", "fps=15," + vf, "-c:v", "libwebp_anim", "-q:v", "50", "-loop", "0", "-an", out}
		} else {
			args = []string{"-i", in, "-vf", vf, "-frames:v", "1", "-c:v", "libwebp", "-q:v", "80", out}
		}
		if err := ms.run(ctx, args...); err != nil {
			return fmt.Errorf("converting sticker: %w", err)
		}
		data, err := os.ReadFile(out)
		if err != nil {
			return err
		}
		p.Data, p.MimeType, p.Width, p.Height, p.Animated = data, "image/webp", 512, 512, animated
		return nil
	})
}

type probeInfo struct {
	format     string
	duration   float64
	width      uint32
	height     uint32
	videoCodec string
	audioCodec string
}

func (ms *MediaService) probe(ctx context.Context, file string) (*probeInfo, error) {
	out, err := exec.CommandContext(ctx, ms.ffprobe, "-v", "error", "-show_entries",
		"format=format_name,duration:stream=codec_type,codec_name,width,height", "-of", "json", file).Output()
	if err != nil {
		return nil, err
	}
	var res struct {
		Format struct {
			FormatName string `json:"format_name"`
			Duration   string `json:"duration"`
		} `json:"format"`
		Streams []struct {
			CodecType string `json:"codec_type"`
			CodecName string `json:"codec_name"`
			Width     uint32 `json:"width"`
			Height    uint32 `json:"height"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		return nil, err
	}
	info := &probeInfo{format: res.Format.FormatName}
	info.duration, _ = strconv.ParseFloat(res.Format.Duration, 64)
	for _, s := range res.Streams {
		switch s.CodecType {
		case "video":
			if info.videoCodec == "" {
				info.videoCodec, info.width, info.height = s.CodecName, s.Width, s.Height
			}
		case "audio":
			if info.audioCodec == "" {
				info.audioCodec = s.CodecName
			}
		}
	}
	return info, nil
}

func (ms *MediaService) run(ctx context.Context, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	full := append([]string{"-hide_banner", "-loglevel", "error", "-y"}, args...)
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, ms.ffmpeg, full...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 300 {
			msg = msg[len(msg)-300:]
		}
		return fmt.Errorf("%w: %s", err, msg)
	}
	return nil
}

func (ms *MediaService) withTemp(data []byte, ext string, fn func(dir, in string) error) error {
	dir, err := os.MkdirTemp("", "wa-media-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	in := filepath.Join(dir, "in"+ext)
	if err := os.WriteFile(in, data, 0o600); err != nil {
		return err
	}
	return fn(dir, in)
}

func sanitizeName(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, s)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// SquareJPEG center-crops an image to a square and encodes it as a JPEG of
// at most size x size pixels (used for group photos).
func SquareJPEG(data []byte, size int) ([]byte, error) {
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	b := img.Bounds()
	side := min(b.Dx(), b.Dy())
	x0 := b.Min.X + (b.Dx()-side)/2
	y0 := b.Min.Y + (b.Dy()-side)/2
	crop := image.NewRGBA(image.Rect(0, 0, side, side))
	draw.Draw(crop, crop.Bounds(), img, image.Point{X: x0, Y: y0}, draw.Src)
	return encodeJPEG(resize(crop, size), 90)
}
