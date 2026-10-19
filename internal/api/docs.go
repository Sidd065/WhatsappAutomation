package api

import (
	"bytes"
	_ "embed"
	"net/http"
)

//go:embed openapi.yaml
var openAPISpec []byte

//go:embed docs.html
var docsPage []byte

//go:embed swagger.html
var swaggerPage []byte

// handleOpenAPI serves the spec with this server's public base URL filled
// in, so generated code samples point at the address the reader is using.
func (s *Server) handleOpenAPI(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, err := w.Write(bytes.ReplaceAll(openAPISpec, []byte("__SERVER_URL__"), []byte(baseURL(r))))
	return err
}

func (s *Server) handleDocs(w http.ResponseWriter, r *http.Request) error {
	return servePage(w, docsPage)
}

func (s *Server) handleSwagger(w http.ResponseWriter, r *http.Request) error {
	return servePage(w, swaggerPage)
}

func servePage(w http.ResponseWriter, page []byte) error {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, err := w.Write(page)
	return err
}

// baseURL reconstructs the externally visible scheme and host (behind the
// Cloudflare tunnel the request arrives as plain HTTP with forwarding headers).
func baseURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if p := r.Header.Get("X-Forwarded-Proto"); p == "https" || p == "http" {
		scheme = p
	}
	host := r.Host
	if h := r.Header.Get("X-Forwarded-Host"); h != "" {
		host = h
	}
	return scheme + "://" + host
}
