// Package ingest nimmt die Webhooks von GitHub an. Nur dieser Handler hängt öffentlich im Netz.
package ingest

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/SamTV12345/hookspool/internal/store"
)

// Diese Header werden gespeichert und unverändert weitergereicht.
var keepHeaders = []string{
	"Content-Type", "User-Agent", "X-GitHub-Event", "X-GitHub-Delivery", "X-GitHub-Hook-ID",
	"X-GitHub-Hook-Installation-Target-ID", "X-GitHub-Hook-Installation-Target-Type",
	"X-Hub-Signature", "X-Hub-Signature-256",
}

// Handler prüft, speichert und bestätigt Webhooks.
type Handler struct {
	Store    *store.Store
	Secrets  [][]byte
	MaxBody  int64
	MaxQueue int
	// Stored wird nach jedem gespeicherten Hook aufgerufen.
	Stored func()
	// Healthy meldet, ob der Zustell-Worker noch arbeitet.
	Healthy func() bool
	Log     *slog.Logger
}

// ServeHTTP nimmt POST auf jedem Pfad an; GET /healthz dient den Probes.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		if !h.Healthy() {
			reply(w, http.StatusInternalServerError, "worker haengt")
			return
		}
		reply(w, http.StatusOK, "ok")
	case r.Method == http.MethodPost:
		h.accept(w, r)
	default:
		reply(w, http.StatusNotFound, "nicht gefunden")
	}
}

func (h *Handler) accept(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.MaxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			reply(w, http.StatusRequestEntityTooLarge, "zu gross")
			return
		}
		reply(w, http.StatusBadRequest, "Body nicht lesbar")
		return
	}
	if !h.signatureOK(body, r.Header.Get("X-Hub-Signature-256")) {
		reply(w, http.StatusUnauthorized, "Signatur ungueltig")
		return
	}
	event := r.Header.Get("X-GitHub-Event")
	if event == "ping" {
		reply(w, http.StatusOK, "pong")
		return
	}
	headers := map[string]string{}
	for _, name := range keepHeaders {
		if v := r.Header.Get(name); v != "" {
			headers[name] = v
		}
	}
	repo, ref := describe(r.Header.Get("Content-Type"), body)
	id, err := h.Store.Enqueue(r.Context(), store.NewHook{
		Delivery: r.Header.Get("X-GitHub-Delivery"),
		Event:    event, Repo: repo, Ref: ref,
		Path: r.URL.RequestURI(), Headers: headers, Body: body,
	}, h.MaxQueue)
	switch {
	case errors.Is(err, store.ErrDuplicate):
		reply(w, http.StatusAccepted, "bereits in der Warteschlange")
	case errors.Is(err, store.ErrFull):
		h.Log.Error("Warteschlange voll, lehne ab", "max", h.MaxQueue)
		reply(w, http.StatusServiceUnavailable, "Warteschlange voll")
	case err != nil:
		h.Log.Error("Speichern fehlgeschlagen", "err", err)
		reply(w, http.StatusInternalServerError, "Speichern fehlgeschlagen")
	default:
		h.Log.Info("gepuffert", "id", id, "event", event, "repo", repo, "ref", ref)
		h.Stored()
		reply(w, http.StatusAccepted, fmt.Sprintf("gepuffert %d", id))
	}
}

func (h *Handler) signatureOK(body []byte, header string) bool {
	given, ok := strings.CutPrefix(header, "sha256=")
	if !ok {
		return false
	}
	sig, err := hex.DecodeString(given)
	if err != nil {
		return false
	}
	for _, secret := range h.Secrets {
		mac := hmac.New(sha256.New, secret)
		mac.Write(body)
		if hmac.Equal(sig, mac.Sum(nil)) {
			return true
		}
	}
	return false
}

// describe liest Repository und Ref für die Anzeige aus dem Payload.
func describe(contentType string, body []byte) (repo, ref string) {
	if !strings.HasPrefix(contentType, "application/json") {
		return "", ""
	}
	var p struct {
		Ref        string `json:"ref"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
		PullRequest struct {
			Number int `json:"number"`
		} `json:"pull_request"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return "", ""
	}
	if p.PullRequest.Number > 0 {
		p.Ref = fmt.Sprintf("PR #%d", p.PullRequest.Number)
	}
	return p.Repository.FullName, strings.TrimPrefix(p.Ref, "refs/heads/")
}

func reply(w http.ResponseWriter, code int, text string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	fmt.Fprintln(w, text)
}
