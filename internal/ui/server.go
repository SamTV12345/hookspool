// Package ui ist die interne Oberfläche: Live-Ansicht, Details und erneutes Zustellen.
// Sie hat keinen Login und darf nur im lokalen Netz erreichbar sein.
package ui

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SamTV12345/hookspool/internal/events"
	"github.com/SamTV12345/hookspool/internal/forward"
	"github.com/SamTV12345/hookspool/internal/store"
	"github.com/coder/websocket"
)

//go:embed static
var static embed.FS

const listLimit = 100

// Server liefert die Oberfläche aus.
type Server struct {
	Store    *store.Store
	Broker   *events.Broker
	Worker   *forward.Worker
	Hosts    []string
	MaxQueue int
	Log      *slog.Logger
}

// Snapshot ist der Zustand, den die Übersicht zeigt.
type Snapshot struct {
	Counts  store.Counts
	Queue   []store.Hook
	History []store.Hook
	Target  forward.TargetState
}

// Handler baut alle Routen samt Schutz gegen fremde Hosts und Cross-Site-Anfragen.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	files, err := fs.Sub(static, "static")
	if err != nil {
		panic(err) // eingebettet, kann nicht fehlen
	}
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(files)))
	mux.HandleFunc("GET /{$}", s.index)
	mux.HandleFunc("GET /ws", s.live)
	mux.HandleFunc("GET /hooks/{id}", s.detail)
	mux.HandleFunc("GET /status", s.status)
	mux.HandleFunc("POST /hooks/{id}/redeliver", s.redeliver)
	mux.HandleFunc("POST /hooks/{id}/discard", s.discard)
	mux.HandleFunc("POST /retry-now", s.retryNow)
	return s.guard(http.NewCrossOriginProtection().Handler(mux))
}

// guard lässt nur bekannte Hostnamen zu (gegen DNS-Rebinding) und setzt Sicherheits-Header.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if !slices.Contains(s.Hosts, strings.ToLower(host)) {
			http.Error(w, "unbekannter Host; siehe UI_HOSTS", http.StatusMisdirectedRequest)
			return
		}
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) snapshot(ctx context.Context) (Snapshot, error) {
	var snap Snapshot
	var err error
	if snap.Counts, err = s.Store.Counts(ctx); err != nil {
		return snap, err
	}
	if snap.Queue, err = s.Store.Queue(ctx, listLimit); err != nil {
		return snap, err
	}
	if snap.History, err = s.Store.History(ctx, listLimit); err != nil {
		return snap, err
	}
	snap.Target = s.Worker.Target()
	return snap, nil
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "nicht gefunden", http.StatusNotFound)
	case errors.Is(err, store.ErrDuplicate):
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, store.ErrFull):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	default:
		s.Log.Error("Oberfläche", "err", err)
		http.Error(w, "interner Fehler", http.StatusInternalServerError)
	}
}

func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	snap, err := s.snapshot(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := page("Übersicht", dashboard(snap)).Render(r.Context(), w); err != nil {
		s.Log.Debug("Seite nicht ausgeliefert", "err", err)
	}
}

// live schickt bei jeder Änderung die neu gerenderte Übersicht über den WebSocket.
func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil) // prüft, dass Origin und Host übereinstimmen
	if err != nil {
		return
	}
	defer conn.CloseNow() //nolint:errcheck
	changes, unsubscribe := s.Broker.Subscribe()
	defer unsubscribe()
	ctx := conn.CloseRead(r.Context()) // Browser sendet nichts

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		if err := s.push(ctx, conn); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-changes:
			// kurz sammeln, damit ein Schwung Hooks nicht hundertmal rendert
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		case <-ticker.C:
		}
	}
}

func (s *Server) push(ctx context.Context, conn *websocket.Conn) error {
	snap, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := dashboard(snap).Render(ctx, &buf); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, buf.Bytes())
}

func hookID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, store.ErrNotFound
	}
	return id, nil
}

func (s *Server) detail(w http.ResponseWriter, r *http.Request) {
	id, err := hookID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	hook, err := s.Store.Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := page("Webhook #"+strconv.FormatInt(id, 10), detail(hook)).Render(r.Context(), w); err != nil {
		s.Log.Debug("Seite nicht ausgeliefert", "err", err)
	}
}

func (s *Server) redeliver(w http.ResponseWriter, r *http.Request) {
	id, err := hookID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	newID, err := s.Store.Redeliver(r.Context(), id, s.MaxQueue)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.Log.Info("erneut eingereiht", "id", newID, "von", id)
	s.done(w, r)
}

func (s *Server) discard(w http.ResponseWriter, r *http.Request) {
	id, err := hookID(r)
	if err == nil {
		err = s.Store.Discard(r.Context(), id)
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	s.Log.Info("von Hand verworfen", "id", id)
	s.done(w, r)
}

func (s *Server) retryNow(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.RetryNow(r.Context()); err != nil {
		s.fail(w, err)
		return
	}
	s.done(w, r)
}

// done weckt den Worker, meldet die Änderung und führt ohne JavaScript zur Übersicht zurück.
func (s *Server) done(w http.ResponseWriter, r *http.Request) {
	s.Worker.Kick()
	s.Worker.Wake()
	s.Broker.Publish()
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	counts, err := s.Store.Counts(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	target := s.Worker.Target()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"pending": counts.Pending, "done": counts.Done, "dead": counts.Dead,
		"target_down": target.Down, "last_error": target.LastError,
	})
}
