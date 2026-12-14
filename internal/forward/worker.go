// Package forward stellt die gepufferten Webhooks an das Ziel zu.
package forward

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SamTV12345/hookspool/internal/store"
)

// Options steuern den Worker. Nullwerte werden durch die Vorgaben ersetzt.
type Options struct {
	TargetURL  string
	TargetHost string
	Timeout    time.Duration
	Gap        time.Duration // Pause zwischen zwei Zustellungen

	MaxAge       time.Duration
	KeepFinished time.Duration

	// Wartezeiten, wenn das Ziel nicht erreichbar ist (verdoppeln sich).
	MinBackoff, MaxBackoff time.Duration
	// Wartezeiten nach einer Fehlerantwort für einen einzelnen Hook.
	MinRetry, MaxRetry time.Duration
	// Poll ist die längste Ruhepause ohne neues Ereignis.
	Poll time.Duration
}

func (o *Options) defaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&o.Timeout, 30*time.Second)
	def(&o.MaxAge, 72*time.Hour)
	def(&o.KeepFinished, 7*24*time.Hour)
	def(&o.MinBackoff, 10*time.Second)
	def(&o.MaxBackoff, 2*time.Minute)
	def(&o.MinRetry, 5*time.Second)
	def(&o.MaxRetry, 5*time.Minute)
	def(&o.Poll, 2*time.Second)
}

// TargetState beschreibt, ob das Ziel zuletzt erreichbar war.
type TargetState struct {
	Down      bool
	Since     time.Time
	NextTry   time.Time
	LastError string
}

// Worker stellt nacheinander zu, ältester Hook zuerst.
type Worker struct {
	store   *store.Store
	opts    Options
	client  *http.Client
	changed func()
	log     *slog.Logger

	wake  chan struct{} // neuer Hook: nur aus der Ruhe wecken
	kick  chan struct{} // von Hand: auch die Wartezeit abbrechen
	beat  atomic.Int64
	mu    sync.Mutex
	state TargetState
}

// New erzeugt einen Worker. changed wird nach jeder Änderung aufgerufen.
func New(s *store.Store, opts Options, changed func(), log *slog.Logger) *Worker {
	opts.defaults()
	w := &Worker{
		store: s, opts: opts, changed: changed, log: log,
		client: &http.Client{
			Timeout: opts.Timeout,
			// Weiterleitungen nicht folgen, sonst würde aus dem POST ein GET.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		wake: make(chan struct{}, 1),
		kick: make(chan struct{}, 1),
	}
	w.beat.Store(time.Now().UnixNano())
	return w
}

// Wake meldet einen neuen Hook.
func (w *Worker) Wake() { signal(w.wake) }

// Kick bricht eine laufende Wartezeit ab (Bedienung über die Oberfläche).
func (w *Worker) Kick() { signal(w.kick) }

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Healthy meldet, ob sich die Schleife kürzlich bewegt hat.
func (w *Worker) Healthy() bool {
	limit := w.opts.MaxBackoff + w.opts.Timeout + time.Minute
	return time.Since(time.Unix(0, w.beat.Load())) < limit
}

// Target liefert den zuletzt beobachteten Zustand des Ziels.
func (w *Worker) Target() TargetState {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.state
}

// Run arbeitet, bis ctx endet.
func (w *Worker) Run(ctx context.Context) {
	backoff := w.opts.MinBackoff
	var lastClean time.Time
	for ctx.Err() == nil {
		w.beat.Store(time.Now().UnixNano())
		if time.Since(lastClean) > time.Minute {
			changed, err := w.store.Housekeeping(ctx, w.opts.MaxAge, w.opts.KeepFinished)
			if err != nil {
				w.log.Error("Aufräumen fehlgeschlagen", "err", err)
			} else if changed {
				w.changed()
			}
			lastClean = time.Now()
		}

		hook, err := w.store.NextDue(ctx)
		if errors.Is(err, store.ErrNotFound) {
			w.sleep(ctx, w.opts.Poll, w.wake)
			continue
		}
		if err != nil {
			w.log.Error("Warteschlange nicht lesbar", "err", err)
			w.sleep(ctx, w.opts.Poll, nil)
			continue
		}

		select {
		case <-w.kick: // ältere Signale verfallen, sonst fiele die nächste Wartezeit aus
		default:
		}
		code, sendErr := w.send(ctx, hook)
		if ctx.Err() != nil {
			return // Abbruch beim Beenden ist kein Fehlversuch
		}
		switch {
		case sendErr != nil:
			// Ziel nicht erreichbar: Der Hook bleibt vorne, alle warten gemeinsam.
			w.record(w.store.MarkRetry(ctx, hook.ID, 0, sendErr.Error(), 0))
			w.setDown(sendErr, backoff)
			w.log.Warn("Ziel nicht erreichbar", "err", sendErr, "warte", backoff)
			w.changed()
			if w.sleep(ctx, backoff, w.kick) {
				backoff = w.opts.MinBackoff
			} else {
				backoff = min(backoff*2, w.opts.MaxBackoff)
			}
			continue
		case code >= 200 && code < 300:
			w.record(w.store.MarkDone(ctx, hook.ID, code))
			w.log.Info("zugestellt", "id", hook.ID, "code", code, "versuch", hook.Attempts+1)
		case permanent(code):
			w.record(w.store.MarkDead(ctx, hook.ID, code, fmt.Sprintf("HTTP %d", code)))
			w.log.Error("verworfen", "id", hook.ID, "code", code)
		default:
			delay := w.opts.MinRetry << min(hook.Attempts, 6)
			delay = min(delay, w.opts.MaxRetry)
			w.record(w.store.MarkRetry(ctx, hook.ID, code, fmt.Sprintf("HTTP %d", code), delay))
			w.log.Warn("Fehlerantwort", "id", hook.ID, "code", code, "warte", delay)
		}
		backoff = w.opts.MinBackoff
		w.setUp()
		w.changed()
		w.sleep(ctx, w.opts.Gap, nil)
	}
}

// permanent: 4xx-Antworten, an denen Warten nichts ändert (z. B. falsche Signatur).
func permanent(code int) bool {
	switch code {
	case http.StatusNotFound, http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return false
	}
	return code >= 400 && code < 500
}

func (w *Worker) send(ctx context.Context, h store.Hook) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.opts.TargetURL+h.Path, bytes.NewReader(h.Body))
	if err != nil {
		return 0, err
	}
	for k, v := range h.Headers {
		req.Header.Set(k, v)
	}
	if w.opts.TargetHost != "" {
		req.Host = w.opts.TargetHost
	}
	res, err := w.client.Do(req)
	if err != nil {
		// nur die Ursache zeigen, ohne das wiederholte `Post "<url>":`
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
	return res.StatusCode, nil
}

// sleep wartet d. Es liefert true, wenn ein Signal auf interrupt die Pause beendet hat.
func (w *Worker) sleep(ctx context.Context, d time.Duration, interrupt <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-interrupt:
		return true
	}
	return false
}

func (w *Worker) record(err error) {
	if err != nil {
		w.log.Error("Status nicht gespeichert", "err", err)
	}
}

func (w *Worker) setDown(err error, wait time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.state.Down {
		w.state.Since = time.Now()
	}
	w.state.Down = true
	w.state.NextTry = time.Now().Add(wait)
	w.state.LastError = err.Error()
}

func (w *Worker) setUp() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.state = TargetState{}
}
