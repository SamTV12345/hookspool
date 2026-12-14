// Package app verdrahtet Speicher, Annahme, Zustellung und Oberfläche.
package app

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/SamTV12345/hookspool/internal/config"
	"github.com/SamTV12345/hookspool/internal/events"
	"github.com/SamTV12345/hookspool/internal/forward"
	"github.com/SamTV12345/hookspool/internal/ingest"
	"github.com/SamTV12345/hookspool/internal/store"
	"github.com/SamTV12345/hookspool/internal/ui"
)

// App ist eine fertig verdrahtete Instanz.
type App struct {
	Hooks  http.Handler // öffentlicher Port
	UI     http.Handler // interner Port
	Worker *forward.Worker
	store  *store.Store
}

// New baut eine Instanz. tune darf die Wartezeiten anpassen (Tests).
func New(cfg config.Config, secrets [][]byte, log *slog.Logger, tune ...func(*forward.Options)) (*App, error) {
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		return nil, err
	}
	broker := events.NewBroker()
	opts := forward.Options{
		TargetURL: cfg.TargetURL, TargetHost: cfg.TargetHost,
		Timeout: cfg.ForwardTimeout, Gap: cfg.ForwardGap,
		MaxAge: cfg.MaxAge, KeepFinished: cfg.KeepFinished,
	}
	for _, f := range tune {
		f(&opts)
	}
	worker := forward.New(st, opts, broker.Publish, log)
	server := &ui.Server{Store: st, Broker: broker, Worker: worker, Hosts: cfg.UIHosts, MaxQueue: cfg.MaxQueue, Log: log}
	return &App{
		Hooks: &ingest.Handler{
			Store: st, Secrets: secrets, MaxBody: cfg.MaxBody, MaxQueue: cfg.MaxQueue, Log: log,
			Healthy: worker.Healthy,
			Stored:  func() { worker.Wake(); broker.Publish() },
		},
		UI:     server.Handler(),
		Worker: worker,
		store:  st,
	}, nil
}

// Close schließt den Speicher.
func (a *App) Close() error { return a.store.Close() }

// Serve bedient beide Ports und stellt zu, bis ctx endet.
func (a *App) Serve(ctx context.Context, hooks, ui net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	newServer := func(h http.Handler) *http.Server {
		return &http.Server{
			Handler:           h,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			IdleTimeout:       2 * time.Minute,
			// beendet beim Stoppen auch die WebSockets
			BaseContext: func(net.Listener) context.Context { return ctx },
		}
	}
	servers := []*http.Server{newServer(a.Hooks), newServer(a.UI)}
	errs := make(chan error, len(servers))
	for i, l := range []net.Listener{hooks, ui} {
		go func() { errs <- servers[i].Serve(l) }()
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.Worker.Run(ctx)
	}()

	var result error
	select {
	case <-ctx.Done():
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			result = err
		}
	}
	cancel()
	shutdown, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	for _, s := range servers {
		if err := s.Shutdown(shutdown); err != nil {
			result = errors.Join(result, err)
		}
	}
	wg.Wait()
	return result
}
