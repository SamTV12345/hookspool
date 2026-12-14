// Command hookspool puffert GitHub-Webhooks, bis das Ziel erreichbar ist.
package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata" // TZ=Europe/Berlin auch ohne Zeitzonendaten im Image

	"github.com/SamTV12345/hookspool/internal/app"
	"github.com/SamTV12345/hookspool/internal/config"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("Abbruch", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	secrets, err := config.LoadSecrets(cfg.SecretsDir)
	if err != nil {
		return err
	}
	a, err := app.New(cfg, secrets, log)
	if err != nil {
		return err
	}
	defer a.Close() //nolint:errcheck

	hooks, err := net.Listen("tcp", cfg.HookAddr)
	if err != nil {
		return err
	}
	ui, err := net.Listen("tcp", cfg.UIAddr)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("bereit", "hooks", cfg.HookAddr, "ui", cfg.UIAddr, "ziel", cfg.TargetURL)
	return a.Serve(ctx, hooks, ui)
}
