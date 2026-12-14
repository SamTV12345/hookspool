// Package config liest die Einstellungen aus Umgebungsvariablen.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config enthält alle Einstellungen von hookspool.
type Config struct {
	DBPath     string
	TargetURL  string
	TargetHost string
	SecretsDir string
	HookAddr   string
	UIAddr     string
	// UIHosts sind die Hostnamen, unter denen die Oberfläche erreichbar sein darf.
	UIHosts []string

	MaxBody        int64
	MaxQueue       int
	MaxAge         time.Duration
	KeepFinished   time.Duration
	ForwardTimeout time.Duration
	ForwardGap     time.Duration
}

// Load liest die Konfiguration über getenv (im Betrieb os.Getenv).
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	str := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	num := func(key string, def int) int {
		v := str(key, "")
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s: %q ist keine positive Zahl", key, v))
			return def
		}
		return n
	}
	dur := func(key string, def time.Duration) time.Duration {
		v := str(key, "")
		if v == "" {
			return def
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: %q ist keine gültige Dauer (z. B. 30s, 72h)", key, v))
			return def
		}
		return d
	}

	cfg := Config{
		DBPath:         str("DB_PATH", "/data/hookspool.db"),
		TargetURL:      strings.TrimRight(str("TARGET_URL", ""), "/"),
		TargetHost:     str("TARGET_HOST", ""),
		SecretsDir:     str("SECRETS_DIR", "/secrets"),
		HookAddr:       str("HOOK_ADDR", ":8080"),
		UIAddr:         str("UI_ADDR", ":8081"),
		MaxBody:        int64(num("MAX_BODY_BYTES", 5<<20)),
		MaxQueue:       num("MAX_QUEUE", 2000),
		MaxAge:         dur("MAX_AGE", 72*time.Hour),
		KeepFinished:   dur("KEEP_FINISHED", 7*24*time.Hour),
		ForwardTimeout: dur("FORWARD_TIMEOUT", 30*time.Second),
		ForwardGap:     dur("FORWARD_GAP", 200*time.Millisecond),
	}
	for _, h := range strings.Split(str("UI_HOSTS", "localhost,127.0.0.1"), ",") {
		if h = strings.ToLower(strings.TrimSpace(h)); h != "" {
			cfg.UIHosts = append(cfg.UIHosts, h)
		}
	}
	if u, err := url.Parse(cfg.TargetURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		errs = append(errs, errors.New("TARGET_URL fehlt oder ist keine http(s)-URL"))
	}
	return cfg, errors.Join(errs...)
}

// LoadSecrets liest jede Datei in dir als erlaubtes Webhook-Secret.
func LoadSecrets(dir string) ([][]byte, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("secrets lesen: %w", err)
	}
	var secrets [][]byte
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			continue // Kubernetes legt ..data-Verzeichnisse an
		}
		path := filepath.Join(dir, e.Name())
		info, err := os.Stat(path) // folgt den Symlinks eines Secret-Volumes
		if err != nil || info.IsDir() {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("secret %s lesen: %w", e.Name(), err)
		}
		if v := strings.TrimSpace(string(data)); v != "" {
			secrets = append(secrets, []byte(v))
		}
	}
	if len(secrets) == 0 {
		return nil, fmt.Errorf("kein Webhook-Secret in %s", dir)
	}
	return secrets, nil
}
