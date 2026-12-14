package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestLoad(t *testing.T) {
	cfg, err := Load(env(map[string]string{"TARGET_URL": "http://target/", "UI_HOSTS": "Hookspool.lan, localhost", "MAX_AGE": "1h"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TargetURL != "http://target" || cfg.MaxAge != time.Hour || cfg.MaxQueue != 2000 || cfg.UIHosts[0] != "hookspool.lan" {
		t.Fatalf("%+v", cfg)
	}
}

func TestLoadRejects(t *testing.T) {
	for name, m := range map[string]map[string]string{
		"ohne Ziel":     {},
		"falsches Ziel": {"TARGET_URL": "10.0.0.1"},
		"falsche Zahl":  {"TARGET_URL": "http://t", "MAX_QUEUE": "-1"},
		"falsche Dauer": {"TARGET_URL": "http://t", "MAX_AGE": "72"},
	} {
		if _, err := Load(env(m)); err == nil {
			t.Errorf("%s: Fehler erwartet", name)
		}
	}
}

func TestLoadSecrets(t *testing.T) {
	dir := t.TempDir()
	if _, err := LoadSecrets(dir); err == nil {
		t.Fatal("leerer Ordner muss scheitern")
	}
	// so sieht ein Kubernetes-Secret-Volume aus: versteckter Ordner plus Symlink
	data := filepath.Join(dir, "..data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "secretToken"), []byte("geheim\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..data", "secretToken"), filepath.Join(dir, "secretToken")); err != nil {
		t.Skip("keine Symlinks:", err)
	}
	s, err := LoadSecrets(dir)
	if err != nil || len(s) != 1 || string(s[0]) != "geheim" {
		t.Fatalf("%q %v", s, err)
	}
}
