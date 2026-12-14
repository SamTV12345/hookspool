package ui

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/SamTV12345/hookspool/internal/store"
)

// Zeitzone der Anzeige; die Datenbank ist eingebettet (siehe cmd/hookspool).
func clock(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Local().Format("02.01. 15:04:05")
}

func statusText(h store.Hook) string {
	switch {
	case h.Status == store.Done:
		return "zugestellt"
	case h.Status == store.Dead:
		return "verworfen"
	case h.Attempts > 0:
		return "wird wiederholt"
	}
	return "wartet"
}

func subject(h store.Hook) string {
	if h.Repo == "" {
		return "–"
	}
	return h.Repo
}

func result(h store.Hook) string {
	if h.LastError != "" {
		return h.LastError
	}
	if h.LastCode != 0 {
		return fmt.Sprintf("HTTP %d", h.LastCode)
	}
	return ""
}

func pretty(body []byte) string {
	var buf bytes.Buffer
	if err := json.Indent(&buf, body, "", "  "); err != nil {
		return string(body)
	}
	return buf.String()
}

func headerNames(h map[string]string) []string {
	names := make([]string, 0, len(h))
	for k := range h {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}
