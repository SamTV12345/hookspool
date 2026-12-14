package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func hook(delivery string) NewHook {
	return NewHook{Delivery: delivery, Event: "push", Path: "/", Headers: map[string]string{"X-GitHub-Event": "push"}, Body: []byte(`{"a":1}`)}
}

func TestQueueSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	s := open(t, path)
	id, err := s.Enqueue(ctx, hook("a"), 10)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()

	got, err := open(t, path).NextDue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != id || string(got.Body) != `{"a":1}` || got.Headers["X-GitHub-Event"] != "push" {
		t.Fatalf("unerwarteter Hook: %+v", got)
	}
}

func TestDuplicateAndFull(t *testing.T) {
	ctx := context.Background()
	s := open(t, filepath.Join(t.TempDir(), "q.db"))
	if _, err := s.Enqueue(ctx, hook("a"), 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(ctx, hook("a"), 2); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("erwartet ErrDuplicate, bekam %v", err)
	}
	if _, err := s.Enqueue(ctx, hook("b"), 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(ctx, hook("c"), 2); !errors.Is(err, ErrFull) {
		t.Fatalf("erwartet ErrFull, bekam %v", err)
	}
}

func TestRedeliverKeepsOriginal(t *testing.T) {
	ctx := context.Background()
	s := open(t, filepath.Join(t.TempDir(), "q.db"))
	id, _ := s.Enqueue(ctx, hook("a"), 10)
	if _, err := s.Redeliver(ctx, id, 10); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("offener Hook darf nicht doppelt rein: %v", err)
	}
	if err := s.MarkDone(ctx, id, 202); err != nil {
		t.Fatal(err)
	}
	again, err := s.Redeliver(ctx, id, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Redeliver(ctx, id, 10); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("zweimal klicken darf nicht doppelt einreihen: %v", err)
	}
	copy, _ := s.Get(ctx, again)
	if copy.RedeliveryOf != id || copy.Status != Pending || string(copy.Body) != `{"a":1}` {
		t.Fatalf("Kopie falsch: %+v", copy)
	}
	if old, _ := s.Get(ctx, id); old.Status != Done {
		t.Fatalf("Original verändert: %s", old.Status)
	}
	if _, err := s.Redeliver(ctx, 999, 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("erwartet ErrNotFound, bekam %v", err)
	}
}

func TestRetryDelayAndRetryNow(t *testing.T) {
	ctx := context.Background()
	s := open(t, filepath.Join(t.TempDir(), "q.db"))
	now := time.Unix(1_000_000, 0)
	s.SetClock(func() time.Time { return now })
	id, _ := s.Enqueue(ctx, hook("a"), 10)
	if err := s.MarkRetry(ctx, id, 503, "HTTP 503", time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := s.NextDue(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("darf noch nicht fällig sein: %v", err)
	}
	if err := s.RetryNow(ctx); err != nil {
		t.Fatal(err)
	}
	h, err := s.NextDue(ctx)
	if err != nil || h.Attempts != 1 {
		t.Fatalf("fällig erwartet, attempts=%d err=%v", h.Attempts, err)
	}
}

func TestDiscardedStaysDiscarded(t *testing.T) {
	ctx := context.Background()
	s := open(t, filepath.Join(t.TempDir(), "q.db"))
	id, _ := s.Enqueue(ctx, hook("a"), 10)
	if err := s.Discard(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkRetry(ctx, id, 503, "spät", 0); err != nil {
		t.Fatal(err)
	}
	if h, _ := s.Get(ctx, id); h.Status != Dead || h.LastError != "von Hand verworfen" {
		t.Fatalf("Status überschrieben: %+v", h)
	}
	if err := s.Discard(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("erwartet ErrNotFound, bekam %v", err)
	}
}

func TestHousekeeping(t *testing.T) {
	ctx := context.Background()
	s := open(t, filepath.Join(t.TempDir(), "q.db"))
	now := time.Unix(1_000_000, 0)
	s.SetClock(func() time.Time { return now })
	id, _ := s.Enqueue(ctx, hook("a"), 10)

	now = now.Add(2 * time.Hour)
	if changed, err := s.Housekeeping(ctx, time.Hour, 24*time.Hour); err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	if h, _ := s.Get(ctx, id); h.Status != Dead || h.LastError != "abgelaufen" {
		t.Fatalf("nicht abgelaufen: %+v", h)
	}
	now = now.Add(25 * time.Hour)
	if _, err := s.Housekeeping(ctx, time.Hour, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("nicht gelöscht: %v", err)
	}
}
