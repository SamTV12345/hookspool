// Package store speichert die Webhooks dauerhaft in SQLite.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"time"

	_ "modernc.org/sqlite" // SQLite-Treiber ohne CGO
)

// Status eines Webhooks.
type Status string

const (
	Pending Status = "pending" // wartet auf Zustellung
	Done    Status = "done"    // zugestellt
	Dead    Status = "dead"    // verworfen, wird nicht mehr versucht
)

var (
	ErrFull      = errors.New("warteschlange voll")
	ErrDuplicate = errors.New("zustellung ist bereits in der Warteschlange")
	ErrNotFound  = errors.New("webhook nicht gefunden")
)

// NewHook ist ein angenommener Webhook.
type NewHook struct {
	Delivery string
	Event    string
	Repo     string
	Ref      string
	Path     string
	Headers  map[string]string
	Body     []byte
}

// Hook ist ein gespeicherter Webhook. Headers und Body sind nur bei Get und NextDue gefüllt.
type Hook struct {
	ID           int64
	Delivery     string
	Event        string
	Repo         string
	Ref          string
	Path         string
	Headers      map[string]string
	Body         []byte
	Status       Status
	Attempts     int
	Received     time.Time
	Finished     time.Time // null, solange Pending
	LastCode     int       // 0 = noch keine HTTP-Antwort
	LastError    string
	RedeliveryOf int64 // 0 = kommt direkt von GitHub
}

// Counts zählt die Einträge je Status.
type Counts struct {
	Pending, Done, Dead int
}

// Store ist die Warteschlange auf der Platte.
type Store struct {
	db  *sql.DB
	now func() time.Time
}

const schema = `
CREATE TABLE IF NOT EXISTS hooks(
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	delivery      TEXT NOT NULL DEFAULT '',
	event         TEXT NOT NULL DEFAULT '',
	repo          TEXT NOT NULL DEFAULT '',
	ref           TEXT NOT NULL DEFAULT '',
	path          TEXT NOT NULL,
	headers       TEXT NOT NULL,
	body          BLOB NOT NULL,
	status        TEXT NOT NULL,
	attempts      INTEGER NOT NULL DEFAULT 0,
	received      INTEGER NOT NULL,
	next_try      INTEGER NOT NULL,
	finished      INTEGER NOT NULL DEFAULT 0,
	last_code     INTEGER NOT NULL DEFAULT 0,
	last_error    TEXT NOT NULL DEFAULT '',
	redelivery_of INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS hooks_due ON hooks(status, next_try);
CREATE UNIQUE INDEX IF NOT EXISTS hooks_delivery_pending ON hooks(delivery)
	WHERE status='pending' AND delivery<>'';
`

// Open öffnet (oder erzeugt) die Datenbank unter path.
func Open(path string) (*Store, error) {
	q := url.Values{}
	for _, p := range []string{"journal_mode(WAL)", "synchronous(FULL)", "busy_timeout(5000)"} {
		q.Add("_pragma", p)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("datenbank öffnen: %w", err)
	}
	// Eine Verbindung: SQLite schreibt ohnehin nur nacheinander.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("schema anlegen: %w", err)
	}
	return &Store{db: db, now: time.Now}, nil
}

// Close schließt die Datenbank.
func (s *Store) Close() error { return s.db.Close() }

// SetClock ersetzt die Uhr (für Tests).
func (s *Store) SetClock(now func() time.Time) { s.now = now }

// Enqueue speichert einen neuen Webhook am Ende der Warteschlange.
func (s *Store) Enqueue(ctx context.Context, h NewHook, maxQueue int) (int64, error) {
	return s.insert(ctx, h, 0, maxQueue)
}

// Redeliver reiht eine Kopie eines gespeicherten Webhooks erneut ein.
func (s *Store) Redeliver(ctx context.Context, id int64, maxQueue int) (int64, error) {
	old, err := s.Get(ctx, id)
	if err != nil {
		return 0, err
	}
	if old.Status == Pending {
		return 0, ErrDuplicate
	}
	return s.insert(ctx, NewHook{
		Delivery: old.Delivery, Event: old.Event, Repo: old.Repo, Ref: old.Ref,
		Path: old.Path, Headers: old.Headers, Body: old.Body,
	}, old.ID, maxQueue)
}

func (s *Store) insert(ctx context.Context, h NewHook, redeliveryOf int64, maxQueue int) (int64, error) {
	headers, err := json.Marshal(h.Headers)
	if err != nil {
		return 0, err
	}
	if h.Body == nil {
		h.Body = []byte{}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() //nolint:errcheck // nach Commit wirkungslos

	if h.Delivery != "" {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM hooks WHERE status='pending' AND delivery=?`, h.Delivery).Scan(&n); err != nil {
			return 0, err
		}
		if n > 0 {
			return 0, ErrDuplicate
		}
	}
	var pending int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM hooks WHERE status='pending'`).Scan(&pending); err != nil {
		return 0, err
	}
	if pending >= maxQueue {
		return 0, ErrFull
	}
	now := s.now().UnixMilli()
	res, err := tx.ExecContext(ctx, `INSERT INTO hooks
		(delivery,event,repo,ref,path,headers,body,status,received,next_try,redelivery_of)
		VALUES(?,?,?,?,?,?,?,'pending',?,?,?)`,
		h.Delivery, h.Event, h.Repo, h.Ref, h.Path, string(headers), h.Body, now, now, redeliveryOf)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

const columns = `id,delivery,event,repo,ref,path,status,attempts,received,finished,last_code,last_error,redelivery_of`

type scanner interface{ Scan(...any) error }

func scanHook(row scanner, extra ...any) (Hook, error) {
	var h Hook
	var received, finished int64
	dest := append([]any{&h.ID, &h.Delivery, &h.Event, &h.Repo, &h.Ref, &h.Path, &h.Status, &h.Attempts,
		&received, &finished, &h.LastCode, &h.LastError, &h.RedeliveryOf}, extra...)
	if err := row.Scan(dest...); err != nil {
		return Hook{}, err
	}
	h.Received = time.UnixMilli(received)
	if finished > 0 {
		h.Finished = time.UnixMilli(finished)
	}
	return h, nil
}

func (s *Store) one(ctx context.Context, where string, args ...any) (Hook, error) {
	var headers string
	var body []byte
	row := s.db.QueryRowContext(ctx, `SELECT `+columns+`,headers,body FROM hooks `+where, args...)
	h, err := scanHook(row, &headers, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return Hook{}, ErrNotFound
	}
	if err != nil {
		return Hook{}, err
	}
	if err := json.Unmarshal([]byte(headers), &h.Headers); err != nil {
		return Hook{}, fmt.Errorf("header von %d lesen: %w", h.ID, err)
	}
	h.Body = body
	return h, nil
}

// Get liefert einen Webhook samt Headern und Body.
func (s *Store) Get(ctx context.Context, id int64) (Hook, error) {
	return s.one(ctx, `WHERE id=?`, id)
}

// NextDue liefert den ältesten fälligen Webhook oder ErrNotFound.
func (s *Store) NextDue(ctx context.Context) (Hook, error) {
	return s.one(ctx, `WHERE status='pending' AND next_try<=? ORDER BY id LIMIT 1`, s.now().UnixMilli())
}

// Die Mark-Methoden ändern nur offene Einträge: Wurde ein Hook während der
// Zustellung verworfen, bleibt er verworfen. Ausnahme ist eine erfolgreiche Zustellung.

// MarkDone vermerkt eine erfolgreiche Zustellung.
func (s *Store) MarkDone(ctx context.Context, id int64, code int) error {
	_, err := s.db.ExecContext(ctx, `UPDATE hooks SET status='done', attempts=attempts+1, finished=?, last_code=?, last_error='' WHERE id=?`,
		s.now().UnixMilli(), code, id)
	return err
}

// MarkDead verwirft einen Webhook nach einer endgültigen Ablehnung.
func (s *Store) MarkDead(ctx context.Context, id int64, code int, reason string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE hooks SET status='dead', attempts=attempts+1, finished=?, last_code=?, last_error=? WHERE id=? AND status='pending'`,
		s.now().UnixMilli(), code, reason, id)
	return err
}

// MarkRetry vermerkt einen Fehlversuch; der Hook ist nach delay wieder fällig.
func (s *Store) MarkRetry(ctx context.Context, id int64, code int, reason string, delay time.Duration) error {
	_, err := s.db.ExecContext(ctx, `UPDATE hooks SET attempts=attempts+1, next_try=?, last_code=?, last_error=? WHERE id=? AND status='pending'`,
		s.now().Add(delay).UnixMilli(), code, reason, id)
	return err
}

// Discard nimmt einen offenen Webhook von Hand aus der Warteschlange.
func (s *Store) Discard(ctx context.Context, id int64) error {
	res, err := s.db.ExecContext(ctx, `UPDATE hooks SET status='dead', finished=?, last_error='von Hand verworfen' WHERE id=? AND status='pending'`,
		s.now().UnixMilli(), id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errors.Join(ErrNotFound, err)
	}
	return nil
}

// RetryNow macht alle offenen Webhooks sofort fällig.
func (s *Store) RetryNow(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `UPDATE hooks SET next_try=? WHERE status='pending'`, s.now().UnixMilli())
	return err
}

// Housekeeping verwirft zu alte offene Hooks und löscht alte erledigte.
// Es meldet, ob sich etwas geändert hat.
func (s *Store) Housekeeping(ctx context.Context, maxAge, keepFinished time.Duration) (bool, error) {
	now := s.now()
	expired, err := s.db.ExecContext(ctx, `UPDATE hooks SET status='dead', finished=?, last_error='abgelaufen' WHERE status='pending' AND received<?`,
		now.UnixMilli(), now.Add(-maxAge).UnixMilli())
	if err != nil {
		return false, err
	}
	purged, err := s.db.ExecContext(ctx, `DELETE FROM hooks WHERE status<>'pending' AND finished<?`, now.Add(-keepFinished).UnixMilli())
	if err != nil {
		return false, err
	}
	a, _ := expired.RowsAffected()
	b, _ := purged.RowsAffected()
	return a+b > 0, nil
}

// Queue liefert die offenen Webhooks, ältester zuerst.
func (s *Store) Queue(ctx context.Context, limit int) ([]Hook, error) {
	return s.list(ctx, `WHERE status='pending' ORDER BY id LIMIT ?`, limit)
}

// History liefert die erledigten Webhooks, zuletzt erledigter zuerst.
func (s *Store) History(ctx context.Context, limit int) ([]Hook, error) {
	return s.list(ctx, `WHERE status<>'pending' ORDER BY finished DESC, id DESC LIMIT ?`, limit)
}

func (s *Store) list(ctx context.Context, where string, args ...any) ([]Hook, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+columns+` FROM hooks `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Hook
	for rows.Next() {
		h, err := scanHook(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// Counts zählt die Einträge je Status.
func (s *Store) Counts(ctx context.Context) (Counts, error) {
	var c Counts
	err := s.db.QueryRowContext(ctx, `SELECT
		COUNT(*) FILTER (WHERE status='pending'),
		COUNT(*) FILTER (WHERE status='done'),
		COUNT(*) FILTER (WHERE status='dead') FROM hooks`).Scan(&c.Pending, &c.Done, &c.Dead)
	return c, err
}
