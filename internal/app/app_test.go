package app

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/SamTV12345/hookspool/internal/config"
	"github.com/SamTV12345/hookspool/internal/forward"
)

const secret = "test-secret"

// target spielt Traefik samt EventListener auf dem Build-Server.
type target struct {
	mu     sync.Mutex
	code   int
	got    []string
	header http.Header
	host   string
	path   string
}

func (t *target) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.code < 300 {
		t.got = append(t.got, string(body))
		t.header, t.host, t.path = r.Header.Clone(), r.Host, r.URL.RequestURI()
	}
	w.WriteHeader(t.code)
}

func (t *target) setCode(c int) { t.mu.Lock(); t.code = c; t.mu.Unlock() }

func (t *target) delivered() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.got...)
}

type instance struct {
	hooks, ui string
	stop      func()
}

func start(t *testing.T, db, targetURL string) instance {
	t.Helper()
	cfg := config.Config{
		DBPath: db, TargetURL: targetURL, TargetHost: "tekton-hooks.example",
		UIHosts: []string{"127.0.0.1"}, MaxBody: 1024, MaxQueue: 50,
		MaxAge: time.Hour, KeepFinished: time.Hour, ForwardTimeout: time.Second, ForwardGap: time.Millisecond,
	}
	a, err := New(cfg, [][]byte{[]byte("alt"), []byte(secret)}, slog.New(slog.DiscardHandler), func(o *forward.Options) {
		o.MinBackoff, o.MaxBackoff = 10*time.Millisecond, 40*time.Millisecond
		o.MinRetry, o.MaxRetry = 10*time.Millisecond, 40*time.Millisecond
		o.Poll = 10 * time.Millisecond
	})
	if err != nil {
		t.Fatal(err)
	}
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	hl, ul := listen(), listen()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Serve(ctx, hl, ul) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
		a.Close()
	})
	t.Cleanup(stop)
	return instance{hooks: "http://" + hl.Addr().String(), ui: "http://" + ul.Addr().String(), stop: stop}
}

func sign(body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func do(t *testing.T, method, url, body string, header map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(data)
}

func push(t *testing.T, in instance, delivery, body string) int {
	t.Helper()
	code, _ := do(t, "POST", in.hooks+"/", body, map[string]string{
		"Content-Type": "application/json", "X-GitHub-Event": "push",
		"X-GitHub-Delivery": delivery, "X-Hub-Signature-256": sign(body),
		"Authorization": "darf-nicht-weiter",
	})
	return code
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("Zeit abgelaufen: " + what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func statusContains(t *testing.T, in instance, want string) func() bool {
	return func() bool { _, b := do(t, "GET", in.ui+"/status", "", nil); return strings.Contains(b, want) }
}

func deadURL(t *testing.T) (string, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr, addr
}

func TestBuffersWhileTargetIsDownThenDeliversInOrder(t *testing.T) {
	url, addr := deadURL(t)
	db := filepath.Join(t.TempDir(), "q.db")
	in := start(t, db, url)

	bodies := []string{`{"n":1,"repository":{"full_name":"a/b"},"ref":"refs/heads/main"}`, `{"n":2}`, `{"n":3}`}
	for i, b := range bodies {
		if code := push(t, in, string(rune('a'+i)), b); code != http.StatusAccepted {
			t.Fatalf("code %d", code)
		}
	}
	eventually(t, "Ziel als aus erkannt", statusContains(t, in, `"target_down":true`))

	// Neustart, während das Ziel noch aus ist
	in.stop()
	in = start(t, db, url)
	eventually(t, "noch drei offen", statusContains(t, in, `"pending":3`))

	tg := &target{code: 202}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skip("Port wieder belegt:", err)
	}
	srv := &httptest.Server{Listener: l, Config: &http.Server{Handler: tg}}
	srv.Start()
	defer srv.Close()

	eventually(t, "alle zugestellt", statusContains(t, in, `"done":3`))
	got := tg.delivered()
	if strings.Join(got, "") != strings.Join(bodies, "") {
		t.Fatalf("Reihenfolge oder Body verändert: %v", got)
	}
	if tg.header.Get("X-Hub-Signature-256") != sign(bodies[2]) || tg.host != "tekton-hooks.example" || tg.path != "/" {
		t.Fatalf("Weiterleitung falsch: host=%s path=%s header=%v", tg.host, tg.path, tg.header)
	}
	if tg.header.Get("Authorization") != "" {
		t.Fatal("fremder Header weitergereicht")
	}
}

func TestIngestRejects(t *testing.T) {
	url, _ := deadURL(t)
	in := start(t, filepath.Join(t.TempDir(), "q.db"), url)
	for name, c := range map[string]struct {
		body, sig, event string
		want             int
	}{
		"ohne Signatur":    {`{}`, "", "push", 401},
		"falsche Signatur": {`{}`, "sha256=00", "push", 401},
		"fremder Body":     {`{"x":1}`, sign(`{}`), "push", 401},
		"zu groß":          {strings.Repeat("x", 2000), "", "push", 413},
		"ping ohne Ablage": {`{}`, sign(`{}`), "ping", 200},
	} {
		code, _ := do(t, "POST", in.hooks+"/", c.body, map[string]string{"X-Hub-Signature-256": c.sig, "X-GitHub-Event": c.event})
		if code != c.want {
			t.Errorf("%s: %d statt %d", name, code, c.want)
		}
	}
	if !statusContains(t, in, `"pending":0`)() {
		t.Error("abgelehnte Hooks dürfen nicht gespeichert werden")
	}
	// Die Oberfläche darf auf dem öffentlichen Port nicht existieren.
	for _, p := range []string{"/", "/status", "/ws", "/hooks/1"} {
		if code, _ := do(t, "GET", in.hooks+p, "", nil); code != 404 {
			t.Errorf("öffentlicher Port liefert %s: %d", p, code)
		}
	}
	if code, _ := do(t, "GET", in.hooks+"/healthz", "", nil); code != 200 {
		t.Errorf("healthz %d", code)
	}
}

func TestServerErrorIsRetriedAndClientErrorIsDropped(t *testing.T) {
	tg := &target{code: 503}
	srv := httptest.NewServer(tg)
	defer srv.Close()
	in := start(t, filepath.Join(t.TempDir(), "q.db"), srv.URL)

	push(t, in, "a", `{"n":1}`)
	time.Sleep(50 * time.Millisecond)
	if !statusContains(t, in, `"pending":1`)() {
		t.Fatal("503 muss wiederholt werden")
	}
	tg.setCode(202)
	eventually(t, "nach 503 zugestellt", statusContains(t, in, `"done":1`))

	tg.setCode(401)
	push(t, in, "b", `{"n":2}`)
	eventually(t, "401 verworfen", statusContains(t, in, `"dead":1`))
}

func TestUIRedeliverDiscardAndLiveUpdate(t *testing.T) {
	tg := &target{code: 202}
	srv := httptest.NewServer(tg)
	defer srv.Close()
	in := start(t, filepath.Join(t.TempDir(), "q.db"), srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, in.ui+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	waitFor := func(want string) {
		t.Helper()
		for {
			_, msg, err := ws.Read(ctx)
			if err != nil {
				t.Fatalf("warte auf %q: %v", want, err)
			}
			if strings.Contains(string(msg), want) {
				return
			}
		}
	}
	waitFor("Noch nichts zugestellt")

	body := `{"repository":{"full_name":"SamTV12345/<script>"},"ref":"refs/heads/main"}`
	push(t, in, "a", body)
	waitFor("SamTV12345/&lt;script&gt;") // live angekommen und escaped
	eventually(t, "zugestellt", statusContains(t, in, `"done":1`))

	if code, _ := do(t, "POST", in.ui+"/hooks/1/redeliver", "", nil); code != http.StatusSeeOther {
		t.Fatalf("redeliver: %d", code)
	}
	eventually(t, "zweimal zugestellt", func() bool { return len(tg.delivered()) == 2 })
	waitFor("von #1")
	if got := tg.delivered(); got[0] != got[1] {
		t.Fatalf("Body verändert: %v", got)
	}

	if code, page := do(t, "GET", in.ui+"/hooks/1", "", nil); code != 200 || !strings.Contains(page, "Erneut zustellen") {
		t.Fatalf("Detailseite: %d", code)
	}
	if code, _ := do(t, "GET", in.ui+"/hooks/99", "", nil); code != 404 {
		t.Fatalf("unbekannter Hook: %d", code)
	}

	tg.setCode(503)
	push(t, in, "b", `{"n":2}`)
	eventually(t, "offen", statusContains(t, in, `"pending":1`))
	if code, _ := do(t, "POST", in.ui+"/hooks/3/discard", "", nil); code != http.StatusSeeOther {
		t.Fatalf("discard: %d", code)
	}
	eventually(t, "verworfen", statusContains(t, in, `"dead":1`))
}

func TestUIProtection(t *testing.T) {
	url, _ := deadURL(t)
	in := start(t, filepath.Join(t.TempDir(), "q.db"), url)
	push(t, in, "a", `{}`)

	if code, _ := do(t, "GET", in.ui+"/", "", map[string]string{"Host": "boese.example"}); code != http.StatusMisdirectedRequest {
		t.Errorf("fremder Host: %d", code)
	}
	for _, p := range []string{"/hooks/1/discard", "/hooks/1/redeliver", "/retry-now"} {
		code, _ := do(t, "POST", in.ui+p, "", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "http://boese.example"})
		if code != http.StatusForbidden {
			t.Errorf("cross-site %s: %d", p, code)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if ws, _, err := websocket.Dial(ctx, in.ui+"/ws", &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {"http://boese.example"}}}); err == nil {
		ws.CloseNow()
		t.Error("WebSocket von fremder Seite angenommen")
	}
	if !statusContains(t, in, `"pending":1`)() {
		t.Error("Hook wurde trotz Schutz verändert")
	}
}
