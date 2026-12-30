package inbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openBox(t *testing.T, dir string, search func(context.Context, string) (string, error), hint func(context.Context, bool)) *Box {
	t.Helper()
	if search == nil {
		search = func(context.Context, string) (string, error) { return "answer", nil }
	}
	b, err := Open(t.Context(), dir, search, hint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b
}
func waitState(t *testing.T, b *Box, state string) Item {
	t.Helper()
	for range 300 {
		if items := b.List().Items; len(items) > 0 && items[0].State == state {
			return items[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("missing state", state)
	return Item{}
}
func TestSearchReadAndRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	hints := make(chan bool, 3)
	b := openBox(t, dir, nil, func(_ context.Context, on bool) { hints <- on })
	r := Request{Action: "search", Text: "news", ID: strings.Repeat("a", 32)}
	for range 2 {
		if _, err := b.Do(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	it := waitState(t, b, "ready")
	if it.Read || it.Text != "news" || it.Result != "answer" || len(hints) != 1 || len(b.List().Items) != 1 {
		t.Fatal("lost result or duplicate signal")
	}
	if _, err := b.Do(t.Context(), Request{Action: "ack", ID: r.ID}); err != nil {
		t.Fatal(err)
	}
	if len(hints) != 2 || !<-hints || <-hints || b.Pending() {
		t.Fatal("expected hint then clear")
	}
	b.Close()
	b = openBox(t, dir, nil, func(context.Context, bool) { t.Error("restart blink") })
	if !b.List().Items[0].Read {
		t.Fatal("ack not durable")
	}
}
func TestCancelDeleteAndRestart(t *testing.T) {
	for _, action := range []string{"cancel", "delete", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "private")
			done := make(chan struct{})
			b := openBox(t, dir, func(ctx context.Context, _ string) (string, error) { <-ctx.Done(); close(done); return "late", nil }, func(context.Context, bool) { t.Error("unexpected blink") })
			_, _ = b.Do(t.Context(), Request{Action: "search", Text: "q"})
			it := waitState(t, b, "running")
			if action != "shutdown" {
				if _, err := b.Do(t.Context(), Request{Action: action, ID: it.ID}); err != nil {
					t.Fatal(err)
				}
			}
			b.Close()
			<-done
			b = openBox(t, dir, func(context.Context, string) (string, error) { t.Error("replayed"); return "", nil }, nil)
			v := b.List().Items
			if action == "delete" {
				if len(v) != 0 {
					t.Fatal("resurrected")
				}
				return
			}
			if len(v) != 1 || v[0].Result != "" || action == "shutdown" && v[0].State != "failed" || action == "cancel" && v[0].State != "canceled" {
				t.Fatal("wrong state")
			}
		})
	}
}
func TestStorageLimits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "box")
	b := openBox(t, dir, nil, nil)
	r := Request{Action: "notify", Text: "notice"}
	for range maxItems {
		if _, err := b.Do(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Do(t.Context(), r); !errors.Is(err, ErrFull) {
		t.Fatal("overwritten unread")
	}
	id := b.List().Items[0].ID
	if _, err := b.Do(t.Context(), Request{Action: "ack", ID: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Do(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, "inbox.json"))
	if err != nil || fi.Mode().Perm() != 0600 {
		t.Fatal("mode")
	}
	if err = os.Rename(dir, dir+".old"); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Do(t.Context(), Request{Action: "delete", ID: b.List().Items[0].ID}); err == nil || len(b.List().Items) != maxItems {
		t.Fatal("write failure changed state")
	}
}
func TestPrivateAPI(t *testing.T) {
	b := openBox(t, filepath.Join(t.TempDir(), "box"), nil, nil)
	c := Config{Peer: "192.0.2.1", Bearer: strings.Repeat("x", 44)}
	h := b.Handler(c, "dev", func(r Request) bool { return r.Action != "search" }, nil)
	for _, tc := range []struct {
		addr, token, body string
		status            int
	}{
		{"192.0.2.1:20", "", "{}", 403}, {"192.0.2.3:20", c.Bearer, "{}", 403},
		{"192.0.2.1:20", c.Bearer, `{"action":"list"}`, 200}, {"192.0.2.1:20", c.Bearer, `{"action":"search","text":"skip"}`, 400},
		{"192.0.2.1:20", c.Bearer, `{"action":"notify","text":"test"}{}`, 400},
	} {
		r := httptest.NewRequest("POST", "/v1/inbox", strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.token)
		r.Header.Set("Content-Type", "application/json")
		r.RemoteAddr = tc.addr
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Error(w.Code, tc.status)
		}
	}
}

func TestLogAccessUsesInboxGate(t *testing.T) {
	b := openBox(t, filepath.Join(t.TempDir(), "box"), nil, nil)
	cfg := Config{Peer: "192.0.2.1", Bearer: strings.Repeat("x", 44)}
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	h := b.Handler(cfg, "dev", nil, ok, ok)
	for _, tc := range []struct {
		addr, token, path string
		want              int
	}{
		{cfg.Peer, cfg.Bearer, "/v1/preferences", 204}, {cfg.Peer, "", "/v1/preferences", 403},
		{"192.0.2.2", cfg.Bearer, "/v1/preferences", 403}, {cfg.Peer, cfg.Bearer, "/v1/preferences?debug", 400},
		{cfg.Peer, cfg.Bearer, "/v1/logs", 204}, {cfg.Peer, "", "/v1/logs", 403},
		{"192.0.2.2", cfg.Bearer, "/v1/logs", 403}, {cfg.Peer, cfg.Bearer, "/v1/logs?raw", 400},
	} {
		r := httptest.NewRequest("POST", tc.path, nil)
		r.RemoteAddr = tc.addr + ":20"
		r.Header.Set("Authorization", "Bearer "+tc.token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal(w.Code)
		}
	}
}

func TestLookupFailureIsIsolated(t *testing.T) {
	b := openBox(t, filepath.Join(t.TempDir(), "box"), func(context.Context, string) (string, error) { panic("provider failed") }, nil)
	if _, err := b.Do(t.Context(), Request{Action: "search", Text: "question"}); err != nil {
		t.Fatal(err)
	}
	waitState(t, b, "failed")
	if _, err := b.Do(t.Context(), Request{Action: "notify", Text: "note"}); err != nil {
		t.Fatal(err)
	}
}

func TestInaccessibleInterfaceNeverFallsBack(t *testing.T) {
	ln, err := listen(t.Context(), Config{Listen: "127.0.0.1:0", Interface: "inbox-missing"})
	if err == nil {
		ln.Close()
		t.Fatal("listener escaped interface")
	}
}
