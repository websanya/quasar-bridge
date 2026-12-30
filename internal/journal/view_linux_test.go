package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLogPageAcrossAppendRotationAndTruncation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge")
	var s strings.Builder
	for i := 1; i <= 185; i++ {
		fmt.Fprintf(&s, "{\"count\":%d}\n", i)
	}
	if err := os.WriteFile(path, []byte(s.String()), 0600); err != nil {
		t.Fatal(err)
	}
	src := source{path, 1}
	key := []byte("test")
	p, err := readPage(src, query{"bridge", ""}, key)
	if err != nil || len(p.Rows) != 100 || p.Rows[0]["count"] != float64(185) || p.Next == "" {
		t.Fatal(err, len(p.Rows))
	}
	cursor := p.Next
	if err = os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("{\"count\":186}\n{\"cou"), 0600); err != nil {
		t.Fatal(err)
	}
	rest, err := readPage(src, query{"bridge", cursor}, key)
	if err != nil || len(rest.Rows) != 85 || rest.Rows[0]["count"] != float64(85) || rest.Next != "" {
		t.Fatal(err)
	}
	top, err := readPage(src, query{"bridge", ""}, key)
	if err != nil || len(top.Rows) != 1 || top.Next == "" {
		t.Fatal(err)
	}
	if _, err = readPage(src, query{"hardware", cursor}, key); !errors.Is(err, expired) {
		t.Fatal(err)
	}
	if err = os.Truncate(path+".1", 0); err != nil {
		t.Fatal(err)
	}
	if _, err = readPage(src, query{"bridge", cursor}, key); !errors.Is(err, expired) {
		t.Fatal(err)
	}
}
func TestLogProjectionAndBoundaries(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conversation")
	w := new(Writer)
	h := w.handler(map[string]source{"conversation": {path, 2}})
	check := func(body string, status int) string {
		t.Helper()
		out := httptest.NewRecorder()
		h.ServeHTTP(out, httptest.NewRequest("POST", "/v1/logs", strings.NewReader(body)))
		if out.Code != status {
			t.Fatal(out.Code, status)
		}
		return out.Body.String()
	}
	body := "{\"source\":\"conversation\"}"
	check(body, 404)
	check("{\"source\":\"../config\"}", 400)
	check("{\"source\":\"conversation\",\"path\":\"x\"}", 400)
	c := DefaultConfig()
	c.Enabled = true
	c.Path = path
	if err := w.Configure(c); err != nil {
		t.Fatal(err)
	}
	w.Record(Event{Event: "request", Text: "привет"})
	w.Record(Event{Event: "response", Speech: "пароль hidden", Text: "Bearer hidden", Route: "llm", ElapsedMS: 12})
	raw := check(body, 200)
	if strings.Contains(raw, "hidden") || !strings.Contains(raw, "привет") || !strings.Contains(raw, "elapsed_ms") {
		t.Fatal("projection")
	}
	w.Close()
	if err := os.Symlink(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	if _, err := readPage(source{path, 1}, query{"conversation", ""}, nil); !errors.Is(err, ErrUnsafe) {
		t.Fatal(err)
	}
	for _, item := range []struct{ source, line string }{
		{"hardware", "{\"fields\":{\"message\":\"ok\",\"bearer\":\"hidden\"}}"},
		{"bridge", "{\"msg\":\"fail\",\"token\":\"hidden\",\"error\":\"https://site?private=hidden\"}"},
		{"alice", "[1:1] [2026-01-01 01:02:03.123] [sdk] [info] [alice.cpp:11] onAliceStateChanged: IDLE token=hidden"},
		{"bridge", "raw hidden"},
	} {
		r, _ := json.Marshal(project(item.source, []byte(item.line)))
		if strings.Contains(string(r), "hidden") {
			t.Fatal("secret leak")
		}
	}
}
func TestLargeLinesCanPageToBeginning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	lines := "{\"event\":\"oldest\"}\n" + strings.Repeat("x", window*2) + "\n{\"event\":\"latest\"}\n"
	if err := os.WriteFile(path, []byte(lines), 0600); err != nil {
		t.Fatal(err)
	}
	var cur string
	for i := 0; i < 6; i++ {
		p, err := readPage(source{path, 0}, query{"bridge", cur}, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range p.Rows {
			if row["event"] == "oldest" {
				return
			}
		}
		if p.Next == "" || p.Next == cur {
			t.Fatal("stuck")
		}
		cur = p.Next
	}
	t.Fatal("missing history")
}

func TestDeepHistoryAndCredentialLabels(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conversation")
	w := new(Writer)
	c := DefaultConfig()
	c.Enabled = true
	c.Path = path
	c.MaxBackups = 20
	if err := w.Configure(c); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := os.WriteFile(path+".20", []byte("{\"text\":\"oldest\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	out := httptest.NewRecorder()
	w.handler(map[string]source{"conversation": {path, 2}}).ServeHTTP(out, httptest.NewRequest("POST", "/v1/logs", strings.NewReader("{\"source\":\"conversation\"}")))
	if !strings.Contains(out.Body.String(), "oldest") {
		t.Fatal("missing last backup")
	}
	for _, line := range []string{
		"{\"msg\":\"access_token=hidden\",\"name\":\"api_key=hidden\"}",
		"{\"error\":\"private hidden\",\"message\":\"unexpected hidden\"}",
	} {
		out, _ := json.Marshal(project("bridge", []byte(line)))
		if strings.Contains(string(out), "hidden") {
			t.Fatal("untrusted data")
		}
	}
}
