package bridge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/sound"
)

func TestHistoryMediaDirective(t *testing.T) {
	w := new(journal.Writer)
	defer w.Close()
	cfg := journal.DefaultConfig()
	cfg.Enabled = true
	cfg.Path = filepath.Join(t.TempDir(), "history")
	if err := w.Configure(cfg); err != nil {
		t.Fatal(err)
	}
	c := newConversation(w)
	c.turns["example"] = turn{start: time.Now(), route: "external_media"}
	for _, title := range []string{"Песня & группа", "https://example.org/hide", "Bearer value", "token: private"} {
		d, err := makeSoundDirective(sound.Request{URL: "https://example.org/song.mp3", Title: title, StreamID: "private-stream"})
		if err != nil {
			t.Fatal(err)
		}
		c.recordMedia("example", []*soundDirective{d})
	}
	data, err := os.ReadFile(cfg.Path)
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	if strings.Count(s, `"event":"media"`) != 4 || strings.Count(s, `"text":`) != 1 || !strings.Contains(s, "Песня") || !strings.Contains(s, journalID("private-stream")) || strings.Contains(s, "private") || strings.Contains(s, "example.org") || strings.Contains(s, "Bearer") {
		t.Fatal("incorrect metadata")
	}
}

func TestHistoryVinsMusicDelivery(t *testing.T) {
	w := new(journal.Writer)
	defer w.Close()
	cfg := journal.DefaultConfig()
	cfg.Enabled = true
	cfg.Path = filepath.Join(t.TempDir(), "history")
	if err := w.Configure(cfg); err != nil {
		t.Fatal(err)
	}
	c := newConversation(w)
	c.turns["r-1"] = turn{start: time.Now(), route: "external_media"}
	data := []byte(`{"directive":{"header":{"namespace":"Vins","name":"VinsResponse","messageId":"v-1","refMessageId":"r-1"},"payload":{"header":{"request_id":"r-1"},"response":{"directives":[{"type":"client_action","name":"audio_play","payload":{"stream":{"id":"private-id","url":"https://example.org/hide.mp3"},"metadata":{"title":"AC/DC"}}}]}}}}`)
	c.server(data, false)
	c.server(data, true)
	raw, err := os.ReadFile(cfg.Path)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if strings.Count(s, `"event":"media"`) != 1 || !strings.Contains(s, "AC/DC") || !strings.Contains(s, journalID("private-id")) || strings.Contains(s, "private-id") || strings.Contains(s, "example.org") {
		t.Fatal("missing or unsafe VINS metadata")
	}
}
