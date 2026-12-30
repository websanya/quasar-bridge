package bridge

import (
	"context"
	"encoding/json/v2"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStationPreferences(t *testing.T) {
	dir := t.TempDir()
	pref, err := OpenPreferences(dir, true, "plum")
	if err != nil {
		t.Fatal(err)
	}
	e := &Engine{PreferLLM: true, Preferences: pref}
	ask := func(payload string, code int) VoicePreferences {
		w := httptest.NewRecorder()
		pref.ServeHTTP(w, httptest.NewRequest("POST", "/v1/preferences", strings.NewReader(payload)))
		if w.Code != code {
			t.Fatal(w.Code, code)
		}
		var v VoicePreferences
		if code == 200 && json.Unmarshal(w.Body.Bytes(), &v) != nil {
			t.Fatal("decode")
		}
		return v
	}
	old := e.Prepare(reply.WithPolicy(t.Context()))
	v := ask(`{"action":"preferences"}`, 200)
	ask(`{"action":"preferences","extra":""}`, 400)
	ask(`{"action":"set_preferences","listen":"true","detail":"short","routing":"llm","revision":null}`, 400)
	body := `{"action":"set_preferences","listen":"false","detail":"short","routing":"yandex","revision":"` + v.Revision + `"}`
	got := ask(body, 200)
	ask(body, 409)
	if got == v || got.Revision == v.Revision || got.Detail != "short" {
		t.Fatal(got)
	}
	again, err := OpenPreferences(dir, true, "plum")
	if err != nil || again.currentFor(t.Context()) != got {
		t.Fatal(err)
	}
	if !reply.ListeningAllowed(old) || e.Preferences.currentFor(old) != v {
		t.Fatal("mid-turn mutation")
	}
	now := e.Prepare(reply.WithPolicy(t.Context()))
	if reply.ListeningAllowed(now) || e.Decide(now, "Сколько будет восемь плюс два").Route != "yandex" {
		t.Fatal("not applied")
	}
	got.Routing = "llm"
	if _, code := pref.save(got); code != 200 {
		t.Fatal(code)
	}
	for _, q := range []string{"Стоп", "Поставь таймер на пять минут"} {
		if e.Decide(t.Context(), q).Route != "yandex" {
			t.Error(q)
		}
	}
	if e.Decide(t.Context(), "пока").Route != "local" {
		t.Fatal("farewell overridden")
	}
	if err := os.WriteFile(filepath.Join(dir, "preferences.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPreferences(dir, true, "plum"); err == nil {
		t.Fatal("incomplete preferences")
	}
}
func TestStationAudio(t *testing.T) {
	a := newStationAudio("plum")
	n := 0
	line := "; type=INTEGER,access=rw---R--,values=2,min=0,max=200,step=0\n  : values="
	a.run = func(ctx context.Context, bin string, args ...string) (string, error) {
		n++
		if bin != "amixer" {
			t.Fatal(bin)
		}
		if n == 2 {
			if strings.Join(args, " ") != "-q -c 0 cset name=Master Playback Volume 80,80" {
				t.Fatal(args)
			}
			return "", nil
		}
		if n == 1 {
			return line + "40,40\n", nil
		}
		return line + "80,80\n", nil
	}
	for _, s := range []string{"-1", "101", "42.0", "9; id", "", "01"} {
		if _, code := a.handle(t.Context(), map[string]string{"action": "set_volume", "volume": s}); code != 400 || n != 0 {
			t.Fatal(s)
		}
	}
	out, code := a.handle(t.Context(), map[string]string{"action": "set_volume", "volume": "40"})
	if code != 200 || n != 3 || out.Volume == nil || *out.Volume != 40 {
		t.Fatal(code, n, out)
	}
	if _, ok := levelFrom(line + "100,300"); ok {
		t.Fatal("different channels")
	}
	if _, code := a.handle(t.Context(), map[string]string{"action": "set_volume", "volume": "10"}); code == 200 {
		t.Fatal("unconfirmed change")
	}
	a.headphones = strings.Join([]string{"AA", "BB", "CC", "DD", "EE", "FF"}, ":")
	connected := "no"
	a.run = func(ctx context.Context, bin string, args ...string) (string, error) {
		if bin == "amixer" {
			return line + "40,40", nil
		}
		if bin != "bluetoothctl" || args[1] != a.headphones {
			t.Fatal(bin, args)
		}
		if args[0] == "connect" {
			connected = "yes"
		}
		return "Paired: yes\nConnected: " + connected, nil
	}
	if state, code := a.handle(t.Context(), map[string]string{"action": "set_output", "output": "bluetooth"}); code != 200 || state.Output != "bluetooth" {
		t.Fatal(code, state)
	}
}
