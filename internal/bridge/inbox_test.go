package bridge

import (
	"context"
	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/inbox"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestVoiceInbox(t *testing.T) {
	b, err := inbox.Open(t.Context(), filepath.Join(t.TempDir(), "box"), func(ctx context.Context, q string) (string, error) { <-ctx.Done(); return "", ctx.Err() }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	v := &VoiceInbox{Box: b}
	e := &Engine{PreferLLM: true, Inbox: v}
	ctx := context.WithValue(dialogue.WithSpeaker(t.Context(), "test"), inboxVoiceKey{}, true)
	if v.matches("что нового") || v.matches("что нового в спорте") || v.matches("поставь таймер на 5 минут") {
		t.Fatal("normal command stolen")
	}
	for _, msg := range []string{"first", "second"} {
		if _, err := b.Do(ctx, inbox.Request{Action: "notify", Text: msg}); err != nil {
			t.Fatal(err)
		}
	}
	if e.Decide(t.Context(), "прочитай уведомления").Route == "inbox" {
		t.Fatal("non-voice inbox read")
	}
	for _, tc := range [][2]string{{"Алиса, что нового?", "second"}, {"повтори уведомление", "second"}, {"еще уведомления", "first"}, {"отметь как прочитанное", "прочитанное"}, {"что нового", "second"}, {"найди в фоне мой пароль", "без личных"}, {"поищи в фоне афишу кино", "Поищу"}, {"отмени фоновую задачу", "отменен"}} {
		r, err := e.Resolve(ctx, tc[0])
		if err != nil || r.Route != "inbox" || !strings.Contains(r.Answer, tc[1]) {
			t.Fatalf("%q: %v %v", tc[0], r, err)
		}
	}
	if len(b.List().Items) != 3 || strings.ContainsAny(plainNotice("<speaker> [[test]]"), "<>[]") {
		t.Fatal("bad input filter")
	}
}

func TestInboxVoiceScope(t *testing.T) {
	b, err := inbox.Open(t.Context(), filepath.Join(t.TempDir(), "box"), func(context.Context, string) (string, error) { return "answer", nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	v := &VoiceInbox{Box: b}
	_, err = b.Do(t.Context(), inbox.Request{Action: "notify", Text: "private"})
	if err != nil {
		t.Fatal(err)
	}
	if got := v.handle(t.Context(), "прочитай результаты поиска"); strings.Contains(got, "private") {
		t.Fatal("wrong kind")
	}
	if got := v.handle(t.Context(), "следующее уведомление"); strings.Contains(got, "private") {
		t.Fatal("unscoped read")
	}
	if got := v.handle(t.Context(), "прочитай сообщения"); !strings.Contains(got, "private") {
		t.Fatal("missing message")
	}
	v.seen = time.Time{}
	if got := v.handle(t.Context(), "повтори уведомление"); strings.Contains(got, "private") {
		t.Fatal("expired session")
	}
}
