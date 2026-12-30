package bridge

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

func TestLocalThanksAfterModel(t *testing.T) {
	ctx := dialogue.WithSpeaker(t.Context(), "one")
	calls := 0
	e := &Engine{PreferLLM: true, LLM: completionFunc(func(_ context.Context, m []llm.Message, _ bool) (string, error) {
		calls++
		for _, msg := range m {
			if msg.Role == "user" && localThanks(msg.Content) {
				t.Fatal("gratitude sent to model")
			}
		}
		return "Двадцать один.", nil
	})}
	if r, err := e.Resolve(ctx, "Сколько будет четырнадцать плюс семь"); err != nil || r.Route != "llm" {
		t.Fatal(r, err)
	}
	for _, s := range []string{"Спасибо", "Яндекс, спасибо большое!", "БОЛЬШОЕ СПАСИБО.", "Спасибо, Алиса", "благодарю"} {
		turn := reply.WithPolicy(ctx)
		r, err := e.Resolve(turn, s)
		if err != nil || r.Route != "local" || r.Answer != "Пожалуйста!" || reply.ListeningAllowed(turn) {
			t.Fatal(s, r, err)
		}
	}
	if calls != 1 || len(e.dialogue().View(ctx).Messages) != 2 {
		t.Fatal("lost prior model answer", calls)
	}
	for _, s := range []string{"нет спасибо", "скажи спасибо", "что значит спасибо", "«спасибо»", "спасибо, а сколько сейчас времени", "спасибо включи музыку"} {
		if localThanks(s) {
			t.Fatal(s)
		}
	}
}

func TestLocalThanksRequiresDelivery(t *testing.T) {
	e := &Engine{PreferLLM: true}
	ctx := dialogue.WithSpeaker(context.WithValue(t.Context(), nativeTurnKey{}, true), "one")
	if e.Decide(ctx, "Спасибо").Route != "yandex" {
		t.Fatal("no prior answer")
	}
	prior, _, ticket := e.dialogue().Start(ctx)
	if !e.dialogue().Commit(prior, ticket, "Вопрос", "Ответ", false) {
		t.Fatal("commit")
	}
	e.RecordDelivered(prior, "Вопрос", "От", false, false)
	if e.Decide(ctx, "Спасибо").Route != "yandex" {
		t.Fatal("partial answer")
	}
	prior, _, ticket = e.dialogue().Start(ctx)
	if !e.dialogue().Commit(prior, ticket, "Вопрос", "Ответ", false) {
		t.Fatal("commit")
	}
	e.RecordDelivered(prior, "Вопрос", "Ответ", true, false)
	if e.Decide(dialogue.WithSpeaker(ctx, "two"), "Спасибо").Route != "yandex" {
		t.Fatal("different speaker")
	}
	e.EmptyInput(e.Prepare(ctx))
	thanks := e.Prepare(ctx)
	d := e.Decide(thanks, "Спасибо")
	if d.Route != "local" {
		t.Fatal("silence lost delivered answer")
	}
	r, err := e.ResolveDecision(thanks, "Спасибо", d)
	if err != nil || r.Answer != "Пожалуйста!" {
		t.Fatal(err)
	}
	e.RecordDelivered(thanks, "Спасибо", r.Answer, true, true)
	_, _, next := e.dialogue().Start(ctx)
	if prev, ok := e.dialogue().Replay(ctx, next); !ok || prev.Question != "Вопрос" || prev.PreviousAnswer != "Ответ" {
		t.Fatal("replaced replay")
	}
	if _, err := e.ResolveDecision(thanks, "Спасибо", d); err != context.Canceled {
		t.Fatal("stale courtesy reply")
	}
}

func TestLocalThanksOnBothTransports(t *testing.T) {
	for _, plum := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		n, _, up, down := newCloudGateSession(t, "llm")
		n.ShouldListen = true
		n.ProgressAfter = time.Millisecond
		e := &Engine{PreferLLM: true}
		n.resolver = e
		scope := dialogue.WithSpeaker(ctx, "connection:"+n.connectionScope)
		past, _, ticket := e.dialogue().Start(scope)
		if !e.dialogue().Commit(past, ticket, "Вопрос", "Ответ", false) {
			t.Fatal("commit")
		}
		e.RecordDelivered(past, "Вопрос", "Ответ", true, false)
		if plum {
			n.EnablePlumSpeech()
			if err := n.Client(ctx, websocket.MessageBinary, cloudGateInput("q", "Спасибо")); err != nil {
				t.Fatal(err)
			}
			for {
				v := wire.Decode(nextCloudGate(t, down), wire.ServerToClient).Server.GetEvent().GetAliceResponse().GetVoiceResponse()
				if v != nil {
					if v.GetShouldListen() || v.GetOutputSpeech().GetText() != "Пожалуйста!" {
						t.Fatal("unexpected AAPI answer")
					}
					break
				}
			}
			for {
				g := wire.Decode(nextCloudGate(t, up), wire.ClientToServer).Client.GetEvent().GetTtsGenerate()
				if g != nil {
					if g.GetText() != "Пожалуйста!" {
						t.Fatal("unexpected model voice")
					}
					break
				}
			}
		} else {
			if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame("q")); err != nil {
				t.Fatal(err)
			}
			if err := n.Server(ctx, websocket.MessageText, vinsDirective("ASR", "Result", "asr", "q", 0, map[string]any{"endOfUtt": true, "responseCode": "OK", "recognition": []any{map[string]any{"normalized": "Спасибо"}}})); err != nil {
				t.Fatal(err)
			}
			v := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")["directive"].(map[string]any)["payload"].(map[string]any)["voice_response"].(map[string]any)
			gen := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")["event"].(map[string]any)["payload"].(map[string]any)
			if v["should_listen"] != false || gen["text"] != "Пожалуйста!" {
				t.Fatal("unexpected VINS answer")
			}
		}
		cancel()
	}
}

func TestNightlightPolite(t *testing.T) {
	for in, want := range map[string]string{
		"Включи пожалуйста теплый ночник":            "включи ночник",
		"Алиса, включи, пожалуйста, тёплый ночник!":  "включи ночник",
		"Яндекс, ночник пожалуйста выключи":          "выключи ночник",
		"Включи теплый ночник пожалуйста на 5 минут": "включи ночник на 5 минут",
		"Не включай, пожалуйста, ночник":             "", "Что такое ночник": "", "Включи ночник и музыку": "", "включи ночник в зале": "", "включи ночник на 0 минут": "", "«Включи ночник»": "", "Что если сказать включи ночник": "",
	} {
		if got := nightlightCommand(in); got != want {
			t.Errorf("%q => %q", in, got)
		}
	}
	resetExternalMediaState(t)
	t.Cleanup(func() { resetExternalMediaState(t) })
	rec := new(recordedExternalMedia)
	srv := httptest.NewServer(rec.serve(func(r externalMediaRequest) externalMediaResponse {
		if r.Text != "включи ночник" {
			t.Error("wrong target", r.Text)
		}
		return externalMediaResponse{Handled: true, Speech: "Включаю ночник."}
	}))
	defer srv.Close()
	t.Setenv("QUASAR_EXTERNAL_MEDIA_ENDPOINTS", "")
	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TRIGGERS", "ночник")
	e := &Engine{PreferLLM: true}
	ctx := reply.WithPolicy(t.Context())
	text := "Включи пожалуйста теплый ночник"
	d := e.Decide(ctx, text)
	if _, r, n := rec.snapshot(); n != 1 || !r.DryRun || d.Route != "external_media" || d.Source != "nightlight" {
		t.Fatal(d, n)
	}
	a, err := e.ResolveDecision(ctx, text, d)
	if _, r, n := rec.snapshot(); n != 2 || r.DryRun || err != nil || a.Answer != "Включаю ночник." || reply.ListeningAllowed(ctx) {
		t.Fatal(a, err, n)
	}
	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", "")
	a, err = e.Resolve(t.Context(), text)
	if err != nil || a.Route != "local" || !strings.HasPrefix(a.Answer, "Не удалось") {
		t.Fatal(a, err)
	}
}
func TestNoSpeechNotPlayerFailure(t *testing.T) {
	for raw, want := range map[string]string{
		`"error":"NoSpeechDetectedError"`:                                    "no_speech",
		`"error":"ErrorNoSpeechDetected"`:                                    "no_speech",
		`"error":"ErrorNoSpeechDetected","timestamps":{"onPlayerBegin":"7"}`: "error",
		`"error":"NoSpeechDetectedError","cancelled":true`:                   "canceled",
		`"error":"audio error"`:                                              "error",
		`"error":"no speech timeout"`:                                        "error",
	} {
		s := wire.Decode(statFrame(`{"refMessageId":"one",`+raw+`}`), wire.ClientToServer).Client.GetEvent().GetRequestStat()
		if got := playbackReport(s); got.Playback != want || want == "no_speech" && got.ErrorClass != "none" {
			t.Fatal(raw, got)
		}
	}
}
