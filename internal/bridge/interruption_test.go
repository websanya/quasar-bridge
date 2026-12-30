package bridge

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
)

func TestTimerServiceKeepsNativeRefusal(t *testing.T) {
	n, _, _, down := newCloudGateSession(t, "yandex")
	n.resolver = &Engine{PreferLLM: true, LLM: completionFunc(func(context.Context, []llm.Message, bool) (string, error) {
		t.Error("timer refusal sent to model")
		return "", nil
	})}
	if err := n.Client(t.Context(), websocket.MessageBinary, cloudGateInput("timer", "Проверила таймер")); err != nil {
		t.Fatal(err)
	}
	n.wg.Wait()
	const answer = "Я не могу ответить на этот вопрос."
	frame := wire.Decode(cloudGateResponse("timer"), wire.ServerToClient)
	r := frame.Server.GetEvent().GetAliceResponse()
	r.Response.Directives = r.Response.Directives[1:]
	r.VoiceResponse = &response.TAliceResponseProto_TVoiceResponse{OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new(answer)}}
	b, err := frame.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	sendCloudGate(t, n, b)
	got := wire.Decode(nextCloudGate(t, down), wire.ServerToClient).Server.GetEvent().GetAliceResponse()
	if got.GetVoiceResponse().GetOutputSpeech().GetText() != answer {
		t.Fatal("lost native answer")
	}
}

func TestTimerServiceBeforeClassifier(t *testing.T) {
	for _, text := range []string{"Отмени таймер и поставь таймер на пять минут", "Поставь таймер и включи свет на десять минут"} {
		if d, _ := voiceIntent(text); d.Route != "clarify" {
			t.Errorf("%q => %+v", text, d)
		}
	}
	e := &Engine{PreferLLM: true, LLM: completionFunc(func(context.Context, []llm.Message, bool) (string, error) {
		t.Fatal("timer sent to remote model")
		return "", nil
	})}
	for text, want := range map[string]string{
		"Таймер на кухне сломался": "llm", "Таймер на телефоне показывает ошибку": "llm",
		"Поставь таймер на 5 минут и расскажи про Марс": "clarify",
		"Таймер на час": "yandex", "Поставь таймер на две минуты и тридцать секунд": "yandex", "Таймер на полчаса": "yandex",
	} {
		if d := e.Decide(t.Context(), text); d.Route != want || want == "yandex" && d.Source != "native_timer" {
			t.Errorf("%q => %+v", text, d)
		}
	}
	for _, text := range []string{"Проверила таймер", "Алиса, ты проверила таймер?", "Проверь таймер", "Сколько на таймере", "А что с таймером?", "Проверь, сколько осталось на таймере", "Какие у меня есть таймеры", "Сколько осталось на таймере?", "Через сколько сработает таймер", "Сколько времени осталось на таймере", "Таймер работает?", "Поставь таймер на 10 минут", "Приостанови таймер", "Возобнови таймер", "Останови таймер", "Отмени все таймеры", "Таймер на пять минут"} {
		if d := e.Decide(t.Context(), text); d.Route != "yandex" || d.Source != "native_timer" {
			t.Errorf("%q => %+v", text, d)
		}
	}
	for _, text := range []string{"Что такое таймер", "Не ставь таймер", "Как поставить таймер", "Переведи фразу поставь таймер", "Зачем нужен таймер", "Почему таймер пищит", "Поставь таймер и включи свет", "Таймер в стиральной машине сломан", "Напиши программу таймера"} {
		if d, _ := voiceIntent(text); d.Source == "native_timer" || d.Route == "yandex" {
			t.Errorf("false timer %q", text)
		}
	}
}

func TestInterruptedQuestionSingleRetry(t *testing.T) {
	base := dialogue.WithSpeaker(t.Context(), "a")
	const question = "Почему небо голубое?"
	e := &Engine{PreferLLM: true, LLM: completionFunc(func(ctx context.Context, m []llm.Message, _ bool) (string, error) {
		if m[len(m)-1].Content != question {
			t.Fatal(m)
		}
		dialogue.Interrupt(ctx)
		return "", context.Canceled
	})}
	s := e.dialogue()
	_, ticket := s.Begin(base)
	if !s.Commit(base, ticket, "Что такое радуга?", "Преломление света.", false) {
		t.Fatal("commit")
	}
	for i, text := range []string{question, "Ты уже подумала?"} {
		d := e.Decide(base, text)
		if d.Source != []string{"dialogue", "dialogue_resume"}[i] {
			t.Fatal(d)
		}
		if _, err := e.ResolveDecision(base, text, d); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if e.Decide(base, "Ты уже подумала?").Source == "dialogue_resume" {
		t.Fatal("replayed a retry")
	}
}

func TestInterruptedQuestionClearsBeforeClassification(t *testing.T) {
	base := dialogue.WithSpeaker(t.Context(), "a")
	e := &Engine{PreferLLM: true}
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{}
	if err := e.SetRouting(cfg); err != nil {
		t.Fatal(err)
	}
	s := e.dialogue()
	ctx, _, ticket := s.Start(base)
	s.WatchQuestion(ctx, ticket, "Почему небо голубое?")
	dialogue.Interrupt(ctx)
	started := make(chan bool, 1)
	e.LLM = completionFunc(func(ctx context.Context, _ []llm.Message, structured bool) (string, error) {
		started <- structured
		<-ctx.Done()
		return "", ctx.Err()
	})
	work, cancel := context.WithCancel(base)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); e.Decide(work, "Открой это") }()
	if !nextCloudGate(t, started) {
		t.Fatal("no classifier")
	}
	if e.Decide(base, "Ты уже подумала?").Source == "dialogue_resume" {
		t.Fatal("stale question")
	}
	cancel()
	<-done
}

func TestInterruptedQuestionWithTimer(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		n, _, _, _ := newCloudGateSession(t, "llm")
		started := make(chan bool, 1)
		release := make(chan struct{})
		var count atomic.Int32
		const question = "Подскажи как выращивать виноград который без семечек"
		e := &Engine{PreferLLM: true, LLM: completionFunc(func(ctx context.Context, m []llm.Message, structured bool) (string, error) {
			if structured || m[len(m)-1].Content != question {
				t.Errorf("wrong model input: %v", m)
			}
			if count.Add(1) == 1 {
				started <- true
				select {
				case <-release:
				case <-t.Context().Done():
				}
				return "late", nil
			}
			return "Из черенков.", nil
		}), Assistant: completionFunc(func(context.Context, []llm.Message, bool) (string, error) {
			t.Error("unexpected assistant")
			return "", errors.New("action")
		})}
		n.resolver = e
		ctx := t.Context()
		if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame("question")); err != nil {
			t.Fatal(err)
		}
		if err := n.Server(ctx, websocket.MessageText, vinsDirective("ASR", "Result", "asr", "question", 0, map[string]any{"endOfUtt": true, "responseCode": "OK", "recognition": []any{map[string]any{"normalized": question}}})); err != nil {
			t.Fatal(err)
		}
		nextCloudGate(t, started)
		if explicit {
			if err := n.Client(ctx, websocket.MessageBinary, cloudGateCancel("question")); err != nil {
				t.Fatal(err)
			}
		}
		if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame("timer")); err != nil {
			t.Fatal(err)
		}
		n.mu.Lock()
		timer := n.requests["timer"].ctx
		n.mu.Unlock()
		if result, err := e.Resolve(timer, "Проверила таймер"); err != nil || result.Route != "yandex" {
			t.Fatal(result, err)
		}
		speaker := dialogue.WithSpeaker(ctx, "connection:"+n.connectionScope)
		if e.Decide(dialogue.WithSpeaker(ctx, "other"), "Ты уже подумала?").Source == "dialogue_resume" {
			t.Fatal("cross speaker")
		}
		d := e.Decide(speaker, "Ты уже подумала?")
		if d.Source != "dialogue_resume" {
			t.Fatal("missing question", d)
		}
		got, err := e.ResolveDecision(speaker, "Ты уже подумала?", d)
		close(release)
		n.wg.Wait()
		history := e.dialogue().View(speaker).Messages
		if err != nil || got.Answer != "Из черенков." || count.Load() != 2 || len(history) != 2 || history[0].Content != question || history[1].Content != got.Answer {
			t.Fatal(got, err, history)
		}
		if e.Decide(speaker, "Ты уже подумала?").Source == "dialogue_resume" {
			t.Fatal("stale repeat")
		}
	}
}

func TestInterruptEligibility(t *testing.T) {
	if canInterruptQuestion("Как лечить моего сына?") {
		t.Fatal("personal question")
	}
	for _, s := range []string{"Напиши в telegram", "скажи мой пароль", "Подскажи мой номер", "Сколько мне лет?", "Какие у нас планы на завтра?", "Что подарить нашему сыну?", "Как поставить таймер", "Подскажи и включи свет", "Что с ответом?", "Купи молоко", "А завтра?"} {
		if canInterruptQuestion(s) {
			t.Error(s)
		}
	}
	for _, s := range []string{"Алиса, ты уже подумала?", "Ну что ты надумала?", "Ответ готов?", "Что с ответом?"} {
		if !resumeQuestion(s) {
			t.Error(s)
		}
	}
}
