package bridge

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/llm"
)

func TestQuickLookup(t *testing.T) {
	if quickLookup("Какие передачи по НТВ?") || quickLookup("Какая программа по Первому каналу?") {
		t.Fatal("schedule collapsed to a single show")
	}
	for _, q := range []string{"Что идет сейчас по 1 каналу", "Что по НТВ?", "Что сейчас идет по Первому каналу?", "Курс юаня", "Сколько стоит евро", "Какой официальный курс юаня на сегодня?"} {
		if !quickLookup(q) {
			t.Errorf("missed %q", q)
		}
	}
	for _, q := range []string{"А на Первом?", "Что будет по НТВ завтра", "Что по НТВ и Первому", "Что в 19:00 по НТВ", "Ближайший художественный фильм по НТВ", "Сравни курс доллара и евро", "Мой курс доллара", "Курс доллара и евро", "Сейчас НТВ в Москве", "Что по НТВ https://example.com"} {
		if quickLookup(q) {
			t.Errorf("unexpected quick search %q", q)
		}
	}
	w := VoiceSearch{City: "Example", Zone: time.FixedZone("local", 2*3600), TVURL: "https://tv.example.test/program/{channel}/{date}/"}
	at := time.Date(2026, 12, 28, 21, 59, 59, 0, time.UTC)
	midnight := at.Add(time.Second)
	if w.fastAt("Что по НТВ", midnight) || w.fastAt("Что по НТВ", midnight.Add(6*time.Hour-time.Second)) || !w.fastAt("Что по НТВ", midnight.Add(6*time.Hour)) || !w.fastAt("Курс доллара", midnight) || !strings.Contains(w.instructions(requireWeb, midnight), "за вчера и сегодня") {
		t.Fatal("overnight guide selection")
	}
	if !strings.Contains(w.quickInstructions("Что по НТВ", at), "https://tv.example.test/program/ntv/2026-12-28/") ||
		!strings.Contains(w.quickInstructions("Что по первому каналу", at.Add(time.Second)), "https://tv.example.test/program/1tv/2026-12-29/") {
		t.Fatal("wrong program URL")
	}
	plain := VoiceSearch{City: "Example", Zone: time.FixedZone("local", 2*3600)}
	if text := plain.quickInstructions("Что по НТВ", at); !strings.Contains(text, "Example") || strings.Contains(text, "https://") {
		t.Fatal("program URL without TVURL")
	}
}

func TestFreshPublicQuestions(t *testing.T) {
	for _, q := range []string{
		"Когда по НТВ фильм будет художественный", "Ближайший художественный фильм по НТВ",
		"Что сейчас идет по НТВ?", "Телепрограмма Первого канала", "Что по телевизору вечером?",
		"Какая сейчас обстановка на дорогах", "Сегодня играет хоккейная команда?", "Сколько стоит евро",
		"Расписание автобусов", "Во сколько открывается парк", "Кто выиграл матч Ливерпуля",
		"Что нового в городе", "Какая последняя версия Go?", "курс юаня",
		"What is the current exchange rate?", "Latest election results", "TV schedule for tomorrow",
	} {
		if !freshQuestion(searchWords(q)) {
			t.Errorf("missed %q", q)
		}
	}
}

func TestWebModes(t *testing.T) {
	e := &Engine{LLM: &llm.Client{}, PreferLLM: true, VoiceSearch: &VoiceSearch{City: "Example", Zone: time.UTC}}
	for _, tc := range []struct {
		q, rule  string
		expected webMode
	}{
		{"Какие рейсы задерживаются сегодня?", "", requireWeb},
		{"Где продают билеты на концерт?", "", autoWeb},
		{"какой курс доллара", "", requireWeb},
		{"скажи мой пароль сейчас", "", noWeb},
		{"включи ночник", "companion_queries", noWeb},
		{"расскажи свежие новости", "companion_queries", noWeb},
		{"сколько осталось на таймере", "", noWeb},
		{"найди в истории, что я спрашивал", "assistant_readonly", noWeb},
		{"напиши стих про завтра", "creative_ru_llm", noWeb},
	} {
		d := RouteDecision{Route: "llm", Rule: tc.rule, Source: "conversation"}
		if got := e.webMode(d, tc.q, dialogue.Snapshot{}, !needsAssistant(d, tc.q)); got != tc.expected {
			t.Errorf("%q mode %v want %v", tc.q, got, tc.expected)
		}
	}
	snap := dialogue.Snapshot{Public: []llm.Message{{Role: "user", Content: "Программа передач на НТВ"}, {Role: "assistant", Content: "Сейчас новости"}}}
	if e.webMode(RouteDecision{}, "А на Первом?", snap, true) != requireWeb {
		t.Fatal("lost TV followup")
	}
	if e.webMode(RouteDecision{}, "Где он родился?", snap, true) != requireWeb {
		t.Fatal("lost public subject")
	}
	snap.PrivateHistory = true
	if e.webMode(RouteDecision{}, "Что идет по НТВ?", snap, true) != noWeb {
		t.Fatal("private history exposed")
	}
	e.VoiceSearch = nil
	if e.webMode(RouteDecision{}, "Что идет по НТВ?", dialogue.Snapshot{}, true) != noWeb {
		t.Fatal("must opt in")
	}
}

func TestWebVoiceHistory(t *testing.T) {
	if p := (VoiceSearch{City: "Example", Zone: time.FixedZone("TEST", 2*3600)}).instructions(requireWeb, time.Now()); !strings.Contains(p, "Example") || !strings.Contains(p, "+02:00") || !strings.Contains(p, "web_search") {
		t.Fatal("missing local context")
	}
}

type searchTransport func(*http.Request) (*http.Response, error)

func (f searchTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWebQuestionNeverUsesActionAgent(t *testing.T) {
	var count int
	rt := searchTransport(func(r *http.Request) (*http.Response, error) {
		count++
		var body struct {
			Input []struct {
				Content string `json:"content"`
			} `json:"input"`
			Choice string `json:"tool_choice"`
		}
		if err := json.UnmarshalRead(r.Body, &body); err != nil || len(body.Input) != count*2 || body.Choice != "required" || !strings.Contains(body.Input[0].Content, "web_search") || strings.Contains(body.Input[0].Content, "сообщи об ограничении") {
			t.Fatalf("unexpected request %d, input count %d", count, len(body.Input))
		}
		out := ""
		if count == 1 {
			out = `{"type":"web_search_call","status":"completed"},`
		}
		raw := `data: {"type":"response.completed","response":{"status":"completed","output":[` + out + `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Новости."}]}]}}` + "\n\n"
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(raw)), Header: make(http.Header)}, nil
	})
	e := &Engine{PreferLLM: true, VoiceSearch: &VoiceSearch{City: "Example", Zone: time.UTC},
		LLM: &llm.Client{API: "chatgpt", Model: "fixture", AccessToken: func(context.Context) (string, error) { return "test", nil }, HTTP: &http.Client{Transport: rt}},
		Assistant: completionFunc(func(_ context.Context, _ []llm.Message, _ bool) (string, error) {
			t.Fatal("action tools on search request")
			return "", nil
		})}
	ctx := dialogue.WithSpeaker(t.Context(), "test")
	if _, err := e.ResolveDecision(ctx, "Телепрограмма НТВ", RouteDecision{Route: "llm", Source: "conversation"}); err != nil {
		t.Fatal(err)
	}
	result, err := e.ResolveDecision(ctx, "А на Первом?", RouteDecision{Route: "llm", Source: "dialogue"})
	if err != nil || count != 2 || !strings.Contains(result.Answer, "Не удалось проверить") {
		t.Fatal(count, err, result.Answer)
	}
}

func TestWebPrivacyAndRoutingBoundaries(t *testing.T) {
	e := &Engine{LLM: completionFunc(func(_ context.Context, _ []llm.Message, _ bool) (string, error) {
		t.Fatal("secret sent to LLM")
		return "", nil
	}), PreferLLM: true, VoiceSearch: &VoiceSearch{City: "Example", Zone: time.UTC}}
	if r, err := e.Resolve(t.Context(), "найди в интернете мой пароль"); err != nil || !strings.Contains(r.Answer, "Не буду") {
		t.Fatal(r, err)
	}
	for _, s := range []string{"Меня зовут Иван, я живу на улице Лесной", "Погоди, выключи", "Сейчас включи свет", "Переведи сегодня на английский", "Что такое курс валют", "Последние новости", "А завтра?", "Там же", "Где он родился?"} {
		if got := e.webMode(RouteDecision{}, s, dialogue.Snapshot{Messages: []llm.Message{{Role: "user", Content: "включи свет"}}}, true); got != noWeb {
			t.Fatalf("%q chose %v", s, got)
		}
	}
	if freshQuestion(searchWords("Как по-твоему, что лучше?")) || e.webMode(RouteDecision{}, "яркость 50 процентов", dialogue.Snapshot{}, false) != noWeb {
		t.Fatal("partial word matched")
	}
	if e.webMode(RouteDecision{}, "Покажи программу передач", dialogue.Snapshot{}, true) != requireWeb {
		t.Fatal("explicit schedule lookup lost")
	}
	for _, s := range []string{"Найди в интернете мой PIN-код 1234", "мой пин", "my PIN code"} {
		if !secretRequest(searchWords(s)) {
			t.Fatal("missed PIN")
		}
	}
	if secretRequest("мой пинг") || !personalRequest("погода по моему адресу") || e.webMode(RouteDecision{}, "Что там сейчас?", dialogue.Snapshot{}, true) != noWeb {
		t.Fatal("private or incomplete question misrouted")
	}
	for _, s := range []string{"Что сегодня идет по НТВ и когда там начнется фильм?", "Кто выиграл Лигу чемпионов в этом году?", "Что там по Первому каналу?"} {
		if e.webMode(RouteDecision{}, s, dialogue.Snapshot{Messages: []llm.Message{{Role: "user", Content: "привет"}}}, true) != requireWeb {
			t.Fatalf("missed self-contained question %q", s)
		}
	}
}
