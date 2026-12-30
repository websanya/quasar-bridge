package bridge

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"github.com/skrashevich/quasar-bridge/internal/configvoice"
	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/playback"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/webaddress"
)

const defaultSystemPrompt = "Ты голосовой помощник пользователя. Отвечай по-русски, кратко и по существу, обычно до трёх предложений. Ответ будет прочитан вслух: без Markdown и служебных рассуждений. Выполняй внешние действия только доступными инструментами по явному запросу пользователя. Не заявляй о выполнении действий без успешного результата инструмента; если инструмента нет, прямо скажи об этом. Для Home Assistant есть отдельный обработчик умного дома."

type Completer interface {
	Complete(context.Context, []llm.Message, bool) (string, error)
}
type HomeHandler interface {
	Handle(context.Context, string) (string, error)
}
type PlaybackController interface {
	Active(context.Context) bool
	Control(context.Context, string) (string, error)
}
type MusicStarter interface {
	CanStartMusic(string) bool
	StartMusic(context.Context, string) (string, error)
}
type Engine struct {
	Preferences   *Preferences
	Inbox         *VoiceInbox
	PreferLLM     bool
	VoiceSearch   *VoiceSearch
	Configuration bool
	Recovery      func(context.Context, string) (string, error)
	SystemPrompt  string
	Diagnostics   func(context.Context, bool) (string, error)
	AirPlay       AirPlayController
	LLM           Completer
	Assistant     Completer
	Home          HomeHandler
	Playback      PlaybackController
	Music         MusicStarter
	Dialogue      *dialogue.Store
	TTSMarkup     bool
	// StripPrefixes are model addresses removed only from outbound requests.
	// An empty list disables stripping.
	StripPrefixes []string
	dialogueOnce  sync.Once
	routing       atomic.Pointer[RoutingPolicy]
}

func (e *Engine) dialogue() *dialogue.Store {
	e.dialogueOnce.Do(func() {
		if e.Dialogue == nil {
			e.Dialogue = dialogue.New(dialogue.DefaultConfig())
		}
	})
	return e.Dialogue
}

// Prepare reserves this speaker's request before ASR/classification can finish late.
func (e *Engine) Prepare(ctx context.Context) context.Context {
	if ctx.Err() != nil {
		return ctx
	}
	ctx, _, _ = e.dialogue().Start(ctx)
	return e.Preferences.bind(ctx)
}

func (e *Engine) Resolve(ctx context.Context, text string) (Resolution, error) {
	return e.ResolveDecision(ctx, text, e.Decide(ctx, text))
}
func (e *Engine) ResolveDecision(ctx context.Context, text string, decision RouteDecision) (Resolution, error) {
	route := decision.Route
	if decision.prepared {
		ctx = e.dialogue().Use(ctx, decision.ticket)
	} else {
		ctx = e.Prepare(ctx)
	}
	ctx, snapshot, ticket := e.dialogue().Start(ctx)
	if ctx.Err() != nil {
		return Resolution{Route: route}, ctx.Err()
	}

	if !e.dialogue().Current(ctx, ticket) {
		return Resolution{Route: route}, context.Canceled
	}
	// A courtesy reply must neither consume nor replace the preceding answer.
	// Decide has already checked the delivery TTL. Current above rejects superseded tickets.
	if decision.prepared && route == "local" && decision.Source == "local_thanks" && e.PreferLLM && localThanks(text) {
		reply.SuppressListening(ctx)
		return Resolution{Route: route, Answer: "Пожалуйста!"}, nil
	}
	if e.PreferLLM && decision.Source == "dialogue_resume" {
		original := e.dialogue().TakeInterrupted(ctx, ticket)
		if route != "llm" || !resumeQuestion(text) || !canInterruptQuestion(original) || snapshot.PrivateHistory || e.LLM == nil {
			return Resolution{Route: "llm", Answer: "Повторите, пожалуйста, вопрос."}, nil
		}
		// Never reclassify a remembered question as a device or account action.
		text = original
	}
	if decision.Source == "dialogue_retry" {
		return e.retryQuestion(ctx, ticket)
	}
	if decision.Source == "dialogue_reset" {
		e.dialogue().ClearReplay(ctx, ticket)
		if !e.dialogue().Clear(ctx, ticket) {
			return Resolution{Route: route}, context.Canceled
		}
		return Resolution{Route: "llm", Answer: "Начинаем новый разговор."}, nil
	}
	if (route != "llm" && route != "home") || (snapshot.Route != "" && snapshot.Route != route) {
		if !e.dialogue().Clear(ctx, ticket) {
			return Resolution{Route: route}, context.Canceled
		}
		snapshot = dialogue.Snapshot{}
	}
	result := Resolution{Route: route}
	switch route {
	case "inbox":
		if e.Inbox == nil || !inboxAllowed(ctx) {
			return result, context.Canceled
		}
		result.Answer = e.Inbox.handle(ctx, text)
		return result, nil
	case "diagnostics":
		enabled, ok := configvoice.DiagnosticsCommand(text)
		if !ok || e.Diagnostics == nil {
			return result, errors.New("live diagnostics control is unavailable")
		}
		answer, err := e.Diagnostics(ctx, enabled)
		result.Answer = answer
		return result, err
	case "recovery":
		action := configvoice.RecoveryAction(text)
		if action == "" || e.Recovery == nil {
			return result, errors.New("emergency recovery is unavailable")
		}
		answer, err := e.Recovery(ctx, action)
		if err == nil {
			reply.SuppressListening(ctx)
		}
		result.Answer = answer
		return result, err
	case "airplay":
		if e.AirPlay == nil {
			return Resolution{Route: "yandex"}, nil
		}
		action := airPlayCommand(text)
		if decision.Source == "airplay_media" {
			controller, ok := e.AirPlay.(AirPlayMediaController)
			if !ok || !controller.Active(ctx) {
				return Resolution{Route: "yandex"}, nil
			}
			action = airPlayMediaCommand(text)
			if action == "" {
				return result, errors.New("unknown AirPlay media control")
			}
			answer, err := controller.ControlMedia(ctx, action)
			result.Answer = answer
			return result, err
		}
		if action == "" {
			return result, errors.New("unknown AirPlay control")
		}
		answer, err := e.AirPlay.Control(ctx, action)
		if err == nil && action == "start" {
			reply.SuppressListening(ctx)
		}
		result.Answer = answer
		return result, err
	case "clarify":
		result.Answer = "Уточните, что нужно сделать и с чем."
		return result, nil
	case "local":
		if decision.prepared && decision.Source == "local_farewell" && e.PreferLLM {
			if answer := farewell(text); answer != "" {
				reply.SuppressListening(ctx)
				e.dialogue().ClearReplay(ctx, ticket)
				result.Answer = answer
				return result, nil
			}
		}
		if decision.Source != "nightlight_unavailable" {
			return result, errors.New("unknown local response")
		}
		reply.SuppressListening(ctx)
		result.Answer = "Не удалось проверить доступность ночника."
		return result, nil
	case "external_media":
		if e.PreferLLM {
			text = companionPhrase(text)
		}
		answer, err := handleExternalMedia(ctx, text)
		if !e.dialogue().Current(ctx, ticket) {
			return result, context.Canceled
		}
		if decision.Source == "nightlight" {
			reply.SuppressListening(ctx)
			if err != nil || answer == "" {
				result.Answer = "Колонка не подтвердила переключение ночника."
				return result, nil
			}
		}
		result.Answer = answer
		return result, err
	case "music":
		if e.Music == nil {
			return result, errors.New("music playback is unavailable")
		}
		answer, err := e.Music.StartMusic(ctx, text)
		if !e.dialogue().Current(ctx, ticket) {
			return result, context.Canceled
		}
		result.Answer = answer
		return result, err
	case "playback":
		if e.Playback == nil {
			return Resolution{Route: "yandex"}, nil
		}
		action := playback.Command(text)
		if action == "" {
			return result, errors.New("unknown playback control")
		}
		answer, err := e.Playback.Control(ctx, action)
		if !e.dialogue().Current(ctx, ticket) {
			return result, context.Canceled
		}
		result.Answer = answer
		return result, err
	case "home":
		if e.Home == nil {
			return Resolution{Route: "yandex"}, nil
		}
		question := e.stripModelPrefix(text)
		var answer string
		var err error
		if contextual, ok := e.Home.(interface {
			HandleDialogue(context.Context, string, []llm.Message) (string, error)
		}); ok {
			answer, err = contextual.HandleDialogue(ctx, question, snapshot.Messages)
		} else {
			answer, err = e.Home.Handle(ctx, question)
		}
		if !e.dialogue().Current(ctx, ticket) || (err == nil && !e.dialogue().CommitRoute(ctx, ticket, "home", question, answer, false)) {
			return result, context.Canceled
		}
		result.Answer = answer
		return result, err
	case "llm":
		if e.VoiceSearch != nil && secretRequest(searchWords(text)) {
			return Resolution{Route: "llm", Answer: "Не буду искать или передавать секретные данные."}, nil
		}
		plain := e.PreferLLM && plainQuestion(decision, text, snapshot.Messages)
		if e.VoiceSearch != nil && (personalRequest(searchWords(text)) || llm.HostedToolsDisabled(ctx)) {
			return e.answer(ctx, text, true, noWeb)
		}
		if plain && e.LLM != nil && !snapshot.PrivateHistory && (decision.Source == "conversation" || decision.Source == "explanation" || decision.Source == "dialogue") && canInterruptQuestion(text) {
			e.dialogue().WatchQuestion(ctx, ticket, text)
			defer e.dialogue().EndQuestion(ticket)
		}
		return e.answer(ctx, text, plain, e.webMode(decision, text, snapshot, plain))
	default:
		return Resolution{Route: "yandex"}, nil
	}
}

// Use the same history when arming legacy follow-up and selecting the answerer.
func plainQuestion(d RouteDecision, text string, history []llm.Message) bool {
	if needsAssistant(d, text) {
		return false
	}
	if d.Source == "dialogue" {
		for i := len(history) - 1; i >= 0; i-- {
			prev := history[i]
			if prev.Role == "user" && !dialogue.IsFollowup(prev.Content) {
				return !needsAssistant(RouteDecision{}, prev.Content)
			}
		}
	}
	return true
}

func (e *Engine) Fallback(ctx context.Context, text string) (Resolution, error) {
	return e.answer(ctx, text, e.PreferLLM, noWeb)
}
func (e *Engine) answer(ctx context.Context, text string, plain bool, web webMode) (Resolution, error) {
	if strings.Contains(strings.ToLower(text), "сайт") || webaddress.MusicRequest(text) {
		text = webaddress.Normalize(text)
	}
	r := Resolution{Route: "llm"}
	if e.LLM == nil && e.Assistant == nil {
		return r, errors.New("LLM is not configured")
	}
	plain = plain || web != noWeb
	answerer := e.LLM
	if e.Assistant != nil && (!plain || e.LLM == nil) {
		answerer = e.Assistant
	}
	ctx, snapshot, ticket := e.dialogue().Start(ctx)
	if !e.dialogue().Current(ctx, ticket) {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return r, ctx.Err()
		}
		return r, context.Canceled
	}
	system := e.SystemPrompt
	if strings.TrimSpace(system) == "" {
		system = defaultSystemPrompt
	}
	switch e.Preferences.currentFor(ctx).Detail {
	case "short":
		system += " Если вопрос допускает краткий ответ, ограничься одним предложением."
	case "full":
		system += " Для содержательного вопроса дай развернутое объяснение с примером, если это уместно. Можно больше трех предложений."
	}
	var search *llm.WebTurn
	if web != noWeb && !snapshot.PrivateHistory && !llm.HostedToolsDisabled(ctx) {
		now := time.Now()
		quick := web == requireWeb && e.VoiceSearch.fastAt(text, now)
		ctx, search = llm.PublicWeb(ctx, web == requireWeb, quick)
		if quick {
			system += e.VoiceSearch.quickInstructions(text, now)
		} else {
			system += e.VoiceSearch.instructions(web, now)
		}
		snapshot.Messages = nil
		if webFollowup(text) {
			snapshot.Messages = snapshot.Public
		}
	} else if plain {
		ctx = llm.PlainSpeech(ctx)
		system += " Отвечай обычным текстом без разметки и тегов. Не выполняй команды и не утверждай, что изменил состояние устройства. Если нужны данные в реальном времени, сообщи об ограничении."
	} else {
		system += e.ttsInstructions()
		if e.PreferLLM {
			system += " Для общих новостей вызови news_digest с rubric main. Для новостей по теме выбирай подходящую рубрику. Не выдавай локальную погоду за прогноз для другого города или даты. Не подтверждай действия без успешного результата инструмента."
		}
	}
	messages := []llm.Message{{Role: "system", Content: system}}
	messages = append(messages, snapshot.Messages...)
	messages = append(messages, llm.Message{Role: "user", Content: text})
	messages = e.modelMessages(messages)
	private := snapshot.PrivateHistory
	var answer string
	var err error
	started := time.Now()
	if contextual, ok := answerer.(interface {
		CompleteDialogue(context.Context, []llm.Message, bool) (string, bool, error)
	}); ok {
		answer, private, err = contextual.CompleteDialogue(ctx, messages, private)
	} else {
		answer, err = answerer.Complete(ctx, messages, false)
	}
	if report, ok := ctx.Value(modelObserverKey{}).(modelObserver); ok {
		report(time.Since(started))
	}
	if !e.dialogue().Current(ctx, ticket) {
		if errors.Is(ctx.Err(), context.Canceled) && err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("llm_failure_after_cancel", "error_type", fmt.Sprintf("%T", err))
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return r, ctx.Err()
		}
		return r, context.Canceled
	}
	if errors.Is(err, llm.ErrWebNotVerified) {
		r.Answer = "Не удалось проверить свежие данные в интернете."
		return r, nil
	}
	if err != nil {
		r.Answer = answer
		return r, err
	}
	r.setModelAnswer(answer, e.TTSMarkup && !plain)
	var committed bool
	if search.Completed() && !private {
		committed = e.dialogue().CommitPublic(ctx, ticket, text, r.Answer)
	} else {
		committed = e.dialogue().Commit(ctx, ticket, text, r.Answer, private)
	}
	if !committed {
		return Resolution{Route: r.Route}, context.Canceled
	}
	return r, nil
}
func containsOne(text string, needles []string) bool {
	for _, s := range needles {
		if strings.Contains(text, s) {
			return true
		}
	}
	return false
}
func (e *Engine) SetRouting(cfg RoutingConfig) error {
	p, err := CompileRouting(cfg)
	if err != nil {
		return err
	}
	e.routing.Store(p)
	return nil
}
func (e *Engine) policy() *RoutingPolicy {
	if p := e.routing.Load(); p != nil {
		return p
	}
	return builtInRouting
}

type RoutingStatus struct {
	Revision          string
	ActiveRules       int
	ClassifierEnabled bool
	DefaultRoute      string
}

func (e *Engine) RoutingStatus() RoutingStatus {
	p := e.policy()
	return RoutingStatus{Revision: p.revision, ActiveRules: len(p.rules), ClassifierEnabled: p.classifierEnabled, DefaultRoute: p.defaultRoute}
}
func (e *Engine) IsRefusal(text string) bool { return e.policy().isRefusal(text) }
func IsRefusal(text string) bool             { return builtInRouting.isRefusal(text) }

// DecideWithWakeWord supplies the same activation tag as a speaker session.
func (e *Engine) DecideWithWakeWord(ctx context.Context, text, word string) RouteDecision {
	if word != "" {
		ctx = context.WithValue(ctx, wakewordTagKey{}, stationWakewordTag(word))
	}
	return e.Decide(ctx, text)
}

func (e *Engine) Decide(ctx context.Context, text string) (decision RouteDecision) {
	ctx, snapshot, ticket := e.dialogue().Start(ctx)
	defer func() {
		// Choose the cloud path before Native can start local progress/TTS.
		if decision.Route == "home" && e.Home == nil {
			decision.Route = "yandex"
			decision.Source = "home_disabled"
		}
		decision.ticket = ticket
		decision.prepared = true
	}()
	if e.PreferLLM && farewell(text) != "" {
		return RouteDecision{Route: "local", Source: "local_farewell"}
	}
	if e.PreferLLM && localThanks(text) {
		if e.afterModel(ctx, snapshot, ticket) {
			return RouteDecision{Route: "local", Source: "local_thanks"}
		}
		return RouteDecision{Route: "yandex", Source: "native_service"}
	}
	if e.Inbox != nil && inboxAllowed(ctx) && e.Inbox.matches(text) {
		return RouteDecision{Route: "inbox", Source: "local_inbox"}
	}
	if e.PreferLLM && strings.TrimSpace(text) != "" && e.dialogue().HasInterrupted(ctx, ticket) {
		if resumeQuestion(text) {
			return RouteDecision{Route: "llm", Source: "dialogue_resume"}
		}
		// A new topic invalidates the question even if classification is interrupted.
		if d, _ := voiceIntent(text); d.Source != "native_timer" {
			e.dialogue().TakeInterrupted(ctx, ticket)
		}
	}
	if e.VoiceSearch != nil && secretRequest(searchWords(text)) {
		return RouteDecision{Route: "llm", Source: "protected_input"}
	}
	awaitingHomeReply := snapshot.Route == "home" && e.dialogue().TakeHomeQuestion(ctx, ticket)
	p := e.policy()
	if e.PreferLLM {
		if d, ok := voiceIntent(text); ok && d.Source != "speaker_control" {
			return d
		}
	}
	if configvoice.RecoveryAction(text) != "" {
		return RouteDecision{Route: "recovery", Source: "bridge_recovery"}
	}
	if _, ok := configvoice.DiagnosticsCommand(text); ok {
		return RouteDecision{Route: "diagnostics", Source: "bridge_diagnostics"}
	}
	if e.Configuration && configvoice.InConversation(text, snapshot.Messages) {
		return RouteDecision{Route: "llm", Source: "bridge_configuration"}
	}
	if e.AirPlay != nil && airPlayCommand(text) != "" {
		return RouteDecision{Route: "airplay", Source: "airplay"}
	}
	if isRetryCommand(text) {
		return RouteDecision{Route: "llm", Source: "dialogue_retry"}
	}
	if dialogue.IsReset(text) {
		return RouteDecision{Route: "llm", Source: "dialogue_reset"}
	}
	if controller, ok := e.AirPlay.(AirPlayMediaController); ok && airPlayMediaCommand(text) != "" && controller.Active(ctx) {
		return RouteDecision{Route: "airplay", Source: "airplay_media"}
	}
	probe := text
	if e.PreferLLM {
		probe = companionPhrase(text)
	}
	if e.PreferLLM && nightlightCommand(text) != "" {
		if externalMediaMatches(ctx, probe) {
			return RouteDecision{Route: "external_media", Source: "nightlight"}
		}
		return RouteDecision{Route: "local", Source: "nightlight_unavailable"}
	}
	if externalMediaMatches(ctx, probe) {
		return RouteDecision{Route: "external_media", Source: "external_media"}
	}
	if e.Playback != nil && playback.Command(text) != "" && e.Playback.Active(ctx) {
		return RouteDecision{Route: "playback", Source: "playback"}
	}
	if e.PreferLLM {
		if d, ok := voiceIntent(text); ok && d.Source == "speaker_control" {
			return d
		}
	}
	wakewordTag, _ := ctx.Value(wakewordTagKey{}).(string)
	if d, ok := p.match(text, wakewordTag); ok {
		if d.Route == "llm" && e.Music != nil && e.Music.CanStartMusic(text) {
			d.Route = "music"
		}
		return d
	}
	if len(snapshot.Messages) > 0 && (awaitingHomeReply || dialogue.IsFollowup(text)) {
		return RouteDecision{Route: snapshot.Route, Source: "dialogue"}
	}
	if e.PreferLLM && !needsClassifier(text) {
		if route := e.Preferences.currentFor(ctx).Routing; route == "llm" || route == "yandex" {
			return RouteDecision{Route: route, Source: "panel_preference"}
		}
		return RouteDecision{Route: "llm", Source: "conversation"}
	}
	if !p.classifierEnabled {
		return RouteDecision{Route: p.defaultRoute, Source: "default"}
	}
	failed := RouteDecision{Route: p.classifier.OnError, Source: "classifier_error"}
	if e.PreferLLM {
		failed.Route = "clarify"
	}
	if e.LLM == nil {
		return failed
	}
	classCtx, cancel := context.WithTimeout(ctx, time.Duration(p.classifier.TimeoutMS)*time.Millisecond)
	defer cancel()
	messages := []llm.Message{{Role: "system", Content: p.classifier.Prompt}}
	messages = append(messages, snapshot.Messages...)
	messages = append(messages, llm.Message{Role: "user", Content: text})
	answer, err := e.LLM.Complete(classCtx, messages, true)
	if err != nil {
		return failed
	}
	var choice struct {
		Route string `json:"route"`
	}
	if json.Unmarshal([]byte(answer), &choice) != nil || !directRoute(choice.Route) {
		return failed
	}
	return RouteDecision{Route: choice.Route, Source: "classifier"}
}
