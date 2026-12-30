package llm

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

type WebTurn struct {
	voice                              *VoiceTurn
	completed                          bool
	required                           bool
	start                              time.Time
	quick                              bool
	fallback                           bool
	firstSearch, lastSearch, firstText time.Time
}
type webTurnKey struct{}

// PublicWeb is scoped to one plain ChatGPT completion. No persistent tool
// setting is changed and the privacy veto always takes precedence.
func PublicWeb(ctx context.Context, required, quick bool) (context.Context, *WebTurn) {
	w := &WebTurn{voice: voiceTurn(ctx), required: required, quick: required && quick, start: time.Now()}
	return context.WithValue(ctx, webTurnKey{}, w), w
}

func (w *WebTurn) Completed() bool { return w != nil && w.completed }

func HostedToolsDisabled(ctx context.Context) bool {
	return ctx.Value(withoutHostedToolsKey{}) == true
}

var ErrWebNotVerified = errors.New("no completed web search")
var errChatGPTBadRequest = errors.New("ChatGPT returned HTTP 400")

// Only the synchronous SSE reader records event times. Verification still
// depends on the terminal response, never on a partial event or a timer.
func (w *WebTurn) observe(event string) {
	if w == nil {
		return
	}
	switch event {
	case "response.web_search_call.in_progress", "response.web_search_call.searching":
		if w.firstSearch.IsZero() {
			w.firstSearch = time.Now()
			if v := w.voice; v != nil && v.SearchStarted != nil && v.announced.CompareAndSwap(false, true) {
				select {
				case v.SearchStarted <- struct{}{}:
				default:
				}
			}
		}
	case "response.web_search_call.completed":
		w.lastSearch = time.Now()
	case "response.output_text.delta":
		if w.firstText.IsZero() {
			w.firstText = time.Now()
		}
	}
}

func (w *WebTurn) offset(t time.Time) int64 {
	if t.IsZero() {
		return -1
	}
	return t.Sub(w.start).Milliseconds()
}

func (w *WebTurn) verify(ctx context.Context, msg Message) error {
	w.completed = msg.searchCompleted
	tag := ""
	if turn := voiceTurn(ctx); turn != nil {
		tag = turn.RequestTag
	}
	slog.Info("voice_web_search", "request", tag, "required", w.required, "completed", msg.searchCompleted,
		"elapsed_ms", time.Since(w.start).Milliseconds(), "quick", w.quick, "fallback", w.fallback,
		"calls", msg.searchCalls, "search_start_ms", w.offset(w.firstSearch),
		"search_end_ms", w.offset(w.lastSearch), "first_text_ms", w.offset(w.firstText))
	if !msg.searchCompleted && (w.required || msg.searchAttempted) {
		return ErrWebNotVerified
	}
	return nil
}
