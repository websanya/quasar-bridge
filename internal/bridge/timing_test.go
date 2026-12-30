package bridge

import (
	"context"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"testing"
	"time"
)

func TestMatchingSynthesisOnly(t *testing.T) {
	start := time.Now()
	p := &nativeRequest{id: "turn", synthesisID: "final", synthesisStart: start, synthesisReady: start.Add(37 * time.Millisecond), ttsID: "progress", progressTTS: "progress"}
	var seen []time.Duration
	n := &Native{measure: func(id, phase, reason string, d time.Duration) {
		if id != "turn" || phase != "synthesis" {
			t.Fatal(id, phase)
		}
		seen = append(seen, d)
	}}
	n.synthesisReadyLocked(p)
	p.ttsID = "final"
	n.synthesisReadyLocked(p)
	n.synthesisReadyLocked(p)
	if len(seen) != 1 || seen[0] != 37*time.Millisecond {
		t.Fatal(seen)
	}
}
func TestModelObserverIsRequestScoped(t *testing.T) {
	e := &Engine{LLM: completionFunc(func(_ context.Context, m []llm.Message, b bool) (string, error) { return "Готово", nil })}
	var calls int
	ctx := context.WithValue(context.Background(), modelObserverKey{}, modelObserver(func(d time.Duration) { calls++ }))
	for _, c := range []context.Context{ctx, context.Background()} {
		if _, err := e.answer(c, "вопрос", true, noWeb); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatal(calls)
	}
}
