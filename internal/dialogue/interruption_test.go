package dialogue

import (
	"strings"
	"testing"
	"time"
)

func TestInterruptedQuestionLifetime(t *testing.T) {
	for _, seconds := range []int{30, 300} {
		cfg := DefaultConfig()
		cfg.TTLSeconds = seconds
		s := New(cfg)
		now := time.Now()
		s.now = func() time.Time { return now }
		base := WithSpeaker(t.Context(), "a")
		ctx, _, ticket := s.Start(base)
		s.WatchQuestion(ctx, ticket, "why?")
		if s.HasInterrupted(ctx, ticket) || len(s.View(base).Messages) != 0 {
			t.Fatal("live call visible")
		}
		Interrupt(ctx)
		s.EndQuestion(ticket)
		if s.Commit(ctx, ticket, "why?", "late", false) {
			t.Fatal("late commit")
		}
		now = now.Add(time.Duration(min(seconds, 120)-1) * time.Second)
		timer, _, turn := s.Start(base)
		if !s.HasInterrupted(timer, turn) {
			t.Fatal("timer consumed question")
		}
		now = now.Add(time.Second)
		next, _, turn := s.Start(base)
		if s.HasInterrupted(next, turn) || s.TakeInterrupted(next, turn) != "" {
			t.Fatal("timer renewed question")
		}
	}
}

func TestInterruptedQuestionIsolation(t *testing.T) {
	s := New(DefaultConfig())
	base := WithSpeaker(t.Context(), "a")
	for _, what := range []string{"reset", "topic", "failed", "commit", "oversize", "no-speaker", "disabled"} {
		b := base
		if what == "no-speaker" {
			b = t.Context()
		}
		if what == "disabled" {
			s = New(Config{})
		}
		ctx, _, ticket := s.Start(b)
		text := "why?"
		if what == "oversize" {
			text = strings.Repeat("я", 513)
		}
		s.WatchQuestion(ctx, ticket, text)
		if what == "failed" {
			s.EndQuestion(ticket)
		}
		if what == "commit" && !s.Commit(ctx, ticket, text, "answer", false) {
			t.Fatal("commit")
		}
		Interrupt(ctx)
		if what == "reset" {
			s.Reset(b)
		}
		next, _, turn := s.Start(b)
		if what == "topic" {
			if got := s.TakeInterrupted(next, turn); got != text {
				t.Fatal("lost before topic change", got)
			}
		}
		if s.HasInterrupted(next, turn) || s.TakeInterrupted(next, turn) != "" {
			t.Fatal(what)
		}
	}
}
