package dialogue

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"
)

// An unfinished prompt is never part of a snapshot, replay or classifier
// input. It can only be claimed after a native interruption.
type unfinished struct {
	text       string
	generation uint64
	until      time.Time
}

func (s *Store) WatchQuestion(ctx context.Context, t Ticket, question string) {
	if !s.cfg.Enabled || t.key == "" || strings.TrimSpace(question) == "" || utf8.RuneCountInString(question) > min(512, s.cfg.MaxChars) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current(ctx, t) {
		s.entries[t.key].question = unfinished{text: strings.Clone(question), generation: t.generation}
	}
}

// Stop watching a completed/failed call without erasing a subsequent turn.
func (s *Store) EndQuestion(t Ticket) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.entries[t.key]; e != nil && e.question.generation == t.generation && e.question.until.IsZero() {
		e.question = unfinished{}
	}
}

// Interrupt runs before canceling the old request or reserving the next one.
func Interrupt(ctx context.Context) {
	r, ok := ctx.Value(requestKey{}).(requestState)
	if !ok || r.store == nil || r.ticket.key == "" {
		return
	}
	s, t := r.store, r.ticket
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.current(ctx, t) {
		return
	}
	e := s.entries[t.key]
	if e.question.generation != t.generation || e.question.text == "" {
		return
	}
	e.question.until = s.now().Add(time.Duration(min(s.cfg.TTLSeconds, 120)) * time.Second)
	// A late completion must not publish the canceled turn.
	s.generation++
	e.generation = s.generation
	e.pending = false
}

func (s *Store) HasInterrupted(ctx context.Context, t Ticket) bool {
	if !s.cfg.Enabled || t.key == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current(ctx, t) && s.now().Before(s.entries[t.key].question.until)
}

// TakeInterrupted consumes the question once, either to resume it or to drop it.
func (s *Store) TakeInterrupted(ctx context.Context, t Ticket) string {
	if !s.cfg.Enabled || t.key == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.current(ctx, t) {
		return ""
	}
	e := s.entries[t.key]
	q := e.question
	if !s.now().Before(q.until) {
		e.question = unfinished{}
		return ""
	}
	e.question = unfinished{}
	return q.text
}
