package bridge

import (
	"context"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"

	"regexp"
	"strings"
)

// Normalize harmless punctuation only. Quoted examples, negatives and extra
// words must not become device commands by dropping their context.
func shortPhrase(text string) string {
	s := strings.ToLower(strings.TrimSpace(text))
	s = strings.NewReplacer("ё", "е", ",", " ").Replace(strings.TrimRight(s, ".!"))
	s = strings.Join(strings.Fields(s), " ")
	for _, wake := range []string{"алиса ", "яндекс "} {
		if strings.HasPrefix(s, wake) {
			return strings.TrimPrefix(s, wake)
		}
	}
	return s
}

type nativeTurnKey struct{}

// Dashboard queries return the committed result directly. On a speaker require
// a completed response envelope, not just a model result awaiting delivery.
func (e *Engine) afterModel(ctx context.Context, view dialogue.Snapshot, ticket dialogue.Ticket) bool {
	if view.Route != "llm" || len(view.Messages) < 2 || e.dialogue().HasInterrupted(ctx, ticket) {
		return false
	}
	if ctx.Value(nativeTurnKey{}) == true {
		r, ok := e.dialogue().Replay(ctx, ticket)
		return ok && r.PreviousAnswer != ""
	}
	return true
}

func localThanks(text string) bool {
	s := shortPhrase(text)
	for _, wake := range []string{" алиса", " яндекс"} {
		s = strings.TrimSuffix(s, wake)
	}
	switch s {
	case "спасибо", "большое спасибо", "спасибо большое", "спасибо тебе", "спасибо тебе большое", "огромное спасибо", "спасибо огромное", "благодарю", "благодарю тебя":
		return true
	}
	return false
}

// These units are the ones understood by the companion voice endpoint.
var nightlightDuration = regexp.MustCompile(`^на (?:[1-9][0-9]{0,2} )?(?:минуту|минуты|минут|час|часа|часов)$`)

func nightlightCommand(text string) string {
	words := strings.Fields(shortPhrase(text))
	filtered := words[:0]
	for _, w := range words {
		if w != "пожалуйста" {
			filtered = append(filtered, w)
		}
	}
	base, tail, duration := strings.Cut(strings.Join(filtered, " "), " на ")
	// A verb must occur exactly once, at one end of the phrase.
	verb, target, ok := strings.Cut(base, " ")
	if !ok {
		return ""
	}
	if verb == "ночник" || verb == "теплый" {
		i := strings.LastIndexByte(base, ' ')
		verb, target = base[i+1:], base[:i]
	} else {
		target = strings.TrimPrefix(target, "мне ")
	}
	if target != "ночник" && target != "теплый ночник" {
		return ""
	}
	switch verb {
	case "включи", "включить", "включай", "зажги", "зажигай", "вруби":
		if !duration {
			return "включи ночник"
		}
		if nightlightDuration.MatchString("на " + tail) {
			return "включи ночник на " + tail
		}
	case "выключи", "выключить", "выключай", "погаси", "гаси", "отключи", "отключай", "выруби", "потуши":
		if !duration {
			return "выключи ночник"
		}
	}
	return ""
}

func farewell(text string) string {
	s := shortPhrase(text)
	s = strings.TrimSuffix(strings.TrimSuffix(s, " алиса"), " яндекс")
	switch s {
	case "пока", "пока пока", "пока-пока", "всем пока", "ну пока", "давай пока", "спасибо пока":
		return "Пока!"
	case "до свидания", "до встречи", "до скорого", "до завтра", "до новых встреч", "всего доброго", "всего хорошего", "спасибо до свидания":
		return "До встречи!"
	case "спокойной ночи", "доброй ночи", "спокойных снов", "сладких снов", "спокойной ночки":
		return "Спокойной ночи!"
	}
	return ""
}
