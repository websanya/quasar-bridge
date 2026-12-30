package llm

import (
	"context"
	"encoding/json/v2"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

// VoiceTurn pins the model across tool rounds, even when the panel changes
// the default concurrently. Only a text-only request may publish prefixes.
type VoiceTurn struct {
	RequestTag    string
	ToolError     func(string, time.Duration)
	Model         string
	Started       atomic.Bool
	Answered      atomic.Bool
	Prefixes      chan string
	SearchStarted chan struct{}
	announced     atomic.Bool
}
type voiceKey struct{}
type plainSpeechKey struct{}

func WithVoice(ctx context.Context, turn *VoiceTurn) context.Context {
	return context.WithValue(ctx, voiceKey{}, turn)
}
func voiceTurn(ctx context.Context) *VoiceTurn {
	v, _ := ctx.Value(voiceKey{}).(*VoiceTurn)
	return v
}
func ReportToolResult(ctx context.Context, class string, elapsed time.Duration) string {
	if v := voiceTurn(ctx); v != nil {
		if class != "none" && v.ToolError != nil {
			v.ToolError(class, elapsed)
		}
		return v.RequestTag
	}
	return ""
}
func PlainSpeech(ctx context.Context) context.Context {
	return context.WithValue(WithoutHostedTools(ctx), plainSpeechKey{}, true)
}

var sentenceBoundary = regexp.MustCompile(`[.!?][ \t\r\n]+\p{Lu}`)

type speechStream struct {
	turn             *VoiceTurn
	index            int
	active, disabled bool
	buf              strings.Builder
	start, count     int
}

func (s *speechStream) item(index *int, raw []byte) {
	if s == nil || s.disabled {
		return
	}
	var item struct {
		Type  string `json:"type"`
		Role  string `json:"role"`
		Phase string `json:"phase"`
	}
	if index == nil || *index < 0 || json.Unmarshal(raw, &item) != nil || s.active {
		s.disabled = true
		return
	}
	if item.Type == "reasoning" || item.Phase == "commentary" {
		return
	}
	if item.Type != "message" || item.Role != "assistant" || (item.Phase != "" && item.Phase != "final_answer") {
		s.disabled = true
		return
	}
	s.index = *index
	s.active = true
}
func (s *speechStream) delta(index *int, raw []byte) {
	if s == nil || s.disabled || !s.active || index == nil || s.index != *index || s.count >= 5 {
		return
	}
	var d string
	if json.Unmarshal(raw, &d) != nil || s.buf.Len()+len(d) > 8192 || strings.ContainsAny(d, "<>{}[]\x60*_|#/+\\") {
		s.disabled = true
		return
	}
	s.buf.WriteString(d)
	// Keep the last sentence for the terminal answer. Never stall the HTTP
	// reader on synthesis. A later prefix includes skipped text.
	text := s.buf.String()
	for s.count < 5 {
		loc := sentenceBoundary.FindStringIndex(text[s.start:])
		if loc == nil {
			return
		}
		end := s.start + loc[0] + 1
		s.start = end
		if end < 8 || ValidateAnswer(text[:end]) != nil {
			continue
		}
		select {
		case s.turn.Prefixes <- text[:end]:
			s.count++
		default:
			return
		}
	}
}
