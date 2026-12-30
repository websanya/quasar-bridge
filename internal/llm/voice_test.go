package llm

import (
	"strings"
	"testing"
)

func TestEarlySentencesOnlyFromFinalText(t *testing.T) {
	v := &VoiceTurn{Prefixes: make(chan string, 1)}
	stream := `data: {"type":"response.output_item.added","output_index":0,"item":{"role":"assistant","type":"message","phase":"commentary"}}

data: {"type":"response.output_text.delta","output_index":0,"delta":"Hidden content. Never."}

data: {"type":"response.output_item.added","output_index":1,"item":{"role":"assistant","type":"message","phase":"final_answer"}}

data: {"type":"response.output_text.delta","output_index":1,"delta":"Значение 3.14. "}

data: {"type":"response.output_text.delta","output_index":1,"delta":"Вторая фраза. Третья."}

data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Never."}]},{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"Значение 3.14. Вторая фраза. Третья."}]}]}}

`
	raw, err := readSpeechStream(strings.NewReader(stream), &speechStream{turn: v})
	if err != nil {
		t.Fatal(err)
	}
	m, err := parseResponse(raw)
	if err != nil || m.Content != "Значение 3.14. Вторая фраза. Третья." || len(v.Prefixes) != 1 || <-v.Prefixes != "Значение 3.14." {
		t.Fatal("wrong prefix or terminal response", m.Content, err)
	}
	for _, part := range []string{`{"type":"function_call"}`, `{"type":"reasoning"}`, `{"type":"message","role":"assistant","phase":"analysis"}`} {
		s := &speechStream{turn: v}
		s.item(new(0), []byte(part))
		s.delta(new(0), []byte(`"Secret text. Next."`))
		if len(v.Prefixes) > 0 {
			t.Fatal("non-final text escaped")
		}
	}
	s := &speechStream{turn: v}
	s.item(new(0), []byte(`{"type":"message","role":"assistant"}`))
	s.delta(new(0), []byte(`"<speaker>Payload. Now."`))
	if len(v.Prefixes) > 0 {
		t.Fatal("markup escaped")
	}
}
