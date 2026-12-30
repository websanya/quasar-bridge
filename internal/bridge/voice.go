package bridge

import (
	"context"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"strings"
	"time"
)

// Speech features do not select the wire encoding. Plum always uses binary AAPI.
func (p *nativeRequest) stationSpeech() bool { return p.legacyVins || p.plumVoice }

func (n *Native) prepareVoice(p *nativeRequest, route string) {
	if n.VoiceModel == nil || route != "llm" || !p.stationSpeech() || !p.gated {
		return
	}
	model := n.VoiceModel()
	n.mu.Lock()
	p.voice = &llm.VoiceTurn{RequestTag: requestTag(p.id), Model: model, Prefixes: make(chan string, 5)}
	if n.measure != nil {
		p.voice.ToolError = func(class string, d time.Duration) { n.measure(p.id, "tool", class, d) }
	}
	if !p.isText {
		p.voice.SearchStarted = make(chan struct{}, 1)
	}
	n.mu.Unlock()
}

// The opt-in is bound to the ChatGPT transport. Never speak arbitrary model
// IDs from configuration as TTS markup.
func (p *nativeRequest) speakerName() string {
	if strings.HasPrefix(strings.ToLower(p.voice.Model), "gpt-") {
		return "Чат Джи Пи Ти"
	}
	return "нейросеть"
}
func (p *nativeRequest) modelSpeech(text string) string {
	if !p.introduced {
		text = "Отвечает " + p.speakerName() + ". " + text
		p.introduced = true
	}
	if !strings.Contains(text, "<speaker") {
		text = `<speaker voice="zahar">` + text
	}
	return text
}

func (p *nativeRequest) firstSpeech(prefix string) string {
	if p.voice == nil {
		return "а"
	}
	if prefix != "" {
		p.sentPrefix = prefix
		return p.modelSpeech(speechText(prefix))
	}
	if !p.voice.Started.Load() {
		return "Проверяю данные."
	}
	p.introduced = true
	if name := p.speakerName(); name != "нейросеть" {
		return "Ожидаю ответа от " + name + "."
	}
	return "Ожидаю ответа от нейросети."
}

func (n *Native) nextSpeech(p *nativeRequest, partial bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if p.canceled || p.ctx.Err() != nil || p.audioClosed || (p.stationSpeech() && n.listenTurn != p) {
		return context.Canceled
	}
	// Keep the bounded set of retired IDs until request expiry to absorb late events.
	p.ttsID = newID()
	n.tts[p.ttsID] = p
	if partial {
		p.progressTTS = p.ttsID
		p.progressAudioDone = make(chan struct{})
	}
	return nil
}

func (n *Native) speakPrefix(p *nativeRequest, prefix string) error {
	delta, ok := strings.CutPrefix(prefix, p.sentPrefix)
	if !ok || strings.TrimSpace(delta) == "" {
		return nil
	}
	text := p.modelSpeech(speechText(strings.TrimSpace(delta)))
	a, err := n.prepareSpeech(p, text)
	if err != nil {
		return err
	}
	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	case <-p.progressAudioDone:
	}
	p.sentPrefix = prefix
	return n.playNext(p, a, text, true)
}
func (p *nativeRequest) finalSpeech(text, speech string) string {
	if p.voice == nil {
		return speech
	}
	if p.sentPrefix != "" {
		suffix, ok := strings.CutPrefix(text, p.sentPrefix)
		if !ok || strings.TrimSpace(suffix) == "" || !p.voice.Answered.Load() {
			return "Ответ прервался."
		}
		speech = speechText(strings.TrimSpace(suffix))
	}
	if p.voice.Answered.Load() {
		return p.modelSpeech(speech)
	}
	return speech
}
