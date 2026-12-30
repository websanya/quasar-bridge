package bridge

import (
	"log/slog"
	"time"
)

// A new VoiceInput is already a decision by the firmware to yield the
// microphone. Never manufacture a wake-up or interpret music commands here.
func (n *Native) interruptSpeechLocked(p *nativeRequest) string {
	prev := n.listenTurn
	if prev == nil || p.isText || !p.stationSpeech() || prev.isText || !prev.stationSpeech() ||
		prev.speakerScope != p.speakerScope || !prev.local || prev.ttsID == "" {
		return ""
	}
	if prev.duckEnd != nil {
		prev.duckEnd()
	}
	if prev.canceled {
		p.interruptedSpeech = !prev.cancelledAt.IsZero() && time.Since(prev.cancelledAt) < 2*time.Second
		return ""
	}
	if prev.playbackDone {
		return ""
	}
	if prev.audioClosed {
		// The player can still be draining queued packets after stream close.
		p.interruptedSpeech = prev.hasTail()
		if p.interruptedSpeech {
			p.stopSent = n.stopPlayerLocked(prev)
		}
		return ""
	}
	p.interruptedSpeech = true
	prev.canceled = true
	prev.cancel()
	n.takeCloudLocked(prev, true)
	if prev.audioStarted {
		n.abortVinsAudioLocked(prev)
	}
	slog.Info("native_voice_interrupt", "request", requestTag(prev.id), "next", requestTag(p.id))
	if prev.closedTTS == prev.ttsID {
		return ""
	}
	return prev.ttsID
}

func (n *Native) stopSpeech(p *nativeRequest, text string) bool {
	if !p.interruptedSpeech || !p.gated || p.isText || !p.stationSpeech() {
		return false
	}
	switch voiceWords(text) {
	case "стоп", "хватит", "замолчи", "перестань говорить", "хватит говорить":
	default:
		return false
	}
	n.serverMu.Lock()
	defer n.serverMu.Unlock()
	n.mu.Lock()
	if n.listenTurn != p || p.canceled || p.ctx.Err() != nil {
		n.mu.Unlock()
		return true
	}
	p.local = true
	p.outputPending = false
	p.route = "voice_stop"
	if !p.stopSent {
		n.stopPlayerLocked(p)
	}
	n.takeCloudLocked(p, true)
	n.mu.Unlock()
	if e, ok := n.resolver.(*Engine); ok {
		ctx, _, ticket := e.dialogue().Start(p.ctx)
		e.dialogue().TakeInterrupted(ctx, ticket)
	}
	if n.OnRoute != nil {
		n.OnRoute(p.id, p.route)
	}
	err := n.sendCancelMode(p.ctx, p.id, p.legacyVins)
	if err == nil {
		if p.legacyVins {
			err = n.sendVinsResponse(p, "", "", true, false, nil, false)
		} else {
			err = n.replyAAPI(p, "", "", "", true)
		}
	}
	if err != nil {
		p.cancel()
		return true
	}
	slog.Info("native_route", "request", requestTag(p.id), "route", p.route)
	return true
}
