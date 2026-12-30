package bridge

import (
	"github.com/skrashevich/quasar-bridge/internal/journal"
	"time"
)

type modelObserverKey struct{}
type modelObserver func(time.Duration)

// Each phase is independent: the model may still be running when audio starts.
func (c *conversation) measure(id, phase, reason string, d time.Duration) {
	e := journal.Event{Event: "timing", Phase: phase, Reason: reason, DurationMS: max(1, d.Milliseconds())}
	if phase == "tool" {
		e.ErrorClass = reason
	}
	c.emit(id, e)
}

// Called with n.mu held. Buffered streams keep their original arrival timestamp.
func (n *Native) synthesisReadyLocked(p *nativeRequest) {
	if n.measure == nil || p.synthesisID == "" || p.ttsID != p.synthesisID || p.ttsID == p.progressTTS {
		return
	}
	at := p.synthesisReady
	if at.IsZero() {
		at = time.Now()
	}
	p.synthesisID = ""
	n.measure(p.id, "synthesis", "", at.Sub(p.synthesisStart))
}
