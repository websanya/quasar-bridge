package bridge

import (
	"bytes"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/journal"
)

// Some versions of both protocols collapse recognition errors into a
// generic player error. Confirm them against the firmware's own event,
// never from a missing transcript alone. Do not retain or print log text.
func classifySilence(r journal.Event, id string, emptyAt time.Time, confirm func(string) bool) journal.Event {
	if r.Playback != "error" || r.ErrorClass != "other" || r.PlaybackStarted || r.PlaybackEnded || id == "" || len(id) > 128 || emptyAt.IsZero() {
		return r
	}
	if age := time.Since(emptyAt); age >= 0 && age <= 2*time.Second && confirm(id) {
		r.Playback, r.ErrorClass, r.Reason = "no_speech", "none", "no_speech"
	}
	return r
}

func firmwareNoSpeech(id string) bool {
	const file = "/data/quasar/daemons_logs/maind.log"
	for i := 0; i < 2; i++ {
		current := midiTail(file)
		if len(current) == 0 {
			return false
		}
		if !bytes.Contains(current, []byte("messageId="+id+", requestId=")) {
			current = append(midiTail(file+".1"), current...)
		}
		if matchedSilence(current, id, time.Now()) {
			return true
		}
		if i == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	return false
}

func matchedSilence(data []byte, id string, now time.Time) bool {
	// Look up the input by its exact bridge message id, then use the
	// application request id for the corresponding SDK error.
	var rid string
	for line := range bytes.Lines(data) {
		if bytes.Contains(line, []byte("[VoiceServiceState.cpp:")) {
			_, rest, ok := bytes.Cut(line, []byte("] onStartVoiceInput header = Vins.VoiceInput, messageId="))
			if !ok {
				continue
			}
			message, pair, ok := bytes.Cut(rest, []byte(", requestId="))
			if !ok || string(message) != id {
				continue
			}
			req, _, ok := bytes.Cut(pair, []byte(", "))
			if !ok || len(req) == 0 || len(req) > 128 || rid != "" {
				return false
			}
			rid = string(req)
		}
		if rid == "" || !bytes.Contains(line, []byte("[sdk] [warning] [alice_capability.cpp:")) {
			continue
		}
		head, body, ok := bytes.Cut(line, []byte("] onRecognitionError: "))
		if !ok {
			continue
		}
		token, suffix, ok := bytes.Cut(bytes.TrimSpace(body), []byte(", error="))
		if !ok || string(suffix) != "NoSpeechDetectedError" || (string(token) != "requestId="+rid && string(token) != "reqId='"+rid+"'") {
			continue
		}
		_, rest, ok := bytes.Cut(head, []byte("] ["))
		stamp, _, end := bytes.Cut(rest, []byte("]"))
		if !ok || !end {
			return false
		}
		ts, err := time.Parse("2006-01-02 15:04:05.000", string(stamp))
		return err == nil && !ts.After(now) && now.Sub(ts) <= 2*time.Second
	}
	return false
}

func (p *nativeRequest) silenceEligible() bool {
	return p != nil && !p.canceled && !p.local && !p.ttsStarted && !p.audioStarted && !p.playbackDone && !p.emptyFinalAt.IsZero()
}

// The client and server readers can race. Never hold the session lock
// during file I/O or act on a different generation after confirmation.
func (n *Native) applyPlayback(id string, report journal.Event, confirm func(string) bool) journal.Event {
	n.mu.Lock()
	p := n.requests[id]
	if report.ErrorClass == "other" && p.silenceEligible() {
		at := p.emptyFinalAt
		n.mu.Unlock()
		candidate := classifySilence(report, id, at, confirm)
		n.mu.Lock()
		if n.requests[id] != p {
			n.mu.Unlock()
			return report
		}
		if p.silenceEligible() && p.emptyFinalAt == at {
			report = candidate
		}
	}
	defer n.mu.Unlock()
	if p == nil {
		return report
	}
	if p.canceled && (report.Playback == "no_speech" || report.ErrorClass == "other") {
		report.Playback, report.ErrorClass, report.Reason = "canceled", "canceled", ""
	}
	switch report.Playback {
	case "ended", "error", "canceled", "no_speech":
		p.playbackDone = true
		p.closeSpotLocked()
		if p.duckEnd != nil {
			p.duckEnd()
		}
	}
	return report
}
