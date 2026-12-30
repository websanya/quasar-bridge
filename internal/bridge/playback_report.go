package bridge

import (
	"crypto/sha256"
	"strconv"
	"strings"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	stat "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/request_stat"
)

// An early legacy listen request cannot be revoked using the AAPI push.
// Restrict it to the plain model path. Tool-capable calls only set the final flag.
func earlyVoiceListen(resolver Resolver, p *nativeRequest, d RouteDecision, text string) bool {
	e, ok := resolver.(*Engine)
	if !ok || !e.PreferLLM || e.LLM == nil || p.isText || d.Route != "llm" {
		return false
	}
	switch d.Source {
	case "dialogue_resume", "conversation", "explanation", "dialogue", "panel_preference":
		return plainQuestion(d, text, e.dialogue().View(p.ctx).Messages)
	}
	return false
}

func conversationSpeaker(req *request.TAliceRequestProto) string {
	if id := req.GetApplication().GetDeviceId(); id != "" {
		return journalID("device:" + id)
	}
	if id := req.GetApplication().GetUuid(); id != "" {
		return journalID("uuid:" + id)
	}
	return "" // connection scoped
}
func voiceSource(req *request.TAliceRequestProto) string {
	s := req.GetEventSource().GetEvent().String()
	switch s {
	case "AutoListen", "LazyAutoListen", "Spotter":
		return s
	}
	return "unknown"
}

func playbackReport(s *stat.TRequestStat) journal.Event {
	r := journal.Event{Event: "playback", Kind: "RequestStat", Playback: "unknown", ErrorClass: "none"}
	t := s.GetTimestamps()
	reported := func(v string) bool { n, err := strconv.ParseUint(v, 10, 64); return err == nil && n > 0 }
	r.PlaybackStarted = reported(t.GetOnSoundPlayerBeginTime()) || reported(t.GetOnPlayerBegin())
	r.PlaybackEnded = reported(t.GetOnSoundPlayerEndTime()) || reported(t.GetOnPlayerEnd())
	raw := strings.ToLower(s.GetError())
	switch {
	case strings.Contains(raw, "cancel"):
		r.Playback, r.ErrorClass = "canceled", "canceled"
	case strings.Contains(raw, "timeout") || strings.Contains(raw, "timed out") || strings.Contains(raw, "deadline"):
		r.Playback, r.ErrorClass = "error", "timeout"
	case wire.IsNoSpeech(raw) && !r.PlaybackStarted && !r.PlaybackEnded:
		r.Playback = "no_speech"
		r.Reason = "no_speech"
	case raw != "":
		r.Playback, r.ErrorClass = "error", "other"
	case r.PlaybackEnded:
		r.Playback = "ended"
	case r.PlaybackStarted:
		r.Playback = "started"
	}
	return r
}

const playbackWindow = 10 * time.Minute

func (c *conversation) bindAliasLocked(alias, id string) {
	if alias == "" || id == "" || c.turns[id].start.IsZero() {
		return
	}
	if t, direct := c.turns[alias]; direct && alias != id {
		// Even a full alias table must not turn a collision into a direct match.
		t.ambiguousID = true
		c.turns[alias] = t
	}
	prior, seen := c.aliases[alias]
	if seen && prior != id {
		c.aliases[alias] = ""
		if c.ambiguous == nil {
			c.ambiguous = make(map[string]time.Time)
		}
		c.ambiguous[alias] = time.Now()
	} else if !seen && len(c.aliases) < 256 {
		c.aliases[alias] = id
	} else if !seen && c.turns[alias].start.IsZero() {
		// A dropped alias can become a direct ID later. Bound the overflow
		// metadata and prefer losing uncertain evidence to a false match.
		if c.dropped == nil {
			c.dropped = new([256]time.Time)
		}
		c.dropped[sha256.Sum256([]byte(alias))[0]] = time.Now().Add(playbackWindow)
	}
}

func (c *conversation) resolveTurnLocked(id string) string {
	if c.turns[id].ambiguousID || (c.dropped != nil && time.Now().Before(c.dropped[sha256.Sum256([]byte(id))[0]])) {
		return ""
	}
	if alias, ok := c.aliases[id]; ok {
		if _, direct := c.turns[id]; direct && alias != id {
			return ""
		}
		return alias
	}
	return id
}

func (c *conversation) playback(s *stat.TRequestStat) {
	report := playbackReport(s)
	c.mu.Lock()
	id := c.resolveTurnLocked(s.GetRequestMessageId())
	t, ok := c.turns[id]
	if !ok || id == "" || time.Since(t.start) > playbackWindow {
		c.mu.Unlock()
		return
	}
	if report.ErrorClass == "other" && !t.emptyFinalAt.IsZero() && !t.cancelled && !t.delivered && t.playback == "" {
		c.mu.Unlock()
		candidate := classifySilence(report, id, t.emptyFinalAt, firmwareNoSpeech)
		c.mu.Lock()
		current, exists := c.turns[id]
		if !exists || current.start != t.start || c.resolveTurnLocked(s.GetRequestMessageId()) != id {
			c.mu.Unlock()
			return
		}
		if current.emptyFinalAt == t.emptyFinalAt && !current.cancelled && !current.delivered && current.playback == "" {
			report = candidate
		}
		t = current
	}
	if t.cancelled {
		report.Reason = ""
		report.Playback, report.ErrorClass = "canceled", "canceled"
	}
	// A duplicate or weaker late report cannot turn an end into a start.
	if t.playback == report.Playback || (t.playback != "" && report.Playback == "unknown") ||
		t.playback == "ended" || t.playback == "canceled" || t.playback == "error" && report.Playback != "canceled" {
		c.mu.Unlock()
		return
	}
	t.playback = report.Playback
	c.turns[id] = t
	c.mu.Unlock()
	report.Request = journalID(id)
	report.Session = c.id
	report.Route = t.route
	report.ElapsedMS = time.Since(t.start).Milliseconds()
	c.writer.Record(report)
}
