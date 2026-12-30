package bridge

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

// One speculative synthesis per connection, only for committed speech. A
// search delta is never eligible. Server receives may interleave both streams.
type nextAudio struct {
	started, ready           time.Time
	owner                    *nativeRequest
	id                       string
	sid                      uint32
	opened, closed, fallback bool
	frames                   []cloudFrame
	bytes                    int
}

func (n *Native) retireAheadLocked(p *nativeRequest) string {
	a := n.ahead
	if a == nil || a.owner != p {
		return ""
	}
	n.ahead = nil
	if a.opened && !a.closed && n.streams[a.sid] == nil && n.cloudStreams[a.sid] == nil {
		n.blocked[a.sid] = p
		n.markRetiredLocked(a.sid, a.id)
	}
	if a.closed {
		return ""
	}
	return a.id
}

func (n *Native) markRetiredLocked(sid uint32, id string) {
	if n.retired == nil {
		n.retired = make(map[uint32]string)
	}
	n.retired[sid] = id
}

// Called under serverMu before the ordinary late/retired synthesis filters.
func (n *Native) holdAhead(f wire.Frame, k websocket.MessageType, data []byte) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if sc := f.Server.GetStreamControl(); sc != nil && sc.GetClose() != nil && sc.GetMessageId() != "" {
		sid := uint32(sc.GetStreamId())
		if n.retired[sid] == sc.GetMessageId() {
			delete(n.retired, sid)
			if owner := n.tts[sc.GetMessageId()]; owner != nil && n.blocked[sid] == owner && n.streams[sid] == nil && n.cloudStreams[sid] == nil {
				delete(n.blocked, sid)
			}
			return true, nil
		}
	}
	a := n.ahead
	if a == nil {
		return false, nil
	}
	if a.owner.canceled || a.owner.ctx.Err() != nil {
		n.retireAheadLocked(a.owner)
		return false, nil
	}
	fallback := func() (bool, error) {
		a.fallback = true
		a.frames = nil
		return true, nil
	}
	invalid := func() (bool, error) {
		a.owner.cancel()
		n.retireAheadLocked(a.owner)
		return true, errors.New("invalid or oversized queued synthesis")
	}
	switch {
	case f.Server == nil:
		if !a.opened || k != websocket.MessageBinary || len(data) < 4 || binary.BigEndian.Uint32(data) != a.sid {
			return false, nil
		}
		if a.closed {
			return n.streams[a.sid] == nil && n.cloudStreams[a.sid] == nil, nil
		}
	case f.Server.GetStreamControl() != nil:
		sc := f.Server.GetStreamControl()
		if sc.GetMessageId() != a.id {
			return false, nil
		}
		if a.closed {
			return true, nil
		}
		if !a.opened || sc.GetStreamId() != int64(a.sid) {
			return invalid()
		}
		if sc.GetClose() != nil {
			a.closed = true
			if sc.GetClose().GetReason() != 0 {
				return fallback()
			}
		}
	default:
		e := f.Server.GetEvent()
		h := e.GetHeader()
		ref := h.GetSubRequestRef()
		sid := uint32(h.GetStreamId())
		if h.GetRefMessageId() != a.id && ref.GetMessageId() != a.id && ref.GetRequestId() != a.id {
			if a.opened && e.GetTtsSpeak() != nil && sid == a.sid {
				if !a.closed {
					return invalid()
				}
				// Even an untracked pass-through player can reuse this ID.
				// Relinquish it before its first binary packet arrives.
				a.fallback = true
				a.opened = false
				a.frames = nil
			}
			return false, nil
		}
		if e.GetEventException() != nil {
			return fallback()
		}
		if e.GetTtsSpeak() == nil {
			return true, nil
		}
		if a.opened || sid == 0 || int64(sid) != h.GetStreamId() || n.streams[sid] != nil || n.cloudStreams[sid] != nil || n.blocked[sid] != nil || e.GetTtsSpeak().GetFormat() != "audio/opus" {
			return invalid()
		}
		a.sid = sid
		a.opened = true
		a.ready = time.Now()
	}
	if a.fallback || len(a.frames) >= 256 || len(data) > 512*1024-a.bytes {
		return fallback()
	}
	a.frames = append(a.frames, cloudFrame{kind: k, data: append([]byte(nil), data...)})
	a.bytes += len(data)
	return true, nil
}

// Start the next TTS before the preceding close. No early frame may reach
// the player or replace the current stream's ID. n.mu protects both slots.
func (n *Native) prepareSpeech(p *nativeRequest, text string) (*nextAudio, error) {
	if !p.stationSpeech() || p.voice == nil || p.isText || p.inputWhisper {
		return nil, nil
	}
	n.mu.Lock()
	if p.canceled || p.ctx.Err() != nil || n.listenTurn != p || p.audioClosed {
		n.mu.Unlock()
		return nil, context.Canceled
	}
	if n.ahead != nil || p.audioWaiting {
		n.mu.Unlock()
		return nil, nil
	}
	a := &nextAudio{owner: p, id: newID(), started: time.Now()}
	n.ahead = a
	n.tts[a.id] = p
	n.mu.Unlock()
	err := n.generateSpeech(p, a.id, text)
	if err != nil {
		n.mu.Lock()
		n.retireAheadLocked(p)
		n.mu.Unlock()
		return nil, err
	}
	slog.Info("native_tts_prefetch", "request", requestTag(p.id))
	return a, nil
}

func (n *Native) playNext(p *nativeRequest, a *nextAudio, text string, partial bool) error {
	if a == nil {
		if err := n.nextSpeech(p, partial); err != nil {
			return err
		}
		return n.synthesize(p, text)
	}
	n.serverMu.Lock()
	n.mu.Lock()
	if n.ahead != a || n.listenTurn != p || p.canceled || p.ctx.Err() != nil || p.audioClosed || !p.audioWaiting {
		n.retireAheadLocked(p)
		n.mu.Unlock()
		n.serverMu.Unlock()
		return context.Canceled
	}
	if a.fallback || a.closed && (n.streams[a.sid] != nil || n.cloudStreams[a.sid] != nil || n.blocked[a.sid] != nil) {
		id := n.retireAheadLocked(p)
		n.mu.Unlock()
		n.serverMu.Unlock()
		if id != "" {
			_ = n.sendCancelMode(p.ctx, id, p.legacyVins)
		}
		slog.Info("native_prefetch_retry", "request", requestTag(p.id))
		return n.playNext(p, nil, text, partial)
	}
	defer n.serverMu.Unlock()
	// A canceled replay must not expose previously buffered raw frames.
	if a.opened && !a.closed {
		n.blocked[a.sid] = p
		n.markRetiredLocked(a.sid, a.id)
	}
	n.ahead = nil
	p.ttsID = a.id
	if !partial && n.measure != nil {
		p.synthesisID, p.synthesisStart, p.synthesisReady = a.id, a.started, a.ready
	}
	if partial || p.voice.Answered.Load() {
		p.modelTTS = a.id
	}
	if partial {
		p.progressTTS = a.id
		p.progressAudioDone = make(chan struct{})
	}
	n.mu.Unlock()
	for _, f := range a.frames {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		if err := n.server(p.ctx, f.kind, f.data); err != nil {
			return err
		}
	}
	return nil
}
