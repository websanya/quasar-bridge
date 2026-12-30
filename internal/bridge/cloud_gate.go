package bridge

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	directive "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
)

const (
	maxCloudRequestBytes = 1 << 20
	maxCloudSessionBytes = 4 << 20
	maxCloudFrames       = 256
	maxCloudMsgIDs       = 64
)

type cloudFrame struct {
	kind websocket.MessageType
	data []byte
}

// A retired synthesis may still send Speak or Close after the provider has
// reused its stream number. Reject it before changing any stream ownership.
func (n *Native) staleSpeakLocked(p *nativeRequest, local bool, e *server.TServerMessage_TEvent) bool {
	if p == nil || e.GetTtsSpeak() == nil {
		return false
	}
	h := e.GetHeader()
	sid := uint32(h.GetStreamId())
	ref := h.GetSubRequestRef()
	expired := p.canceled || p.ctx.Err() != nil
	if local {
		current := p.ttsID == h.GetRefMessageId() || p.ttsID == ref.GetMessageId() || p.ttsID == ref.GetRequestId()
		expired = expired || !current || (p.closedTTS != "" && p.ttsID == p.closedTTS)
	} else if p.local && n.streams[sid] != nil {
		return true
	}
	if !expired {
		return false
	}
	if n.streams[sid] == nil && n.cloudStreams[sid] == nil && n.blocked[sid] == nil {
		n.blocked[sid] = p
		if local {
			for _, id := range []string{h.GetRefMessageId(), ref.GetMessageId(), ref.GetRequestId()} {
				if n.tts[id] == p {
					n.markRetiredLocked(sid, id)
					break
				}
			}
		}
	}
	return true
}

func (n *Native) staleControlLocked(id string, sid uint32) bool {
	prior := n.tts[id]
	if prior == nil {
		if req := n.requests[id]; req != nil {
			return n.streams[sid] != nil && n.streams[sid] != req || n.cloudStreams[sid] != nil && n.cloudStreams[sid] != req
		}
		return false
	}
	return prior.canceled || prior.ctx.Err() != nil || prior.ttsID != id || prior.closedTTS == id ||
		n.streams[sid] != nil && n.streams[sid] != prior || n.cloudStreams[sid] != nil && n.cloudStreams[sid] != prior
}

// holdCloud runs under serverMu. Only output from an identified request or its
// TTS stream is held; recognition, acknowledgments and unrelated frames pass.
func (n *Native) holdCloud(f wire.Frame, kind websocket.MessageType, data []byte) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var p *nativeRequest
	var closeStream uint32
	closing := false
	if f.Server == nil {
		if kind == websocket.MessageBinary && len(data) >= 4 {
			p = n.cloudStreams[binary.BigEndian.Uint32(data)]
		}
	} else if sc := f.Server.GetStreamControl(); sc != nil {
		if n.staleControlLocked(sc.GetMessageId(), uint32(sc.GetStreamId())) {
			return true, nil
		}
		p = n.cloudStreams[uint32(sc.GetStreamId())]
		if sc.GetClose() != nil {
			closeStream = uint32(sc.GetStreamId())
			closing = true
		}
	} else if event := f.Server.GetEvent(); event != nil {
		var isTTS bool
		h := event.GetHeader()
		p, isTTS = n.findEventLocked(f.Kind(), event)
		if n.staleSpeakLocked(p, isTTS, event) {
			return true, nil
		}
		if f.Kind() == "TtsSpeak" {
			// A new speaker owns a reused stream, including local synthesis.
			delete(n.cloudStreams, uint32(h.GetStreamId()))
		}
		if isTTS {
			return false, nil
		}
		switch f.Kind() {
		case "AliceResponse", "DeferredAliceResponse", "TtsSpeak", "TtsTimings":
		default:
			return false, nil
		}
		if p != nil && p.outputPending && !p.canceled {
			var directives []*directive.TDirective
			if response := event.GetAliceResponse(); response != nil {
				directives = response.GetResponse().GetDirectives()
			}
			if response := event.GetDeferredAliceResponse(); response != nil {
				directives = append(directives, response.GetBaseResponse().GetDirectives()...)
				directives = append(directives, response.GetCancelResponse().GetDirectives()...)
			}
			safe := safeCloudOutput(directives)
			if !safe && (p.legacyVins || f.VinsJSON) {
				safe = safeVinsCloudOutput(directives)
			}
			if !safe {
				// Output buffering cannot undo an action already run by the cloud.
				// Abort further local work; actions already run cannot be undone.
				p.canceled = true
				p.cancel()
				n.takeCloudLocked(p, true)
				if n.cancel != nil {
					n.cancel()
				}
				return true, errors.New("early cloud response contains executor directives")
			}
			p.rememberCloudEventLocked(event)
			if f.Kind() == "TtsSpeak" {
				n.cloudStreams[uint32(h.GetStreamId())] = p
			}
		}
	}
	if p == nil || !p.outputPending {
		if closing {
			delete(n.cloudStreams, closeStream)
		}
		return false, nil
	}
	if p.canceled || p.ctx.Err() != nil {
		if event := f.Server.GetEvent(); event.GetTtsSpeak() != nil {
			n.blocked[uint32(event.GetHeader().GetStreamId())] = p
		}
		return true, nil
	}
	if len(p.cloudFrames) >= maxCloudFrames || len(data) > maxCloudRequestBytes-p.cloudBytes || len(data) > maxCloudSessionBytes-n.cloudBytes {
		p.canceled = true
		p.cancel()
		n.takeCloudLocked(p, true)
		if n.cancel != nil {
			n.cancel()
		}
		return true, errors.New("pending cloud response exceeds buffer limit")
	}
	p.cloudFrames = append(p.cloudFrames, cloudFrame{kind: kind, data: bytes.Clone(data)})
	p.cloudBytes += len(data)
	n.cloudBytes += len(data)
	if closing {
		delete(n.cloudStreams, closeStream)
	}
	return true, nil
}

func (p *nativeRequest) rememberCloudEventLocked(event *server.TServerMessage_TEvent) {
	if event == nil {
		return
	}
	for _, cid := range []string{
		event.GetHeader().GetMessageId(),
		event.GetAliceResponse().GetHeader().GetRequestId(),
		event.GetDeferredAliceResponse().GetRequestId(),
	} {
		if cid != "" {
			if p.cloudMsgIDs == nil {
				p.cloudMsgIDs = map[string]bool{}
			}
			if len(p.cloudMsgIDs) < maxCloudMsgIDs || p.cloudMsgIDs[cid] {
				p.cloudMsgIDs[cid] = true
			}
		}
	}
}

// findEventLocked resolves the request an inbound server event belongs to.
// Explicit header references take priority, followed by learned cloud
// message/request IDs, and finally stream ownership for non-TtsSpeak events
// (so a fresh TtsSpeak on a reused stream never inherits a stale owner).
func (n *Native) findEventLocked(kind string, event *server.TServerMessage_TEvent) (*nativeRequest, bool) {
	h := event.GetHeader()
	if p, isTTS := n.findLocked(h); p != nil {
		return p, isTTS
	}
	if h == nil {
		return nil, false
	}
	refID := h.GetRefMessageId()
	reqID := cmp.Or(event.GetAliceResponse().GetHeader().GetRequestId(), event.GetDeferredAliceResponse().GetRequestId())
	if refID != "" || reqID != "" {
		for _, q := range n.requests {
			if refID != "" && q.cloudMsgIDs[refID] {
				return q, false
			}
			if reqID != "" && (q.cloudMsgIDs[reqID] || q.id == reqID || q.request.GetHeader().GetRequestId() == reqID) {
				return q, false
			}
		}
	}
	if h.StreamId != nil && kind != "TtsSpeak" {
		sid := uint32(h.GetStreamId())
		if owner := n.streams[sid]; owner != nil {
			return owner, true
		}
		if owner := n.cloudStreams[sid]; owner != nil {
			return owner, false
		}
		if owner := n.blocked[sid]; owner != nil {
			return owner, false
		}
	}
	return nil, false
}

func (n *Native) hasCloudStreamLocked(p *nativeRequest) bool {
	for _, owner := range n.cloudStreams {
		if owner == p {
			return true
		}
	}
	for _, owner := range n.blocked {
		if owner == p {
			return true
		}
	}
	return false
}

// replayCloud runs under serverMu so fresh incoming output cannot overtake it.
func (n *Native) replayCloud(ctx context.Context, p *nativeRequest, frames []cloudFrame) error {
	for _, frame := range frames {
		decoded := wire.Decode(frame.data, wire.ServerToClient)
		if sc := decoded.Server.GetStreamControl(); sc.GetClose() != nil {
			n.mu.Lock()
			if n.cloudStreams[uint32(sc.GetStreamId())] == p {
				delete(n.cloudStreams, uint32(sc.GetStreamId()))
			}
			n.mu.Unlock()
		}
		if err := n.server(ctx, frame.kind, frame.data); err != nil {
			return err
		}
	}
	return nil
}

// takeCloudLocked releases buffered memory charged to this request.
// cloudMsgIDs persists on p until p expires and leaves n.requests, so late
// cloud frames arriving after local route resolution still resolve to p in
// Native.server() and get dropped instead of leaking downstream.
func (n *Native) takeCloudLocked(p *nativeRequest, block bool) []cloudFrame {
	frames := p.cloudFrames
	p.cloudFrames = nil
	n.cloudBytes -= p.cloudBytes
	p.cloudBytes = 0
	for stream, owner := range n.cloudStreams {
		if owner == p {
			delete(n.cloudStreams, stream)
			if block {
				n.blocked[stream] = p
			}
		}
	}
	return frames
}

func safeCloudOutput(directives []*directive.TDirective) bool {
	for _, d := range directives {
		if d.GetType() != "client_action" {
			return false
		}
		switch d.GetName() {
		case "tts_play_placeholder", "draw_animation_directive":
		default:
			return false
		}
	}
	return true
}
