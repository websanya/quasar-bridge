package bridge

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	directive "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	deferred "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/streaming"
	"google.golang.org/protobuf/encoding/protowire"
)

// Leave time for the final synthesis even if a model or its tools time out.
func (p *nativeRequest) workContext(route string) (context.Context, context.CancelFunc) {
	ctx := p.ctx
	if p.voice != nil {
		ctx = llm.WithVoice(ctx, p.voice)
	}
	if deadline, ok := p.ctx.Deadline(); ok && p.stationSpeech() && p.gated && route == "llm" {
		return context.WithDeadline(ctx, deadline.Add(-15*time.Second))
	}
	return ctx, func() {}
}

const searchCue = "Проверяю в интернете."

// progress starts only after the executor is known. Stop joins the pump so no
// partial can race with the final answer or continue after cancellation.
func (n *Native) progress(p *nativeRequest) func() {
	return n.startProgress(p, false)
}

const mediaCue = "Секунду, пожалуйста."

func (n *Native) startProgress(p *nativeRequest, media bool) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	n.wg.Go(func() {
		defer close(done)
		delay := n.ProgressAfter
		if media {
			// Reserve the dialog before the 15 s firmware deadline, even
			// when the music endpoint is still preparing its stream.
			delay = min(3*delay, 4*time.Second)
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		var prefixes <-chan string
		var searching <-chan struct{}
		if p.voice != nil {
			prefixes = p.voice.Prefixes
			searching = p.voice.SearchStarted
		}
		var first string
		searchFirst := false
		select {
		case <-stop:
			return
		case <-p.ctx.Done():
			return
		case <-searching:
			searchFirst = true
			searching = nil
		case first = <-prefixes:
		case <-timer.C:
			select {
			case <-searching:
				searchFirst = true
				searching = nil
			case first = <-prefixes:
			default:
			}
		}
		select {
		case <-stop:
			return
		default:
		}
		n.mu.Lock()
		if p.canceled || p.ctx.Err() != nil {
			n.mu.Unlock()
			return
		}
		if p.stationSpeech() && n.listenTurn != p {
			n.mu.Unlock()
			p.cancel()
			return
		}
		p.local = true
		p.mediaProgress = media
		p.streaming = true
		p.responseID = newID()
		if p.ttsID == "" {
			p.ttsID = newID()
		}
		p.progressTTS = p.ttsID
		p.progressAudioDone = make(chan struct{})
		n.tts[p.ttsID] = p
		n.mu.Unlock()
		if p.gated {
			if n.sendCancelMode(p.ctx, p.id, p.legacyVins) != nil {
				p.cancel()
				return
			}
		} else {
			if n.ack(p) != nil {
				p.cancel()
				return
			}
		}
		speech := searchCue
		if media {
			speech = mediaCue
		} else if !searchFirst {
			speech = p.firstSpeech(first)
		}
		if n.beginDeferred(p, speech) != nil {
			p.cancel()
			return
		}
		slog.Info("native_progress_started", "request", requestTag(p.id))
		interval := n.ProgressInterval
		if interval <= 0 {
			interval = 4 * time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var pending string
		var searchPending bool
		var ready <-chan struct{}
		for {
			select {
			case <-stop:
				return
			case <-p.ctx.Done():
				return
			case <-searching:
				searching = nil
				if p.sentPrefix == "" && pending == "" {
					searchPending = true
					ready = p.progressAudioDone
				}
			case pending = <-prefixes:
				searchPending = false
				if err := n.speakPrefix(p, pending); err != nil {
					p.cancel()
					return
				}
				ready = nil
			case <-ready:
				select {
				case <-stop:
					return
				default:
				}
				if searchPending {
					if n.nextSpeech(p, true) != nil || n.synthesize(p, searchCue) != nil {
						p.cancel()
						return
					}
					searchPending = false
				}
				ready = nil
			case <-ticker.C:
				if err := n.deferredPart(p, "", "", false); err != nil {
					p.cancel()
					return
				}
			}
		}
	})
	return func() { close(stop); <-done }
}
func (p *nativeRequest) applicationID() string {
	if id := p.request.GetHeader().GetRequestId(); id != "" {
		return id
	}
	return p.id
}
func (n *Native) beginDeferred(p *nativeRequest, speech string) error {
	if err := n.sendDeferredStart(p); err != nil {
		return err
	}
	if err := n.deferredPart(p, "", "", false); err != nil {
		return err
	}
	return n.synthesize(p, speech)
}
func (n *Native) sendDeferredStart(p *nativeRequest) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.listenTurn != p || p.ctx.Err() != nil {
		return context.Canceled
	}
	if p.legacyVins {
		// Legacy firmware can latch this flag from the initial envelope. Only
		// arm it early when the resolver cannot switch to media or an action.
		listen := n.ShouldListen && p.listenOnStreamStart && !p.silentPlaybackLocked() && reply.ListeningAllowed(p.ctx)
		return n.sendVinsResponse(p, "", "", false, listen, nil, true)
	}
	r := &response.TAliceResponseProto{Header: &response.TAliceResponseProto_THeader{RequestId: new(p.applicationID()), ResponseId: new(p.responseID), DialogId: new(p.request.GetHeader().GetDialogId()), SequenceNumber: new(p.request.GetHeader().GetSequenceNumber())}, VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{HasVoiceResponse: true, OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new("")}}, Response: &response.TAliceResponseProto_TResponse{IsStreaming: true, Directives: []*directive.TDirective{{Type: "client_action", Name: "tts_play_placeholder"}}}}
	// Station schedules post-speech listening from the initial stream envelope.
	r.VoiceResponse.ShouldListen = n.ShouldListen && p.listenOnStreamStart && !p.silentPlaybackLocked() && reply.ListeningAllowed(p.ctx)
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_AliceResponse{AliceResponse: r}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	if err := n.down(p.ctx, websocket.MessageBinary, b); err != nil {
		return err
	}
	if r.VoiceResponse.ShouldListen {
		n.stopListenAbort = context.AfterFunc(p.ctx, func() {
			n.mu.Lock()
			defer n.mu.Unlock()
			n.abortListenLocked(p)
		})
	}
	return nil
}
func (n *Native) deferredPart(p *nativeRequest, text, voice string, last bool) error {
	if err := p.ctx.Err(); err != nil {
		return err
	}
	base := &deferred.TDeferedAliceResponseProto_TBaseResponse{}
	if last {
		silentPlayback := n.hasSilentPlayback(p)
		base.ShouldListen = n.ShouldListen && !silentPlayback && reply.ListeningAllowed(p.ctx)
		if silentPlayback {
			voice = ""
		}
		base.Directives = n.takeSound(p)
	}
	if text != "" {
		base.Text = new(text)
	}
	if err := n.writeDeferredPart(p, base, voice, last); err != nil {
		return err
	}
	n.captureDelivered(p, text, last, len(base.Directives) > 0, true)
	return nil
}
func (n *Native) writeDeferredPart(p *nativeRequest, base *deferred.TDeferedAliceResponseProto_TBaseResponse, voice string, last bool) error {
	p.partial++
	// Older Station SDKs still consume reserved field 2 (Voice), separately
	// from Text. Observed cloud responses send speech deltas here.
	unknown := protowire.AppendTag(nil, 2, protowire.BytesType)
	unknown = protowire.AppendString(unknown, voice)
	base.ProtoReflect().SetUnknown(unknown)
	r := &deferred.TDeferedAliceResponseProto{RequestId: p.applicationID(), ResponsePartialNum: p.partial, IsLast: last, TDeferredResponse: &deferred.TDeferedAliceResponseProto_BaseResponse{BaseResponse: base}}
	// UniProxyRequest on factory-7 consumes a base64 protobuf string.
	if p.legacyVins {
		data, err := proto.Marshal(r)
		if err != nil {
			return err
		}
		return n.sendVinsDirective(p, "DeferredAliceResponse", map[string]any{"serialized_response": base64.StdEncoding.EncodeToString(data)})
	}
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_DeferredAliceResponse{DeferredAliceResponse: r}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.down(p.ctx, websocket.MessageBinary, b)
}
func (n *Native) finishDeferred(p *nativeRequest, text, voice, speech string) error {
	silentPlayback := n.hasSilentPlayback(p)
	var a *nextAudio
	if !silentPlayback && reply.ListeningAllowed(p.ctx) {
		var err error
		a, err = n.prepareSpeech(p, speech)
		if err != nil {
			return err
		}
	}
	select {
	case <-p.ctx.Done():
		return p.ctx.Err()
	case <-p.progressAudioDone:
	}
	if silentPlayback || !reply.ListeningAllowed(p.ctx) {
		if err := n.revokeMediaListen(p); err != nil {
			return err
		}
	}
	if silentPlayback {
		if err := n.finishSilentAudio(p); err != nil {
			return err
		}
		return n.deferredPart(p, text, voice, true)
	}
	if err := n.deferredPart(p, text, voice, true); err != nil {
		return err
	}
	return n.playNext(p, a, speech, false)
}

// Content audio must start after the silent Dialog player releases its focus.
func (n *Native) finishSilentAudio(p *nativeRequest) error {
	n.mu.Lock()
	if p.audioClosed || p.ctx.Err() != nil {
		n.mu.Unlock()
		return context.Canceled
	}
	p.audioClosed = true
	p.audioWaiting = false
	end := p.audio.finishSilence()
	streamID := p.audioStream
	n.mu.Unlock()
	if err := n.down(p.ctx, websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, streamID), end...)); err != nil {
		return err
	}
	m := &server.TServerMessage{Message: &server.TServerMessage_StreamControl{StreamControl: &stream.TStreamControl{MessageId: p.id, StreamId: int64(streamID), Action: &stream.TStreamControl_Close{Close: &stream.TStreamControl_TActionClose{}}}}}
	if p.legacyVins {
		b, err := (wire.Frame{Server: m, VinsJSON: true}).Marshal()
		if err != nil {
			return err
		}
		return n.down(p.ctx, websocket.MessageText, b)
	}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.down(p.ctx, websocket.MessageBinary, b)
}

// Called under n.mu after the first synthesized segment closes. Keep the audio
// alive through final TTS synthesis, until its TtsSpeak starts the next segment.
func (n *Native) waitAudio(p *nativeRequest) {
	source := p.audio.source
	n.wg.Go(func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-p.ctx.Done():
				return
			case <-ticker.C:
				n.mu.Lock()
				if p.canceled || !p.audioWaiting || p.audio.source != source {
					n.mu.Unlock()
					return
				}
				// Do not queue keepalives behind speech already buffered at the player.
				now := time.Now()
				// Allow timer jitter between adjacent 100 ms silent packets.
				if p.playUntil.After(now.Add(10*time.Millisecond)) || (p.spot != nil && p.spot.ctx.Err() == nil) {
					n.mu.Unlock()
					continue
				}
				before := p.audio.granule
				b := append(binary.BigEndian.AppendUint32(nil, p.audioStream), p.audio.silence()...)
				err := n.down(p.ctx, websocket.MessageBinary, b)
				if err == nil {
					if p.playUntil.Before(now) {
						p.playUntil = now
					}
					p.playUntil = p.playUntil.Add(time.Duration(p.audio.granule-before) * time.Second / 48000)
				}
				n.mu.Unlock()
				if err != nil {
					p.cancel()
					return
				}
			}
		}
	})
}

// Once TTS has opened the player's stream, an aborted turn also needs a
// terminal control frame. Never close a newer player's reused stream ID.
func (n *Native) abortVinsAudioLocked(p *nativeRequest) {
	if p.audioClosed || n.ctx.Err() != nil || (n.listenTurn != nil && n.listenTurn != p) {
		return
	}
	if owner := n.streams[p.audioStream]; owner != nil && owner != p {
		return
	}
	if n.cloudStreams[p.audioStream] != nil {
		return
	}
	p.canceled = true
	p.audioClosed = true
	p.audioWaiting = false
	ctx, cancel := context.WithTimeout(n.ctx, time.Second)
	defer cancel()
	if len(p.audio.head) > 0 {
		end := append(binary.BigEndian.AppendUint32(nil, p.audioStream), p.audio.finishSilence()...)
		_ = n.down(ctx, websocket.MessageBinary, end)
	}
	msg := &stream.TStreamControl{MessageId: p.id, StreamId: int64(p.audioStream), Action: &stream.TStreamControl_Close{Close: &stream.TStreamControl_TActionClose{}}}
	frame := wire.Frame{Server: &server.TServerMessage{Message: &server.TServerMessage_StreamControl{StreamControl: msg}}, VinsJSON: p.legacyVins}
	kind := websocket.MessageText
	if !p.legacyVins {
		frame.Prefix = []byte("AAPI")
		kind = websocket.MessageBinary
	}
	b, err := frame.Marshal()
	if err == nil {
		_ = n.down(ctx, kind, b)
	}
}
