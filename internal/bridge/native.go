package bridge

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	asrcommon "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
	cancellation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/cancel_request"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	continuation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/continue_request"
	ack "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/input_start_ack"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	tts "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_generate"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	"google.golang.org/protobuf/proto"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/sound"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

type Resolution struct {
	Route  string
	Answer string
	speech string // Optional TTS text with markup, separate from the displayed answer.
}
type Resolver interface {
	Resolve(context.Context, string) (Resolution, error)
}
type RoutedResolver interface {
	Decide(context.Context, string) RouteDecision
	ResolveDecision(context.Context, string, RouteDecision) (Resolution, error)
}
type FallbackResolver interface {
	Fallback(context.Context, string) (Resolution, error)
}

type nativeRequest struct {
	synthesisID                     string
	synthesisStart, synthesisReady  time.Time
	speechSamples                   uint64
	duckEnd                         context.CancelFunc
	speakerScope                    string
	interruptedSpeech, playbackDone bool
	stopSent                        bool
	received                        time.Time
	emptyFinalAt                    time.Time
	playUntil, cancelledAt          time.Time
	closedTTS                       string
	voice                           *llm.VoiceTurn
	sentPrefix                      string
	introduced                      bool
	audioInput                      []byte
	audioInputDone                  bool
	inputWhisper                    bool
	streaming                       bool
	listenOnStreamStart             bool
	partial                         uint32
	responseID                      string
	final                           bool
	aggregateSeen                   bool
	aggregateFinalSeen              bool
	header                          *header.TEventHeader
	isText                          bool
	ttsStarted                      bool
	gated                           bool
	input                           []byte
	inputKind                       websocket.MessageType
	id                              string
	request                         *request.TAliceRequestProto
	text                            string
	route                           string
	nativeTimer                     bool
	ctx                             context.Context
	cancel                          context.CancelFunc
	started, canceled, local, cloud bool
	outputPending                   bool
	cloudFrames                     []cloudFrame
	cloudMsgIDs                     map[string]bool
	cloudBytes                      int
	continuation                    []byte
	continuationKind                websocket.MessageType
	clientApproval                  bool
	legacyVins                      bool
	plumVoice                       bool
	ttsID                           string
	progressTTS                     string
	progressLine, progressLineID    string
	mediaProgress                   bool
	markedTTS                       bool // <speaker> can produce chained Opus streams.
	audio                           oggSpeech
	audioIsProgress                 bool
	audioClosed                     bool
	audioStarted                    bool
	modelTTS                        string
	spot                            *stopWindow
	spotFailed                      bool
	audioStream                     uint32
	audioWaiting                    bool
	progressAudioDone               chan struct{}
	soundRequest                    *sound.Request
	soundDirective                  *soundDirective
	soundSealed                     bool
	expires                         *time.Timer
}
type Native struct {
	speaking         func(time.Time) bool
	ahead            *nextAudio
	retired          map[uint32]string
	AdaptiveSpeech   bool
	plumSpeech       bool
	listenStop       func(context.Context) (bool, error)
	stopTTS          func(context.Context) error
	VoiceModel       func() string
	connectionScope  string
	ctx              context.Context
	cancel           context.CancelFunc
	up, down         Sender
	resolver         Resolver
	mu               sync.Mutex
	listenTurn       *nativeRequest // Most recently accepted input on this speaker connection.
	stopListenAbort  func() bool    // Non-nil only after this turn actually sent ShouldListen.
	serverMu         sync.Mutex     // Orders inbound output and pending response replay.
	requests         map[string]*nativeRequest
	tts              map[string]*nativeRequest
	streams          map[uint32]*nativeRequest
	blocked          map[uint32]*nativeRequest
	cloudStreams     map[uint32]*nativeRequest
	cloudBytes       int
	wg               sync.WaitGroup
	OnRoute          func(id, route string)
	measure          func(string, string, string, time.Duration)
	onProgress       func(string, string)
	GateText         bool
	ShouldListen     bool
	DecisionDelay    time.Duration
	ProgressAfter    time.Duration
	ProgressInterval time.Duration
}

func NewNative(ctx context.Context, up, down Sender, resolver Resolver) *Native {
	ctx, cancel := context.WithCancel(ctx)
	return &Native{connectionScope: newID(), ctx: ctx, cancel: cancel, up: up, down: down, resolver: resolver, ShouldListen: true, requests: map[string]*nativeRequest{}, tts: map[string]*nativeRequest{}, streams: map[uint32]*nativeRequest{}, blocked: map[uint32]*nativeRequest{}, cloudStreams: map[uint32]*nativeRequest{}}
}
func (n *Native) Close() {
	n.cancel()
	n.mu.Lock()
	n.disarmListenLocked()
	n.listenTurn = nil
	for _, p := range n.requests {
		p.canceled = true
		p.cancel()
		p.expires.Stop()
		n.takeCloudLocked(p, false)
	}
	n.mu.Unlock()
	n.wg.Wait()
}
func (n *Native) Client(ctx context.Context, k websocket.MessageType, data []byte) error {
	if err := n.ctx.Err(); err != nil {
		return err
	}
	if k == websocket.MessageBinary {
		n.collectWhisperAudio(data)
	}
	f := wire.Decode(data, wire.ClientToServer)
	if f.Client == nil || f.Client.GetEvent() == nil {
		return n.up(ctx, k, data)
	}
	e := f.Client.GetEvent()
	if stat := e.GetRequestStat(); stat != nil {
		report := n.applyPlayback(stat.GetRequestMessageId(), playbackReport(stat), firmwareNoSpeech)
		slog.Info("native_playback_status", "request", requestTag(stat.GetRequestMessageId()), "error_class", report.ErrorClass, "playback_reported", report.PlaybackStarted, "finished_reported", report.PlaybackEnded, "status", report.Playback)

	}
	var req *request.TAliceRequestProto
	switch f.Kind() {
	case "TextInput":
		req = e.GetTextInput()
	case "VoiceInput":
		req = e.GetVoiceInput()
	case "SpeechInput":
		req = e.GetSpeechInput()
	}
	if req != nil && f.Kind() == "TextInput" && strings.TrimSpace(req.GetRequest().GetEvent().GetText()) == "" {
		return n.up(ctx, k, data)
	}
	if req != nil {
		id := e.GetHeader().GetMessageId()
		if id == "" {
			return n.up(ctx, k, data)
		}
		scope := "connection:" + n.connectionScope
		if id := req.GetApplication().GetDeviceId(); id != "" {
			scope = "device:" + id
		} else if id := req.GetApplication().GetUuid(); id != "" {
			scope = "uuid:" + id
		}
		pctx, cancel := context.WithTimeout(dialogue.WithSpeaker(n.ctx, scope), 90*time.Second)
		if tag := req.GetEventSource().GetId(); e.GetVoiceInput() != nil && tag != "" {
			pctx = context.WithValue(pctx, wakewordTagKey{}, tag)
		}
		pctx = reply.WithPolicy(context.WithValue(pctx, nativeTurnKey{}, true))
		playerState := nativePlaybackState(req)
		pctx = sound.WithPlaybackState(pctx, playerState)
		slog.Info("native_player_state", "request", requestTag(id), "present", playerState.Present, "player_state", playerState.PlayerState, "offset_known", playerState.OffsetKnown, "offset_ms", playerState.OffsetMS, "has_stream", playerState.StreamID != "", "stream_tag", requestTag(playerState.StreamID))
		p := &nativeRequest{id: id, received: time.Now(), speakerScope: scope, request: proto.Clone(req).(*request.TAliceRequestProto), text: req.GetRequest().GetEvent().GetText(), ctx: pctx, cancel: cancel, outputPending: true}
		p.ctx = sound.WithPlayer(p.ctx, func(ctx context.Context, request sound.Request) error {
			return n.queueSound(ctx, p, request)
		})
		if n.measure != nil {
			p.ctx = context.WithValue(p.ctx, modelObserverKey{}, modelObserver(func(elapsed time.Duration) {
				n.measure(id, "model", "", elapsed)
			}))
		}
		p.header = proto.Clone(e.GetHeader()).(*header.TEventHeader)
		p.isText = f.Kind() == "TextInput"
		p.input = append([]byte{}, data...)
		p.inputKind = k
		p.gated = !p.isText || n.GateText
		p.clientApproval = req.GetRequest().GetUniproxyOptions().GetWaitClientApproval()
		p.legacyVins = isLegacyVinsFrame(f)
		p.plumVoice = n.plumSpeech && e.GetVoiceInput() != nil && string(f.Prefix) == "AAPI"
		if p.stationSpeech() && e.GetVoiceInput() != nil {
			p.ctx = context.WithValue(p.ctx, inboxVoiceKey{}, true)
		}

		slog.Info("native_request_shape", "request", requestTag(id), "text_bytes", len(p.text), "event_type", req.GetRequest().GetEvent().GetType().String(), "stream", e.GetHeader().GetStreamId(), "unknown_request_bytes", len(req.ProtoReflect().GetUnknown()), "payload_bytes", len(req.GetRequest().GetEvent().GetPayloadRaw()))
		n.mu.Lock()
		if n.requests[id] != nil {
			n.mu.Unlock()
			cancel()
			return nil
		}
		if len(n.requests) >= 128 {
			n.mu.Unlock()
			cancel()
			return errors.New("too many pending native requests")
		}
		if prev := n.listenTurn; !p.isText && prev != nil && prev.speakerScope == p.speakerScope && !prev.isText && !prev.canceled && prev.outputPending {
			dialogue.Interrupt(prev.ctx)
		}
		if preparer, ok := n.resolver.(interface {
			Prepare(context.Context) context.Context
		}); ok {
			p.ctx = preparer.Prepare(p.ctx)
		}
		p.expires = time.AfterFunc(90*time.Second, func() {
			n.serverMu.Lock()
			defer n.serverMu.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()
			p.canceled = true
			p.cancel()
			if n.listenTurn == p {
				n.abortListenLocked(p)
				n.listenTurn = nil
			}
			if len(p.cloudFrames) > 0 || n.hasCloudStreamLocked(p) {
				// Expiry cannot release an orphaned TTS stream to the speaker.
				// Fail this connection closed instead of keeping unbounded tombstones.
				n.cancel()
			}
			n.takeCloudLocked(p, false)
			n.retireAheadLocked(p)
			delete(n.requests, p.id)
			for id, owner := range n.tts {
				if owner == p {
					delete(n.tts, id)
				}
			}
			for stream, q := range n.blocked {
				if q == p {
					delete(n.retired, stream)
					delete(n.blocked, stream)
				}
			}
			for stream, q := range n.streams {
				if q == p {
					delete(n.streams, stream)
				}
			}
		})
		n.requests[id] = p
		if prev := n.listenTurn; prev != nil {
			prev.closeSpotLocked()
		}
		interruptedLegacy := n.listenTurn != nil && n.listenTurn.legacyVins
		interruptedTTS := n.interruptSpeechLocked(p)
		queuedLegacy := false
		var queuedTTS string
		if n.ahead != nil && n.ahead.owner.canceled {
			queuedLegacy = n.ahead.owner.legacyVins
			queuedTTS = n.retireAheadLocked(n.ahead.owner)
		}
		n.disarmListenLocked()
		n.listenTurn = p
		n.mu.Unlock()
		if queuedTTS != "" {
			_ = n.sendCancelMode(ctx, queuedTTS, queuedLegacy)
		}
		if interruptedTTS != "" {
			_ = n.sendCancelMode(ctx, interruptedTTS, interruptedLegacy)
		}
		if p.gated {
			gated, err := wire.EnableApproval(f)
			if err != nil {
				return err
			}
			if err := n.up(ctx, k, gated); err != nil {
				return err
			}
		}
		// The original input stays local until routing has selected exactly one executor.
		n.maybeResolve(p)
		return nil
	}
	if c := e.GetContinueRequest(); c != nil {
		n.mu.Lock()
		p := n.requests[c.GetRequestMessageId()]
		if p != nil && (p.canceled || p.local) {
			n.mu.Unlock()
			return nil
		}
		if p != nil && !p.cloud {
			if p.continuation != nil {
				n.mu.Unlock()
				return nil
			}
			p.continuation = append([]byte{}, data...)
			p.continuationKind = k
			n.mu.Unlock()
			n.maybeResolve(p)
			return nil
		}
		n.mu.Unlock()
	}
	if c := e.GetCancelRequest(); c != nil {
		n.mu.Lock()
		p := n.requests[c.GetRequestMessageId()]
		ttsID, queuedID := "", ""
		legacy := p != nil && p.legacyVins
		if p != nil {
			if !p.isText && p.outputPending {
				dialogue.Interrupt(p.ctx)
			}
			p.canceled = true
			p.cancel()
			n.abortListenLocked(p)
			n.takeCloudLocked(p, true)
			ttsID = p.ttsID
			queuedID = n.retireAheadLocked(p)
			p.closeSpotLocked()
			if !p.playbackDone && p.audioStarted && p.stationSpeech() && (!p.audioClosed || p.hasTail()) {
				if p.cancelledAt.IsZero() {
					p.cancelledAt = time.Now()
				}
				if !p.audioClosed {
					n.abortVinsAudioLocked(p)
				}
			}
		}
		n.mu.Unlock()
		if queuedID != "" {
			_ = n.sendCancelMode(ctx, queuedID, legacy)
		}
		if ttsID != "" {
			_ = n.sendCancelMode(ctx, ttsID, legacy)
		}
	}
	return n.up(ctx, k, data)
}
func (n *Native) findLocked(h *header.TEventHeader) (*nativeRequest, bool) {
	if h == nil {
		return nil, false
	}
	for _, id := range []string{h.GetRefMessageId(), h.GetSubRequestRef().GetMessageId(), h.GetSubRequestRef().GetRequestId()} {
		if p := n.tts[id]; p != nil {
			return p, true
		}
		if p := n.requests[id]; p != nil {
			return p, false
		}
		if id != "" {
			for _, p := range n.requests {
				if p.request.GetHeader().GetRequestId() == id {
					return p, false
				}
			}
		}
	}
	return nil, false
}
func (n *Native) Server(ctx context.Context, k websocket.MessageType, data []byte) error {
	n.serverMu.Lock()
	defer n.serverMu.Unlock()
	if err := n.ctx.Err(); err != nil {
		return err
	}
	f := wire.Decode(data, wire.ServerToClient)
	if held, err := n.holdAhead(f, k, data); held || err != nil {
		return err
	}
	if held, err := n.holdCloud(f, k, data); held || err != nil {
		return err
	}
	return n.server(ctx, k, data)
}

func (n *Native) server(ctx context.Context, k websocket.MessageType, data []byte) error {
	f := wire.Decode(data, wire.ServerToClient)
	if f.Server == nil {
		if k == websocket.MessageBinary && len(data) >= 4 {
			n.mu.Lock()
			p := n.streams[binary.BigEndian.Uint32(data)]
			drop := n.blocked[binary.BigEndian.Uint32(data)] != nil || (p != nil && p.canceled)
			if p != nil && (p.streaming || p.markedTTS) && !drop {
				before := p.audio.granule
				out, err := p.audio.feed(data[4:])
				if err == nil && len(out) > 0 {
					err = n.down(ctx, k, append(binary.BigEndian.AppendUint32(nil, p.audioStream), out...))
					if err == nil {
						n.sentSpeechLocked(p, before)
					}
				}
				if err != nil {
					p.cancel()
					n.abortListenLocked(p)
				}
				n.mu.Unlock()
				return err
			}
			n.mu.Unlock()
			if drop {
				return nil
			}
		}
		return n.down(ctx, k, data)
	}
	if sc := f.Server.GetStreamControl(); sc != nil {
		n.mu.Lock()
		if n.staleControlLocked(sc.GetMessageId(), uint32(sc.GetStreamId())) {
			n.mu.Unlock()
			return nil
		}
		if n.blocked[uint32(sc.GetStreamId())] != nil {
			if sc.GetClose() != nil {
				delete(n.blocked, uint32(sc.GetStreamId()))
			}
			n.mu.Unlock()
			return nil
		}
		p := n.tts[sc.GetMessageId()]
		if p == nil {
			p = n.streams[uint32(sc.GetStreamId())]
		}
		if sc.GetClose() != nil {
			delete(n.streams, uint32(sc.GetStreamId()))
		}
		original := n.requests[sc.GetMessageId()]
		if p != nil {
			if p.canceled {
				n.mu.Unlock()
				return nil
			}
			if close := sc.GetClose(); close != nil && close.GetReason() != stream.TStreamControl_TActionClose_OK && p.streaming {
				n.abortListenLocked(p)
				p.cancel()
			}
			if (p.streaming || p.markedTTS) && sc.GetClose() != nil {
				if err := p.audio.endSource(); err != nil {
					p.cancel()
					n.abortListenLocked(p)
					n.mu.Unlock()
					return err
				}
				p.closedTTS = p.ttsID
				before := p.audio.granule
				if p.audioIsProgress && sc.GetClose().GetReason() == 0 {
					if tail := p.audio.flushPending(0, 0); len(tail) > 0 {
						if err := n.down(ctx, websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, p.audioStream), tail...)); err != nil {
							n.mu.Unlock()
							return err
						}
					}
					n.sentSpeechLocked(p, before)
					if !p.audioWaiting {
						p.audioWaiting = true
						n.waitAudio(p)
						close(p.progressAudioDone)
					}
					n.mu.Unlock()
					return nil
				}
				end := p.audio.finish()
				if err := n.down(ctx, websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, p.audioStream), end...)); err != nil {
					n.mu.Unlock()
					return err
				}
				n.sentSpeechLocked(p, before)
				sc.StreamId = int64(p.audioStream)
				p.audioClosed = true
			}
			sc.MessageId = p.id
			finalSpeech := sc.GetClose() != nil && (!p.streaming || !p.audioIsProgress)
			out, err := f.Marshal()
			if err != nil {
				n.abortListenLocked(p)
				n.mu.Unlock()
				return err
			}
			err = n.down(ctx, k, out)
			if err != nil {
				n.abortListenLocked(p)
			} else if finalSpeech && sc.GetClose().GetReason() == stream.TStreamControl_TActionClose_OK {
				if n.listenTurn == p {
					n.disarmListenLocked()
				}
				p.releaseAfterAudio()
				if n.measure != nil && p.speechSamples > 0 {
					n.measure(p.id, "audio", "", time.Duration(p.speechSamples/48)*time.Millisecond)
				}
				reply.Delivered(p.ctx)
			}
			n.mu.Unlock()
			return err
		}
		drop := original != nil && original.local && (original.header.StreamId == nil || sc.GetStreamId() != original.header.GetStreamId())
		n.mu.Unlock()
		if drop {
			return nil
		}
		return n.down(ctx, k, data)
	}
	e := f.Server.GetEvent()
	if e == nil {
		return n.down(ctx, k, data)
	}

	n.mu.Lock()
	p, isTTS := n.findEventLocked(f.Kind(), e)
	if n.staleSpeakLocked(p, isTTS, e) {
		n.mu.Unlock()
		return nil
	}
	if f.Kind() == "TtsSpeak" {
		delete(n.streams, uint32(e.GetHeader().GetStreamId()))
		delete(n.blocked, uint32(e.GetHeader().GetStreamId()))
		delete(n.retired, uint32(e.GetHeader().GetStreamId()))
	}
	// Midi factory-7 can abort on timings without a first-word timestamp.
	// Cloud replies and late VINS directives can bypass local TTS lookup.
	if e.GetTtsTimings() != nil && (isLegacyVinsFrame(f) || (p != nil && (p.legacyVins || (p.plumVoice && isTTS && (p.streaming || p.markedTTS))))) {
		n.mu.Unlock()
		slog.Debug("native_timings_dropped", "matched", p != nil, "local_tts", isTTS)
		return nil
	}
	if r := e.GetAliceResponse(); r != nil {
		var ds []string
		for _, d := range r.GetResponse().GetDirectives() {
			ds = append(ds, d.GetType()+":"+d.GetName())
			if d.GetType() == "client_action" {
				switch d.GetName() {
				case "audio_play", "music_play", "radio_play", "audio_stop", "player_pause", "clear_queue":
					// A dropped reply to a local or canceled utterance must not
					// invalidate in-flight external media.
					if p == nil {
						markExternalMediaInactive(ctx)
					} else if !p.local && !p.canceled {
						markExternalMediaInactive(p.ctx)
					}
				}
			}
		}

		slog.Info("native_cloud_shape", "matched", p != nil, "directives", ds, "cards", len(r.GetResponse().GetCards()), "voice_text_bytes", len(r.GetVoiceResponse().GetOutputSpeech().GetText()))
	}
	if p == nil {
		n.mu.Unlock()
		return n.down(ctx, k, data)
	}
	if isTTS {
		if p.canceled {
			if e.GetTtsSpeak() != nil {
				n.blocked[uint32(e.GetHeader().GetStreamId())] = p
			}
			n.mu.Unlock()
			return nil
		}
		if e.GetEventException() != nil {
			// The progress synthesis can already be finished while its ID is still current.
			h := e.GetHeader()
			ref := h.GetSubRequestRef()
			current := p.ttsID == h.GetRefMessageId() || p.ttsID == ref.GetMessageId() || p.ttsID == ref.GetRequestId()
			if !current || p.ttsID == p.closedTTS {
				n.mu.Unlock()
				return nil
			}
			p.canceled = true
			p.cancel()
			n.abortListenLocked(p)
			n.takeCloudLocked(p, true)
		}
		e.Header.RefMessageId = p.id
		if ref := e.Header.SubRequestRef; ref != nil {
			ref.MessageId = p.id
			ref.RequestId = p.request.GetHeader().GetRequestId()
		}
		if e.GetTtsSpeak() != nil {
			n.synthesisReadyLocked(p)
			n.streams[uint32(e.Header.GetStreamId())] = p
			if p.streaming || p.markedTTS {
				if e.GetTtsSpeak().GetFormat() != "audio/opus" {
					p.cancel()
					n.abortListenLocked(p)
					n.mu.Unlock()
					return errors.New("joining speech segments requires Opus")
				}
				p.audioIsProgress = p.ttsID == p.progressTTS
				p.audio.next()
				p.audio.source.discardAudio = p.audioIsProgress && p.voice == nil && !p.mediaProgress
				if p.audioStarted {
					p.audioWaiting = false
					n.mu.Unlock()
					return nil
				}
				p.audioStream = uint32(e.Header.GetStreamId())
				p.audioStarted = true

				n.duckLocked(p)
				if p.stationSpeech() {
					context.AfterFunc(p.ctx, func() {
						n.mu.Lock()
						defer n.mu.Unlock()
						n.abortVinsAudioLocked(p)
					})
				}
			}
			slog.Info("native_tts_ready", "request", requestTag(p.id), "format", e.GetTtsSpeak().GetFormat(), "stream", e.Header.GetStreamId())
		}
		if p.stationSpeech() && (p.streaming || p.markedTTS) && e.GetTtsSpeak() != nil {
			defer n.mu.Unlock()
		} else {
			n.mu.Unlock()
		}
		out, err := f.Marshal()
		if err != nil {
			return err
		}
		return n.down(ctx, k, out)
	}

	if f.Kind() == "TtsSpeak" {
		p.ttsStarted = true
		stream := uint32(e.GetHeader().GetStreamId())
		if n.cloudStreams[stream] == nil && !p.local && !p.canceled {
			n.cloudStreams[stream] = p
		}
		if p.local || p.canceled {
			n.blocked[stream] = p
		}
	}
	p.rememberCloudEventLocked(e)
	if p.local || p.canceled {
		n.mu.Unlock()
		return nil
	}
	if r := e.GetAliceResponse(); r != nil && p.cloud && !p.ttsStarted && canReplaceResponse(r) {
		text := ""
		for _, card := range r.GetResponse().GetCards() {
			text += card.GetText() + " "
		}
		if strings.TrimSpace(text) == "" {
			text = r.GetVoiceResponse().GetOutputSpeech().GetText()
		}

		if resolver, ok := n.resolver.(FallbackResolver); ok && !p.nativeTimer && n.isRefusal(text) {
			p.local = true
			if n.OnRoute != nil {
				n.OnRoute(p.id, "llm")
				if n.measure != nil {
					n.measure(p.id, "fallback", "native_refusal", 0)
				}
			}
			p.ttsID = newID()
			n.tts[p.ttsID] = p
			query := p.text
			n.mu.Unlock()
			n.wg.Go(func() {
				n.prepareVoice(p, "llm")
				stop := func() {}
				if p.stationSpeech() && p.gated && n.ProgressAfter > 0 {
					stop = n.progress(p)
				}
				work, done := p.workContext("llm")
				result, err := resolver.Fallback(work, query)
				done()
				stop()
				if p.ctx.Err() != nil {
					return
				}
				if errors.Is(err, context.Canceled) {
					n.discardStale(p)
					return
				}
				if err != nil {
					n.discardSound(p)
					result.Answer = "Сейчас не получилось получить ответ локальной модели."
					if p.voice != nil {
						p.voice.Answered.Store(false)
						result.speech = ""
						result.Route = "llm"
						result.Answer = "Не удалось получить ответ от нейросети."
					}
				}
				if !p.streaming {
					_ = n.sendCancelMode(p.ctx, p.id, p.legacyVins)
				}
				if err := n.reply(p, result); err != nil {
					p.cancel()
					slog.Warn("native_reply_failed", "request", requestTag(p.id))
				}
				slog.Info("native_fallback", "request", requestTag(p.id), "route", "llm")
			})
			return nil
		}
	}
	emptyFinal := false
	switch f.Kind() {
	case "ServerRequestReady":
		slog.Info("native_server_ready", "request", requestTag(p.id))
	case "AsrResult":
		asr := e.GetAsrResult()
		aggregate := asr.GetAggregatedRecognition()
		if aggregate != nil && (!p.aggregateSeen || (aggregate.GetIsFinal() && !p.aggregateFinalSeen)) {
			p.aggregateSeen = true
			p.aggregateFinalSeen = p.aggregateFinalSeen || aggregate.GetIsFinal()
			slog.Info("native_asr_aggregate", "request", requestTag(p.id), "end_of_utt", asr.GetEndOfUtt(), "aggregate_present", true, "aggregate_final", aggregate.GetIsFinal(), "aggregate_index", aggregate.GetIndex(), "aggregate_text_bytes", len(aggregate.GetRecognizedText()))
		}
		if asr.GetEndOfUtt() {
			p.final = true
			slog.Info("native_asr_final", "request", requestTag(p.id), "hypotheses", len(asr.GetRecognition()), "code", asr.GetResponseCode().String(), "aggregate_present", aggregate != nil, "aggregate_final", aggregate.GetIsFinal(), "aggregate_index", aggregate.GetIndex(), "aggregate_text_bytes", len(aggregate.GetRecognizedText()))
		}
		if asr.GetEndOfUtt() && len(asr.GetRecognition()) > 0 {
			r := asr.GetRecognition()[0]
			p.text = r.GetNormalized()
			if p.text == "" {
				var words []string
				for _, w := range r.GetWords() {
					words = append(words, w.GetValue())
				}
				p.text = strings.Join(words, " ")
			}
		}
		emptyFinal = !p.started && asr.GetEndOfUtt() && asr.GetResponseCode() == asrcommon.EAsrResponseCode_OK && strings.TrimSpace(p.text) == ""
		if asr.GetEndOfUtt() {
			p.emptyFinalAt = time.Time{}
			if emptyFinal && !p.isText && strings.TrimSpace(aggregate.GetRecognizedText()) == "" {
				p.emptyFinalAt = time.Now()
			}
		}

	}
	n.mu.Unlock()
	if emptyFinal {
		if listener, ok := n.resolver.(interface{ EmptyInput(context.Context) }); ok {
			listener.EmptyInput(p.ctx)
		}
	}
	n.maybeResolve(p)
	if err := n.down(ctx, k, data); err != nil {
		return err
	}
	n.captureCloud(p, e)
	return nil
}
func (n *Native) maybeResolve(p *nativeRequest) {
	n.mu.Lock()
	if p.started || p.canceled || (strings.TrimSpace(p.text) == "" && !p.final) {
		n.mu.Unlock()
		return
	}
	p.started = true
	audioInput := p.audioInput
	p.audioInput = nil
	p.audioInputDone = true
	text := p.text
	n.mu.Unlock()
	n.wg.Go(func() {
		if n.stopSpeech(p, text) {
			return
		}
		if (os.Getenv("QUASAR_AUTO_WHISPER") == "1" || n.AdaptiveSpeech && p.stationSpeech() && !p.isText) && strings.TrimSpace(text) != "" && len(audioInput) > 0 {
			inputBytes := len(audioInput)
			pcm, err := decodeWhisperOpus(audioInput)
			audioInput = nil
			if err == nil {
				gain := int16(0)
				if n.AdaptiveSpeech && p.stationSpeech() && !p.isText && sound.CurrentPlayback(p.ctx).PlayerState != "Playing" {
					gain = quietGain(pcm, time.Now())
				}
				var m whisperMetrics
				if os.Getenv("QUASAR_AUTO_WHISPER") == "1" {
					m = acousticWhisper(pcm)
				}
				n.mu.Lock()
				p.inputWhisper = m.Whisper
				if !m.Whisper {
					p.audio.gain = gain
				}
				n.mu.Unlock()
				slog.Info("acoustic_whisper", "gain_q8", gain, "request", requestTag(p.id), "whisper", m.Whisper, "active_frames", m.Active, "zcr", m.ZCR, "periodicity", m.Periodicity, "voiced_fraction", m.Voiced)
			} else {
				slog.Info("acoustic_whisper_unavailable", "request", requestTag(p.id), "audio_bytes", inputBytes, "reason", err.Error())
			}
		}
		if n.DecisionDelay > 0 {
			select {
			case <-time.After(n.DecisionDelay):
			case <-p.ctx.Done():
				return
			}
		}
		result := Resolution{Route: "yandex"}
		var nativeTimer bool
		var err error
		if n.resolver != nil && strings.TrimSpace(text) != "" {
			if routed, ok := n.resolver.(RoutedResolver); ok {
				started := time.Now()
				decision := routed.Decide(p.ctx, text)
				if n.measure != nil {
					n.measure(p.id, "routing", decision.Source, time.Since(started))
				}
				nativeTimer = decision.Source == "native_timer"
				slog.Info("native_route_decision", "request", requestTag(p.id), "route", decision.Route, "source", decision.Source)
				n.prepareVoice(p, decision.Route)
				stop := func() {}
				media := p.stationSpeech() && p.gated && !p.isText && decision.Route == "external_media" && decision.Source != "nightlight"
				if media && n.ProgressAfter > 0 {
					stop = n.startProgress(p, true)
				} else if decision.Route != "yandex" && n.ProgressAfter > 0 && (!p.stationSpeech() || (decision.Route == "llm" && p.gated)) {
					p.listenOnStreamStart = !p.stationSpeech() || earlyVoiceListen(n.resolver, p, decision, text)
					stop = n.progress(p)
				}
				work, done := p.workContext(decision.Route)
				result, err = routed.ResolveDecision(work, text, decision)
				done()
				stop()
			} else {
				result, err = n.resolver.Resolve(p.ctx, text)
			}
		}
		if p.ctx.Err() != nil {
			return
		}
		if errors.Is(err, context.Canceled) {
			n.discardStale(p)
			return
		}
		if err != nil {
			n.discardSound(p)
			if result.Route == "recovery" {
				slog.Warn("native_recovery_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось запланировать аварийное восстановление. Проверьте журнал Quasar Bridge и выполните восстановление по SSH."
			} else if result.Route == "diagnostics" {
				slog.Warn("native_diagnostics_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось изменить сетевой доступ к веб-интерфейсу. Проверьте журнал Quasar Bridge."
			} else if result.Route == "home" {
				result.Answer = "Не удалось подтвердить выполнение команды в умном доме."
			} else if result.Route == "airplay" {
				result.Answer = "Не удалось изменить состояние AirPlay. Проверьте журнал Quasar Bridge."
			} else if result.Route == "external_media" {
				reply.SuppressListening(p.ctx)
				result.Answer = "Не удалось получить подтверждение от медиасервиса."
				slog.Warn("native_media_failed", "request", requestTag(p.id), "timeout", errors.Is(err, context.DeadlineExceeded))
			} else if result.Route == "music" {
				slog.Warn("native_music_failed", "request", requestTag(p.id), "error", err)
				result.Answer = "Не удалось включить музыку с этой страницы."
			} else {
				result.Route = "llm"
				result.Answer = "Сейчас не получилось получить ответ локальной модели."
				if p.voice != nil {
					p.voice.Answered.Store(false)
					result.speech = ""
					result.Route = "llm"
					result.Answer = "Не удалось получить ответ от нейросети."
				}
			}
		}
		n.serverMu.Lock()
		n.mu.Lock()
		if p.canceled {
			n.mu.Unlock()
			n.serverMu.Unlock()
			return
		}
		if n.OnRoute != nil {
			n.OnRoute(p.id, result.Route)
		}
		p.route = result.Route
		p.nativeTimer = nativeTimer
		p.outputPending = false
		if result.Route == "yandex" {
			if p.streaming {
				// A local player is already open and the cloud request was canceled.
				// Switching executors here would leave two incompatible streams.
				p.canceled = true
				p.cancel()
				n.abortListenLocked(p)
				n.takeCloudLocked(p, true)
				n.cancel()
				n.mu.Unlock()
				n.serverMu.Unlock()
				slog.Warn("native_cloud_route_after_local_stream", "request", requestTag(p.id))
				return
			}
			p.local = false
			p.cloud = true
			frames := n.takeCloudLocked(p, false)
			contKind := p.continuationKind
			if contKind == 0 {
				contKind = websocket.MessageBinary
			}
			var err error
			if p.gated {
				switch {
				case p.continuation != nil:
					err = n.up(p.ctx, contKind, p.continuation)
				case p.clientApproval:
					// The speaker originally requested wait_client_approval itself; wait for
					// its own ContinueRequest (forwarded directly once p.cloud is true)
					// rather than fabricating one before spotter validation succeeds.
				case p.legacyVins:
					control, merr := marshalVinsContinue(p.id)
					if merr != nil {
						err = merr
					} else {
						err = n.up(p.ctx, websocket.MessageText, control)
					}
				default:
					control, merr := n.makeContinue(p)
					if merr != nil {
						err = merr
					} else {
						err = n.up(p.ctx, websocket.MessageBinary, control)
					}
				}
			} else {
				err = n.up(p.ctx, cmp.Or(p.inputKind, websocket.MessageBinary), p.input)
				if err == nil && p.continuation != nil {
					err = n.up(p.ctx, contKind, p.continuation)
				}
			}
			n.mu.Unlock()
			if err == nil {
				err = n.replayCloud(p.ctx, p, frames)
			}
			if err != nil {
				p.cancel()
				n.cancel()
			}
			n.serverMu.Unlock()
			slog.Info("native_route", "request", requestTag(p.id), "route", "yandex", "sent", err == nil)
			return
		}
		p.local = true
		n.takeCloudLocked(p, true)
		if !p.streaming {
			p.ttsID = newID()
			n.tts[p.ttsID] = p
		}
		n.mu.Unlock()
		n.serverMu.Unlock()
		slog.Info("native_route", "request", requestTag(p.id), "route", result.Route)
		if p.gated && !p.streaming {
			if err := n.sendCancelMode(p.ctx, p.id, p.legacyVins); err != nil {
				return
			}
		}
		if err := n.reply(p, result); err != nil {
			p.cancel()
			slog.Warn("native_reply_failed", "request", requestTag(p.id))
		}
	})
}
func (n *Native) sendCancel(ctx context.Context, id string) error {
	return n.sendCancelMode(ctx, id, false)
}
func (n *Native) sendCancelMode(ctx context.Context, id string, legacyVins bool) error {
	if legacyVins {
		b, err := marshalVinsCancel(id)
		if err != nil {
			return err
		}
		return n.up(ctx, websocket.MessageText, b)
	}
	m := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: newID()}, Event: &client.TClientMessage_TEvent_CancelRequest{CancelRequest: &cancellation.TCancelRequest{RequestMessageId: id, Reason: &cancellation.TCancelRequest_LocalExecution{LocalExecution: &cancellation.TCancelRequest_TReasonLocalExecution{}}}}}}}
	b, err := (wire.Frame{Client: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.up(ctx, websocket.MessageBinary, b)
}
func (n *Native) reply(p *nativeRequest, result Resolution) error {
	text := result.Answer
	voice := text
	speech := cmp.Or(result.speech, text)
	if result.Route == "llm" {
		voice = speechText(voice)
		speech = speechText(speech)
		speech = p.finalSpeech(text, speech)
	}
	if p.streaming {
		return n.finishDeferred(p, text, voice, speech)
	}
	if p.legacyVins {
		return n.replyVinsJSON(p, text, voice, speech)
	}
	return n.replyAAPI(p, text, voice, speech, false)
}
func (n *Native) replyAAPI(p *nativeRequest, text, voice, speech string, stop bool) error {
	requestID := p.applicationID()
	answer := &response.TAliceResponseProto{Header: &response.TAliceResponseProto_THeader{RequestId: new(requestID), ResponseId: new(newID()), DialogId: new(p.request.GetHeader().GetDialogId()), SequenceNumber: new(p.request.GetHeader().GetSequenceNumber())}, VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new(voice)}, HasVoiceResponse: true}, Response: &response.TAliceResponseProto_TResponse{Cards: []*response.TAliceResponseProto_TResponse_TCard{{Type: "simple_text", Text: new(text), CardId: new(newID())}}}}
	silentPlayback := stop || n.hasSilentPlayback(p)
	answer.VoiceResponse.ShouldListen = n.ShouldListen && !silentPlayback && reply.ListeningAllowed(p.ctx)
	if silentPlayback {
		answer.VoiceResponse.HasVoiceResponse = false
		answer.VoiceResponse.OutputSpeech.Text = new("")
	}
	answer.Response.Directives = n.takeSound(p)
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_AliceResponse{AliceResponse: answer}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	if !p.gated && !p.cloud {
		if err := n.ack(p); err != nil {
			return err
		}
	}
	if err := n.down(p.ctx, websocket.MessageBinary, b); err != nil {
		return err
	}
	n.captureDelivered(p, text, true, silentPlayback || len(answer.Response.Directives) > 0, true)
	if silentPlayback {
		return nil
	}
	return n.synthesize(p, speech)
}
func (n *Native) synthesize(p *nativeRequest, text string) error {
	plain := text
	if p.inputWhisper {
		text = `<speaker is_whisper="true">` + text
		slog.Info("tts_whisper_enabled", "request", requestTag(p.id))
	}
	if strings.Contains(text, "<speaker") || p.audio.gain != 0 || (n.AdaptiveSpeech && p.stationSpeech() && !p.isText) {
		n.mu.Lock()
		p.markedTTS = true
		if p.voice != nil && (p.sentPrefix != "" || p.voice.Answered.Load()) && strings.Contains(text, "<speaker") {
			p.modelTTS = p.ttsID
		}
		n.mu.Unlock()
	}
	n.mu.Lock()
	id := p.ttsID
	if id != "" && id == p.progressTTS && (p.voice != nil || p.mediaProgress) && p.sentPrefix == "" && n.onProgress != nil {
		// Retain only fixed spoken cues, never arbitrary markup or a model response.
		switch plain {
		case mediaCue, searchCue, "Проверяю данные.", "Ожидаю ответа от Чат Джи Пи Ти.", "Ожидаю ответа от нейросети.":
			p.progressLine, p.progressLineID = plain, id
		}
	}
	if n.measure != nil && id != p.progressTTS {
		p.synthesisID, p.synthesisStart, p.synthesisReady = id, time.Now(), time.Time{}
	}
	n.mu.Unlock()
	return n.generateSpeech(p, id, text)
}
func (n *Native) generateSpeech(p *nativeRequest, id, text string) error {
	if p.legacyVins {
		b, err := marshalVinsTTSGenerate(id, text)
		if err != nil {
			return err
		}
		return n.up(p.ctx, websocket.MessageText, b)
	}
	t := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: id}, Event: &client.TClientMessage_TEvent_TtsGenerate{TtsGenerate: &tts.TTtsGenerate{Text: new(text), Lang: new("ru-RU"), Format: new("audio/opus")}}}}}
	b, err := (wire.Frame{Client: t, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.up(p.ctx, websocket.MessageBinary, b)
}
func requestTag(id string) string {
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf("%x", sum[:4])
}

// Quasar uses Yandex TGUID spelling (8-8-8-8), not RFC UUID spelling.
func newID() string {
	return sound.NewStreamID()
}

func (n *Native) makeContinue(p *nativeRequest) ([]byte, error) {
	h := proto.Clone(p.header).(*header.TEventHeader)
	h.MessageId = newID()
	h.RefMessageId = ""
	h.StreamId = nil
	m := &client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: h, Event: &client.TClientMessage_TEvent_ContinueRequest{ContinueRequest: &continuation.TContinueRequest{RequestMessageId: p.id}}}}}
	return (wire.Frame{Client: m, Prefix: []byte("AAPI")}).Marshal()
}

func (n *Native) ack(p *nativeRequest) error {
	m := &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: newID(), RefMessageId: p.id}, Event: &server.TServerMessage_TEvent_InputStartAck{InputStartAck: &ack.TInputStartAck{RequestStartTime: uint64(time.Now().UnixMilli())}}}}}
	b, err := (wire.Frame{Server: m, Prefix: []byte("AAPI")}).Marshal()
	if err != nil {
		return err
	}
	return n.down(p.ctx, websocket.MessageBinary, b)
}

func canReplaceResponse(r *response.TAliceResponseProto) bool {
	for _, d := range r.GetResponse().GetDirectives() {
		if d.GetType() != "client_action" || d.GetName() != "tts_play_placeholder" {
			return false
		}
	}
	return true
}

func (n *Native) isRefusal(text string) bool {
	if detector, ok := n.resolver.(interface{ IsRefusal(string) bool }); ok {
		return detector.IsRefusal(text)
	}
	return IsRefusal(text)
}

func (n *Native) discardStale(p *nativeRequest) {
	n.mu.Lock()
	p.canceled = true
	p.cancel()
	n.takeCloudLocked(p, true)
	n.mu.Unlock()
	_ = n.sendCancelMode(n.ctx, p.id, p.legacyVins)
}
