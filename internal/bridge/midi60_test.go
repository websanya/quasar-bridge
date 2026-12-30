package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

func TestMidiQuietGain(t *testing.T) {
	night := time.Date(2026, 1, 1, 18, 0, 0, 0, time.UTC)
	day := night.Add(12 * time.Hour)
	pcm := make([]float32, 16000)
	for i := 3200; i < 13000; i++ {
		pcm[i] = float32(.013 * math.Sin(float64(i)*.07))
	}
	if quietGain(pcm, night) != -8*256 || quietGain(pcm, day) != -4*256 {
		t.Fatal("quiet input")
	}
	for i := range pcm {
		pcm[i] *= 20
	}
	if quietGain(pcm, night) != 0 {
		t.Fatal("loud voice")
	}
	for i := range pcm {
		pcm[i] = .01
	}
	if quietGain(pcm, night) != 0 || quietGain(make([]float32, 16000), night) != 0 {
		t.Fatal("flat noise or silence")
	}
	pcm[8100] = float32(math.NaN())
	if quietGain(pcm, night) != 0 {
		t.Fatal("nonfinite")
	}
	src := speechPacketFixture(15, []byte{0xf8, 1, 2, 3})
	cp := bytes.Clone(src)
	audio := oggSpeech{gain: -2048}
	out, err := audio.feed(src)
	idx := bytes.Index(out, []byte("OpusHead"))
	if err != nil || idx < 0 || int16(binary.LittleEndian.Uint16(out[idx+16:])) != -2048 || !bytes.Equal(src, cp) {
		t.Fatal(err, idx)
	}
	var check oggSpeech
	if _, err := check.feed(out); err != nil {
		t.Fatal(err)
	}
}

func TestMidiSearchLookahead(t *testing.T) {
	for _, mode := range []string{"final", "prefix", "stop", "late_search", "cancel", "overflow", "tail_stop"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			n, r, up, down := newCloudGateSession(t, "llm")
			stops := make(chan bool, 2)
			n.stopTTS = func(context.Context) error { stops <- true; return nil }
			n.VoiceModel = func() string { return "gpt-test" }
			n.ProgressAfter = 2 * time.Second
			if mode == "late_search" {
				n.ProgressAfter = 30 * time.Millisecond
			}
			close(r.decision)
			send := func(k websocket.MessageType, b []byte) {
				t.Helper()
				if err := n.Server(ctx, k, b); err != nil {
					t.Fatal(err)
				}
			}
			ask := func(id, text string) {
				if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(id)); err != nil {
					t.Fatal(err)
				}
				send(websocket.MessageText, vinsDirective("ASR", "Result", "asr", id, 0, map[string]any{"endOfUtt": true, "responseCode": "OK", "recognition": []any{map[string]any{"normalized": text}}}))
			}
			ask("one", "question")
			nextCloudGate(t, r.executing)
			n.mu.Lock()
			v := n.requests["one"].voice
			n.mu.Unlock()
			v.Started.Store(true)
			if mode != "late_search" {
				v.SearchStarted <- struct{}{}
			}
			waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
			waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
			waitVinsEnvelope(t, ctx, down, "directive", "Vins", "DeferredAliceResponse")
			gen := func(want string) string {
				t.Helper()
				ev := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")["event"].(map[string]any)
				if got := ev["payload"].(map[string]any)["text"].(string); !strings.Contains(got, want) {
					t.Fatalf("got %q want %q", got, want)
				}
				return ev["header"].(map[string]any)["messageId"].(string)
			}
			feed := func(id string, stream uint32) {
				send(websocket.MessageText, vinsDirective("TTS", "Speak", "speak", id, int64(stream), map[string]any{"format": "Opus"}))
				send(websocket.MessageText, vinsDirective("TTS", "Timings", "late", id, int64(stream), map[string]any{}))
				send(websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, stream), speechPacketFixture(stream, []byte{0xf8, 2, 3, byte(stream)})...))
			}
			finish := func(id string, stream uint32) {
				data, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": id, "streamId": stream, "action": 0, "reason": 0}})
				send(websocket.MessageText, data)
			}
			var first string
			if mode == "late_search" {
				opening := gen("Ожидаю")
				v.SearchStarted <- struct{}{}
				feed(opening, 40)
				finish(opening, 40)
			}
			first = gen(searchCue)
			feed(first, 41)
			if mode == "stop" {
				ask("stop", "Алиса, хватит!")
				stopped := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")["directive"].(map[string]any)
				voice := stopped["payload"].(map[string]any)["voice_response"].(map[string]any)
				if voice["has_voice_response"] != false || voice["should_listen"] != false {
					t.Fatal("stop was spoken")
				}
				n.mu.Lock()
				defer n.mu.Unlock()
				if !n.requests["one"].canceled || n.requests["stop"].route != "voice_stop" || len(r.executing) != 0 {
					t.Fatal("stop went to another executor")
				}
				return
			}
			v.Answered.Store(true)
			if mode == "prefix" {
				v.Prefixes <- "Local"
			} else {
				close(r.answer)
			}
			// No close for the cue yet, but synthesis of the next phrase must start.
			second := gen("Local")
			feed(second, 42)
			if mode == "overflow" {
				send(websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, 42), make([]byte, 512<<10)...))
			} else {
				finish(second, 42)
			}
			n.mu.Lock()
			if n.ahead == nil || (!n.ahead.closed && !n.ahead.fallback) || n.requests["one"].ttsID != first {
				t.Error("early promotion")
			}
			n.mu.Unlock()
			if mode == "cancel" {
				if err := n.Client(ctx, websocket.MessageText, mustCancelVins(t, "one")); err != nil {
					t.Fatal(err)
				}
				n.mu.Lock()
				defer n.mu.Unlock()
				if n.ahead != nil || !n.requests["one"].canceled {
					t.Fatal("prefetch survived cancellation")
				}
				return
			}
			finish(first, 41)
			if mode == "overflow" {
				retry := gen("Local")
				if retry == second {
					t.Fatal("retried with stale id")
				}
				finish(second, 42)
				n.mu.Lock()
				if n.blocked[42] != nil {
					t.Error("left an orphaned stream")
				}
				n.mu.Unlock()
				feed(retry, 42)
				finish(retry, 42)
			}
			if mode == "prefix" {
				close(r.answer)
				last := gen("answer")
				feed(last, 43)
				finish(last, 43)
			}
			var audio []byte
			speaks := 0
			for {
				b := nextCloudGate(t, down)
				f := wire.Decode(b, wire.ServerToClient)
				switch f.Kind() {
				case "TtsTimings":
					t.Fatal("unsafe timings")
				case "TtsSpeak":
					speaks++
				case "opaque":
					audio = append(audio, b[4:]...)
				case "StreamControl":
					if mode == "tail_stop" {
						if err := n.Client(ctx, websocket.MessageText, mustCancelVins(t, "one")); err != nil {
							t.Fatal(err)
						}
						ask("tail", "стоп")
						waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
						if len(stops) != 1 {
							t.Fatal("buffered speech not stopped")
						}
					}
					start := bytes.Index(audio, []byte{0xf8, 2, 3, 41})
					end := bytes.Index(audio, []byte{0xf8, 2, 3, 42})
					if start < 0 || end <= start || speaks != 1 || bytes.Count(audio, []byte{0xf8, 2, 3, 42}) != 1 {
						t.Fatal("stream order", start, end, speaks)
					}
					if mode == "prefix" && bytes.Index(audio, []byte{0xf8, 2, 3, 43}) <= end {
						t.Fatal("missing suffix")
					}
					return
				}
			}
		})
	}
}

func TestMidiStopScope(t *testing.T) {
	old := &nativeRequest{speakerScope: "one", local: true, legacyVins: true, ttsID: "old"}
	n := &Native{listenTurn: old}
	for _, p := range []*nativeRequest{{speakerScope: "two", legacyVins: true}, {speakerScope: "one", legacyVins: true, isText: true}} {
		if n.interruptSpeechLocked(p) != "" || old.canceled {
			t.Fatal("not this speaker")
		}
	}
	for _, phrase := range []string{"останови музыку", "стоп таймер", "что означает хватит", "хватит и включи свет"} {
		if n.stopSpeech(&nativeRequest{legacyVins: true, gated: true, interruptedSpeech: true}, phrase) {
			t.Fatal(phrase)
		}
	}
}

func TestLocalStopLifetime(t *testing.T) {
	for _, model := range []string{"midi", "plum"} {
		t.Run(model, func(t *testing.T) { testLocalStopLifetime(t, model == "plum") })
	}
}
func testLocalStopLifetime(t *testing.T, plum bool) {
	for _, mode := range []string{"buffered", "mid", "elapsed", "new_turn", "canceled", "ended"} {
		t.Run(mode, func(t *testing.T) {
			n, _, up, _ := newCloudGateSession(t, "llm")
			n.speaking = func(time.Time) bool { return true }
			started := make(chan context.Context, 1)
			trigger := make(chan struct{})
			stopped := make(chan bool, 1)
			n.listenStop = func(ctx context.Context) (bool, error) {
				started <- ctx
				select {
				case <-trigger:
				case <-ctx.Done():
				}
				return true, nil // even stale reports must be harmless
			}
			n.stopTTS = func(context.Context) error { stopped <- true; return nil }
			ctx, cancel := context.WithCancel(n.ctx)
			defer cancel()
			p := &nativeRequest{ctx: ctx, cancel: cancel, id: "one", voice: &llm.VoiceTurn{}, local: true, legacyVins: !plum, plumVoice: plum, ttsID: "cue", audioStarted: true, audioStream: 10}
			n.mu.Lock()
			n.listenTurn = p
			p.audio.granule = 960
			n.sentSpeechLocked(p, 0)
			if p.spot != nil {
				t.Error("search cue opened mic")
			}
			p.ttsID = "reply"
			p.modelTTS = p.ttsID
			n.sentSpeechLocked(p, 960)
			if p.spot != nil {
				t.Error("no samples")
			}
			p.playUntil = time.Now().Add(-10 * time.Second)
			p.audio.granule += 48000
			if mode == "elapsed" {
				p.audio.granule = 960 + 4800
			}
			n.sentSpeechLocked(p, 960)
			if mode == "buffered" {
				p.audioClosed = true
				p.closedTTS = p.ttsID
			}
			if mode == "mid" {
				n.ahead = &nextAudio{owner: p, id: "queued"}
			}
			n.mu.Unlock()
			select {
			case listener := <-started:
				n.mu.Lock()
				switch mode {
				case "canceled":
					cancel()
				case "ended":
					p.playbackDone = true
					p.closeSpotLocked()
				case "new_turn":
					n.listenTurn = &nativeRequest{}
					p.closeSpotLocked()
				case "mid", "buffered":
					close(trigger)
				}
				n.mu.Unlock()
				select {
				case <-listener.Done():
				case <-time.After(2 * time.Second):
					t.Fatal("mic kept open")
				}
			case <-time.After(time.Second):
				t.Fatal("missing listener")
			}
			n.wg.Wait()
			want := mode == "mid" || mode == "buffered"
			if (len(stopped) == 1) != want || p.canceled != want || n.ahead != nil {
				t.Fatal("stale or lost stop")
			}
			if mode == "mid" && (len(up) != 2 || !p.audioClosed) {
				t.Fatal("left synthesis open")
			}
		})
	}
}

func TestLocalStopPCM(t *testing.T) {
	var b bytes.Buffer
	src := ipcBytes(nil, 2, []byte("vqe_0"))
	src = ipcBytes(src, 3, []byte{1, 2, 3, 4})
	writeQuasarIPC(&b, ipcAudioData, ipcBytes(nil, 1, src))
	frame := b.Bytes()[4:]
	if !bytes.Equal(quasarOmniPCM(frame), []byte{1, 2, 3, 4}) {
		t.Fatal("omni PCM missing")
	}
	for _, bad := range [][]byte{nil, frame[:5], bytes.ReplaceAll(frame, []byte("vqe_0"), []byte("raw_0")), {0xff}} {
		if quasarOmniPCM(bad) != nil {
			t.Fatal("non omni data")
		}
	}
}

func TestMidiPlayerClock(t *testing.T) {
	anchor := time.Date(2026, 1, 1, 1, 2, 3, 0, time.UTC)
	speaking := "[1:2] [2026-01-01 01:02:04.000] [sdk] [info] [alice_state_machine.cpp:331] onAliceStateChanged: SPEAKING\n"
	idle := "[1:2] [2026-01-01 01:02:05.001] [sdk] [info] [alice_state_machine.cpp:331] onAliceStateChanged: IDLE\n"
	for _, tc := range []struct {
		raw   string
		since time.Time
		ok    bool
	}{
		{speaking, anchor, true}, {speaking + idle, anchor, false}, {speaking, anchor.Add(2 * time.Second), false}, {speaking + "onAliceStateChanged: UNKNOWN\n", anchor, false},
		{"onAliceStateChanged: SPEAKING\n", anchor, false}, {"", anchor, false},
	} {
		if active, _ := speakingState([]byte(tc.raw), tc.since, anchor.Add(3*time.Second)); active != tc.ok {
			t.Fatalf("expected speaking %t", tc.ok)
		}
	}
}

func TestMidiClosedAheadReused(t *testing.T) {
	n, _, _, _ := newCloudGateSession(t, "llm")
	p := &nativeRequest{ctx: n.ctx}
	n.ahead = &nextAudio{owner: p, id: "old", opened: true, closed: true, sid: 42}
	b := vinsDirective("TTS", "Speak", "speak", "other", 42, map[string]any{"format": "Opus"})
	if held, err := n.holdAhead(wire.Decode(b, wire.ServerToClient), websocket.MessageText, b); held || err != nil {
		t.Fatal("closed stream retained its number", err)
	}
	raw := binary.BigEndian.AppendUint32(nil, 42)
	if held, err := n.holdAhead(wire.Frame{}, websocket.MessageBinary, raw); held || err != nil || !n.ahead.fallback {
		t.Fatal("untracked audio dropped after reuse", err)
	}
}

func TestMidiStopAfterCancelStatus(t *testing.T) {
	p := &nativeRequest{playbackDone: true, legacyVins: true, local: true, ttsID: "answer", canceled: true, cancelledAt: time.Now()}
	n := Native{listenTurn: p}
	next := &nativeRequest{legacyVins: true}
	n.interruptSpeechLocked(next)
	if !next.interruptedSpeech {
		t.Fatal("cancel status hid voice interruption")
	}
}

func TestMidiNeedsPlayerConfirmation(t *testing.T) {
	n, _, _, _ := newCloudGateSession(t, "llm")
	var speaking atomic.Bool
	n.speaking = func(time.Time) bool { return speaking.Load() }
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	p := &nativeRequest{ctx: ctx, cancel: cancel, id: "one", voice: &llm.VoiceTurn{}, local: true, legacyVins: true, ttsID: "reply", modelTTS: "reply", audioStarted: true}
	started := make(chan context.Context, 1)
	n.listenStop = func(ctx context.Context) (bool, error) { started <- ctx; <-ctx.Done(); return true, nil }
	n.stopTTS = func(context.Context) error { t.Error("idle stop"); return nil }
	n.mu.Lock()
	n.listenTurn = p
	p.audio.granule = 2 * 48000
	n.sentSpeechLocked(p, 0)
	n.mu.Unlock()
	select {
	case <-started:
		t.Fatal("listening before firmware started speaking")
	case <-time.After(100 * time.Millisecond):
	}
	speaking.Store(true)
	select {
	case mic := <-started:
		speaking.Store(false)
		select {
		case <-mic.Done():
		case <-time.After(time.Second):
			t.Fatal("idle microphone")
		}
	case <-time.After(time.Second):
		t.Fatal("missed speaking")
	}
	n.wg.Wait()
}
