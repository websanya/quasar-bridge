package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

func TestPlumWakeAndSpeaking(t *testing.T) {
	if a, q := inboxIntent("Яндекс, найди в фоне матчи"); a != "search" || q != "матчи" {
		t.Fatal(a, q)
	}
	if voiceWords("Яндекс Музыка") != "яндекс музыка" || voiceWords("Яндекс, стоп") != "стоп" {
		t.Fatal("wake word")
	}
	now := time.Date(2026, 1, 1, 1, 2, 3, 0, time.UTC)
	for state, want := range map[string]bool{"SPEAKING, recognizedPhrase='test', outputSpeech='text'": true, "SPEAKING_OTHER": false, "BUSY, recognizedPhrase='SPEAKING'": false} {
		line := "[1:2] [2026-01-01 01:02:04.000] [sdk] [info] [alice_state_machine.cpp:426] onAliceStateChanged: " + state + "\n"
		if ok, _ := speakingState([]byte(line), now, now.Add(3*time.Second)); ok != want {
			t.Fatal("wrong state")
		}
		if ok, _ := speakingState([]byte(line), now.Add(2*time.Second), now.Add(3*time.Second)); ok {
			t.Fatal("stale state")
		}
	}
}

func TestPlumAAPI(t *testing.T) {
	for _, mode := range []string{"finish", "interrupt"} {
		t.Run(mode, func(t *testing.T) {
			n, r, up, down := newCloudGateSession(t, "llm")
			n.EnablePlumSpeech()
			var cues []string
			n.onProgress = func(id, text string) { cues = append(cues, text) }
			binaryOnly := func(next Sender) Sender {
				return func(ctx context.Context, k websocket.MessageType, b []byte) error {
					if k != websocket.MessageBinary {
						t.Error("wrong AAPI opcode")
					}
					return next(ctx, k, b)
				}
			}
			n.up, n.down = binaryOnly(n.up), binaryOnly(n.down)
			n.speaking = func(time.Time) bool { return false }
			n.listenStop = func(context.Context) (bool, error) { t.Error("unexpected mic"); return false, nil }
			n.stopTTS = func(context.Context) error { return nil }
			n.VoiceModel = func() string { return "gpt-test" }
			n.ProgressAfter = 2 * time.Second
			close(r.decision)
			if err := n.Client(t.Context(), websocket.MessageBinary, cloudGateInput("q", "question")); err != nil {
				t.Fatal(err)
			}
			reqctx := nextCloudGate(t, r.executing)
			n.mu.Lock()
			p := n.requests["q"]
			v := p.voice
			n.mu.Unlock()
			if !p.plumVoice || p.legacyVins || v == nil || !inboxAllowed(reqctx) {
				t.Fatal("missing AAPI voice features")
			}
			v.Started.Store(true)
			v.SearchStarted <- struct{}{}
			gen := func(contains string) string {
				t.Helper()
				for {
					b := nextCloudGate(t, up)
					if !bytes.HasPrefix(b, []byte("AAPI")) {
						t.Fatal("nonbinary upstream")
					}
					f := wire.Decode(b, wire.ClientToServer)
					if ev := f.Client.GetEvent(); ev.GetTtsGenerate() != nil {
						if !strings.Contains(ev.GetTtsGenerate().GetText(), contains) {
							t.Fatal("wrong speech")
						}
						return ev.GetHeader().GetMessageId()
					}
				}
			}
			play := func(id string, stream uint32) {
				sendCloudGate(t, n, cloudGateSpeak(id, stream), append(binary.BigEndian.AppendUint32(nil, stream), speechPacketFixture(15, []byte{0xf8, 1, 2, 3})...))
			}
			first := gen("Проверяю")
			play(first, 41)
			v.Answered.Store(true)
			close(r.answer)
			second := gen("Local answer")
			if mode == "finish" {
				play(second, 42)
				sendCloudGate(t, n, cloudGateClose(second, 42), cloudGateClose(first, 41))
				if len(cues) != 1 || cues[0] != searchCue {
					t.Fatal(cues)
				}
			} else {
				if err := n.Client(t.Context(), websocket.MessageBinary, cloudGateInput("q2", "Яндекс, стоп")); err != nil {
					t.Fatal(err)
				}
			}
			deadline := time.After(3 * time.Second)
			closed, ack := false, false
			for !closed || (mode == "interrupt" && !ack) {
				select {
				case <-deadline:
					t.Fatal("missing AAPI close or silent reply", closed, ack)
				case b := <-down:
					if len(b) >= 4 && binary.BigEndian.Uint32(b) == 41 {
						continue
					}
					if !bytes.HasPrefix(b, []byte("AAPI")) {
						t.Fatal("unexpected legacy frame or second audio stream")
					}
					f := wire.Decode(b, wire.ServerToClient)
					if sc := f.Server.GetStreamControl(); sc.GetClose() != nil {
						closed = sc.GetMessageId() == "q" && sc.GetStreamId() == 41
					}
					if ev := f.Server.GetEvent(); ev.GetHeader().GetRefMessageId() == "q2" && ev.GetAliceResponse() != nil {
						ack = !ev.GetAliceResponse().GetVoiceResponse().GetHasVoiceResponse()
					}
				}
			}
			if mode == "interrupt" {
				pending := map[string]bool{first: true, second: true}
				for len(pending) > 0 {
					b := nextCloudGate(t, up)
					id := wire.Decode(b, wire.ClientToServer).Client.GetEvent().GetCancelRequest().GetRequestMessageId()
					delete(pending, id)
				}
				play(first, 41)
				play(second, 42)
				sendCloudGate(t, n, cloudGateClose(first, 41), cloudGateClose(second, 42))
				assertCloudGateQuiet(t, down)
			}
		})
	}
}
