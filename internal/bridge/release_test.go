package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/sound"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

func TestReleaseFarewells(t *testing.T) {
	e := &Engine{PreferLLM: true}
	for in, want := range map[string]string{"Пока": "Пока!", "Алиса, до свидания!": "До встречи!", "Спокойной ночи, Яндекс.": "Спокойной ночи!", "пока-пока": "Пока!"} {
		ctx := reply.WithPolicy(t.Context())
		d := e.Decide(ctx, in)
		r, err := e.ResolveDecision(ctx, in, d)
		if err != nil || d.Source != "local_farewell" || r.Route != "local" || r.Answer != want || reply.ListeningAllowed(ctx) {
			t.Fatal(in, r, err)
		}
	}
	for _, s := range []string{"Пока не включай свет", "скажи пока", "пока, поставь таймер", "что значит до свидания", "спокойной ночи малыши", "пока я сплю", "«пока»"} {
		if farewell(s) != "" {
			t.Fatal(s)
		}
	}
}

func TestReleaseNightlight(t *testing.T) {
	for in, want := range map[string]string{
		"Выключай ночник": "выключи ночник", "зажигай мне пожалуйста теплый ночник на 5 минут": "включи ночник на 5 минут",
		"Погаси ночник": "выключи ночник", "Ночник отключай": "выключи ночник", "Яндекс, включай ночник": "включи ночник",
		"не выключай ночник": "", "ночник пока не гаси": "", "ночник включи и гаси": "", "включай ночник в зале": "", "погаси ночник на час": "", "расскажи как выключить ночник": "",
	} {
		if nightlightCommand(in) != want {
			t.Fatal(in)
		}
	}
}

func TestReleaseNoSpeech(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 8, 0, time.UTC)
	start := "[1:2] [2026-01-02 03:04:01.100] [speechkit] [info] [VoiceServiceState.cpp:812] onStartVoiceInput header = Vins.VoiceInput, messageId=one, requestId=app, recognizer_ = 0\n"
	end := "[1:3] [2026-01-02 03:04:07.990] [sdk] [warning] [alice_capability.cpp:632] onRecognitionError: requestId=app, error=NoSpeechDetectedError\n"
	for _, log := range []string{start + end, start + strings.Replace(end, "requestId=app", "reqId='app'", 1)} {
		if !matchedSilence([]byte(log), "one", now) {
			t.Fatal("not confirmed")
		}
		if matchedSilence([]byte(log), "on", now) || matchedSilence([]byte(log), "one", now.Add(3*time.Second)) {
			t.Fatal("loose match")
		}
	}
	for _, log := range []string{end, start, start + strings.Replace(end, "=app", "=apple", 1), start + strings.Replace(end, "NoSpeechDetectedError", "PlayerError", 1), end + start, start + start + end} {
		if matchedSilence([]byte(log), "one", now) {
			t.Fatal("unrelated")
		}
	}
	yes := func(string) bool { return true }
	for _, tc := range []struct{ raw, want string }{
		{`"error":"unknown sdk code"`, "no_speech"},
		{`"error":"timeout"`, "error"},
		{`"error":"opaque","cancelled":true`, "canceled"},
		{`"error":"opaque","timestamps":{"onPlayerBegin":1}`, "error"},
	} {
		r := playbackReport(wire.Decode(statFrame(`{"refMessageId":"one",`+tc.raw+`}`), wire.ClientToServer).Client.GetEvent().GetRequestStat())
		if out := classifySilence(r, "one", time.Now(), yes); out.Playback != tc.want || out.Playback == "no_speech" && out.ErrorClass != "none" {
			t.Fatal(out)
		}
		if classifySilence(r, "one", time.Time{}, yes).Playback != r.Playback {
			t.Fatal("nonempty")
		}
	}
}

func TestReleaseSilenceRace(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, change := range []string{"same", "cancel", "tts", "new"} {
			p := &nativeRequest{emptyFinalAt: time.Now(), legacyVins: legacy, plumVoice: !legacy}
			n := &Native{requests: map[string]*nativeRequest{"q": p}}
			r := n.applyPlayback("q", journal.Event{Playback: "error", ErrorClass: "other"}, func(string) bool {
				n.mu.Lock()
				defer n.mu.Unlock()
				switch change {
				case "cancel":
					p.canceled = true
				case "tts":
					p.ttsStarted = true
				case "new":
					n.requests["q"] = &nativeRequest{}
				}
				return true
			})
			if r.Playback != map[string]string{"same": "no_speech", "cancel": "canceled", "tts": "error", "new": "error"}[change] || (change == "new" && n.requests["q"].playbackDone) {
				t.Fatal(change, r)
			}
		}
	}
}

func TestReleaseStopReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var out bytes.Buffer
	attempts := 0
	dial := func(context.Context) (net.Conn, error) {
		a, b := net.Pipe()
		attempts++
		i := attempts
		go func() {
			defer b.Close()
			var sub bytes.Buffer
			_ = writeQuasarIPC(&sub, ipcAudioListen, ipcBytes(nil, 3, nil))
			buf := make([]byte, sub.Len())
			if _, err := io.ReadFull(b, buf); err != nil || !bytes.Equal(buf, sub.Bytes()) {
				return
			}
			if i < 3 {
				_, _ = b.Read(buf)
				return
			}
			// Even the third subscription is initially starved of PCM.
			time.Sleep(2 * 60 * time.Millisecond)
			src := ipcBytes(nil, 2, []byte("vqe_0"))
			src = ipcBytes(src, 3, []byte{1, 2, 3, 4})
			_ = writeQuasarIPC(b, ipcAudioData, ipcBytes(nil, 1, src))
			_, _ = b.Write([]byte{0, 0, 0, 0})
		}()
		return a, nil
	}
	if err := streamStopMic(ctx, &out, dial, 60*time.Millisecond); err != errStopFrame || attempts != 3 || !bytes.Equal(out.Bytes(), []byte{1, 2, 3, 4}) {
		t.Fatal(attempts, out.Len(), err)
	}
	calls := 0
	bad := func(context.Context) (net.Conn, error) { calls++; return nil, errors.New("private") }
	if err := streamStopMic(ctx, io.Discard, bad, time.Second); calls != 3 || stopClass(err) != "connect" {
		t.Fatal("retry budget")
	}
	cancel()
	if err := streamStopMic(ctx, io.Discard, bad, time.Second); calls != 3 || !errors.Is(err, context.Canceled) {
		t.Fatal("late reconnect")
	}
}

func TestReleaseMedia(t *testing.T) {
	for _, mode := range []string{"plum", "vins", "silent", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			n, r, up, down := newCloudGateSession(t, "external_media")
			n.ProgressAfter = 2 * time.Millisecond
			n.ProgressInterval = 10 * time.Millisecond
			n.ShouldListen = true
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			close(r.decision)
			n.onProgress = func(id, s string) {
				if id != "q" || s != mediaCue {
					t.Error("wrong cue")
				}
			}
			legacy := mode == "vins"
			if !legacy {
				n.EnablePlumSpeech()
			}
			n.listenStop = func(context.Context) (bool, error) { t.Error("media opened microphone"); return false, nil }
			send := func(k websocket.MessageType, b []byte) {
				t.Helper()
				if err := n.Server(ctx, k, b); err != nil {
					t.Fatal(err)
				}
			}
			input := cloudGateInput("q", "apple music")
			if legacy {
				input = ptbfVoiceInputFrame("q")
			}
			if err := n.Client(ctx, websocket.MessageBinary, input); err != nil {
				t.Fatal(err)
			}
			if legacy {
				send(websocket.MessageText, vinsDirective("ASR", "Result", "asr", "q", 0, map[string]any{"endOfUtt": true, "responseCode": "OK", "recognition": []any{map[string]any{"normalized": "apple music"}}}))
			}
			work := nextCloudGate(t, r.executing)
			feed := func(stream uint32, want string) {
				var id string
				if legacy {
					ev := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")["event"].(map[string]any)
					if ev["payload"].(map[string]any)["text"] != want {
						t.Fatal("vins speech")
					}
					id = ev["header"].(map[string]any)["messageId"].(string)
					send(websocket.MessageText, vinsDirective("TTS", "Speak", "speak", id, int64(stream), map[string]any{"format": "Opus"}))
				} else {
					for id == "" {
						ev := wire.Decode(nextCloudGate(t, up), wire.ClientToServer).Client.GetEvent()
						if g := ev.GetTtsGenerate(); g != nil {
							if g.GetText() != want {
								t.Fatal("aapi speech")
							}
							id = ev.GetHeader().GetMessageId()
						}
					}
					sendCloudGate(t, n, cloudGateSpeak(id, stream))
				}
				send(websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, stream), speechPacketFixture(stream, []byte{0xf8, 1, 2, 3})...))
				if legacy {
					sc, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": id, "streamId": stream, "action": 0, "reason": 0}})
					send(websocket.MessageText, sc)
				} else {
					sendCloudGate(t, n, cloudGateClose(id, stream))
				}
			}
			feed(41, mediaCue)
			// At least two empty continuations before the endpoint responds.
			parts := 0
			for parts < 3 {
				f := wire.Decode(nextCloudGate(t, down), wire.ServerToClient)
				if d := f.Server.GetEvent().GetDeferredAliceResponse(); d != nil {
					if d.GetIsLast() || len(d.GetBaseResponse().GetDirectives()) != 0 {
						t.Fatal("early action")
					}
					parts++
				}
			}
			if mode == "cancel" {
				if err := n.Client(ctx, websocket.MessageBinary, cloudGateInput("new", "стоп")); err != nil {
					t.Fatal(err)
				}
				select {
				case <-work.Done():
				case <-ctx.Done():
					t.Fatal("media request not canceled")
				}
				if sound.Play(work, sound.Request{URL: "https://example.org/a.mp3"}) == nil {
					t.Fatal("stale sound")
				}
				return
			}
			reply.SuppressListening(work)
			if err := sound.Play(work, sound.Request{URL: "https://example.org/a.mp3", Speak: mode != "silent"}); err != nil {
				t.Fatal(err)
			}
			close(r.answer)
			if mode != "silent" {
				feed(42, "Local answer")
			}
			for {
				f := wire.Decode(nextCloudGate(t, down), wire.ServerToClient)
				if d := f.Server.GetEvent().GetDeferredAliceResponse(); d.GetIsLast() {
					b := d.GetBaseResponse()
					if b.GetShouldListen() || len(b.GetDirectives()) != 1 || b.GetDirectives()[0].GetName() != "audio_play" {
						t.Fatal("incorrect media handoff")
					}
					break
				}
			}
		})
	}
}
