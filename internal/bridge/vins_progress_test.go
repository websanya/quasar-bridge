package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

func TestMidiSlowVoice(t *testing.T) {
	for _, mode := range []string{"speech", "cancel", "supersede"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			n, r, up, down := newCloudGateSession(t, "llm")
			n.ProgressAfter = time.Millisecond
			n.ProgressInterval = 25 * time.Millisecond
			n.ShouldListen = true
			close(r.decision)
			n.resolver = &Engine{PreferLLM: true, LLM: completionFunc(func(ctx context.Context, _ []llm.Message, _ bool) (string, error) {
				select {
				case <-r.answer:
					return "Local answer", nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			})}
			const id = "voice-one"
			if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(id)); err != nil {
				t.Fatal(err)
			}
			send := func(k websocket.MessageType, b []byte) {
				t.Helper()
				if err := n.Server(ctx, k, b); err != nil {
					t.Fatal(err)
				}
			}
			send(websocket.MessageText, vinsDirective("ASR", "Result", "asr", id, 0, map[string]any{"endOfUtt": true, "responseCode": "OK", "recognition": []any{map[string]any{"normalized": "question"}}}))
			waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
			initial := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
			if initial["directive"].(map[string]any)["payload"].(map[string]any)["voice_response"].(map[string]any)["should_listen"] != true {
				t.Fatal("initial streaming envelope lost auto-listen")
			}
			if !initial["directive"].(map[string]any)["payload"].(map[string]any)["response"].(map[string]any)["is_streaming"].(bool) {
				t.Fatal("not streaming")
			}
			generate := func() string {
				ev := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")["event"].(map[string]any)
				return ev["header"].(map[string]any)["messageId"].(string)
			}
			feed := func(tts string, stream uint32, packet []byte) {
				send(websocket.MessageText, vinsDirective("TTS", "Speak", "speak", tts, int64(stream), map[string]any{"format": "Opus"}))
				send(websocket.MessageText, vinsDirective("TTS", "Timings", "timings", tts, 0, map[string]any{}))
				send(websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, stream), speechPacketFixture(stream, packet)...))
				sc, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": tts, "streamId": stream, "action": 0, "reason": 0}})
				send(websocket.MessageText, sc)
			}
			first := generate()
			bootstrap := []byte{0xf8, 0x12, 0x34, 0x56}
			feed(first, 42, bootstrap)
			if mode != "speech" {
				kind, b := websocket.MessageText, mustCancelVins(t, id)
				if mode == "supersede" {
					kind, b = websocket.MessageBinary, ptbfVoiceInputFrame("next")
				}
				if err := n.Client(ctx, kind, b); err != nil {
					t.Fatal(err)
				}
				for {
					msg := wire.Decode(nextCloudGate(t, down), wire.ServerToClient).Server
					if sc := msg.GetStreamControl(); sc != nil {
						if sc.GetClose() == nil || sc.GetStreamId() != 42 || sc.GetMessageId() != id {
							t.Fatal("wrong abort")
						}
						break
					}
				}
				close(r.answer)
				n.Close()
				for len(down) > 0 {
					if wire.Decode(<-down, wire.ServerToClient).Server.GetEvent().GetDeferredAliceResponse().GetIsLast() {
						t.Fatal("late answer")
					}
				}
				return
			}
			wait := 120 * time.Millisecond
			if os.Getenv("MIDI_LONG_TEST") == "1" {
				wait = 17 * time.Second
			}
			timer := time.NewTimer(wait)
			defer timer.Stop()
			partials, speaks := 0, 0
			var heard, answered bool
			final := []byte{0xf8, 0x56, 0x78, 0x90}
			for {
				select {
				case <-ctx.Done():
					t.Fatal("missing final close")
				case <-timer.C:
					if partials < 2 || speaks != 1 {
						t.Fatal("missing silent progress")
					}
					close(r.answer)
				case b := <-down:
					if bytes.HasPrefix(b, []byte("AAPI")) || bytes.Contains(b, bootstrap) {
						t.Fatal("unexpected data")
					}
					f := wire.Decode(b, wire.ServerToClient)
					switch f.Kind() {
					case "DeferredAliceResponse":
						part := f.Server.GetEvent().GetDeferredAliceResponse()
						partials++
						if !part.GetIsLast() && part.GetBaseResponse().GetShouldListen() {
							t.Fatal("armed on progress")
						}
						if answered || int(part.GetResponsePartialNum()) != partials {
							t.Fatal("out of order")
						}
						if part.GetIsLast() {
							answered = true
							if part.GetBaseResponse().GetText() != "Local answer" || !part.GetBaseResponse().GetShouldListen() {
								t.Fatal("wrong final")
							}
							second := generate()
							if first == second {
								t.Fatal("stale tts")
							}
							feed(second, 54, final)
						}
					case "TtsSpeak":
						speaks++
					case "opaque":
						if binary.BigEndian.Uint32(b) != 42 {
							t.Fatal("wrong stream")
						}
						heard = heard || bytes.Contains(b, final)
					case "StreamControl":
						sc := f.Server.GetStreamControl()
						if !answered || !heard || speaks != 1 || sc.GetMessageId() != id || sc.GetStreamId() != 42 || sc.GetClose() == nil {
							t.Fatal("wrong close")
						}
						return
					default:
						t.Fatalf("unexpected %s", f.Kind())
					}
				}
			}
		})
	}
}
func mustCancelVins(t *testing.T, id string) []byte {
	b, err := marshalVinsCancel(id)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMidiDeferredJournal(t *testing.T) {
	w := new(journal.Writer)
	defer w.Close()
	cfg := journal.DefaultConfig()
	cfg.Enabled = true
	cfg.Path = filepath.Join(t.TempDir(), "turns.jsonl")
	if err := w.Configure(cfg); err != nil {
		t.Fatal(err)
	}
	c := newConversation(w)
	c.client(ptbfVoiceInputFrame("turn"))
	c.server(vinsDirective("Vins", "VinsResponse", "resp", "turn", 0, map[string]any{"header": map[string]any{"request_id": "app"}, "response": map[string]any{"is_streaming": true}}), true)
	c.server(vinsDirective("Vins", "DeferredAliceResponse", "part", "", 0, map[string]any{"requestId": "app", "responsePartialNum": 1, "isLast": true, "baseResponse": map[string]any{"text": "answer", "voice": "spoken"}}), true)
	raw, err := os.ReadFile(cfg.Path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	var e journal.Event
	if err := json.Unmarshal(lines[len(lines)-1], &e); err != nil {
		t.Fatal(err)
	}
	if e.Request != journalID("turn") || e.Route != "yandex" || !e.Delivered || e.Text != "answer" || e.Speech != "spoken" || e.Event != "response" {
		t.Fatalf("bad event %+v", e)
	}
}

func TestMidiSDKRecovery(t *testing.T) {
	const input = "[local_request.cpp:185] operator() Vins.VoiceInput, messageId=m, requestId=r\n"
	const part = "[UniProxyRequest.cpp:548] operator() Got DeferredAliceResponse on request: r\n"
	const answer = "[alice_capability.cpp:1617] Got AliceDefered Response message: Text=hello, there, IsLast=1, Cancel=0, ChangedCards: [abc,]\n"
	for raw, want := range map[string]string{
		input + part + answer: "hello, there", input + answer: "", part + answer: "",
		input + part + strings.Replace(answer, "Cancel=0", "Cancel=1", 1):   "",
		input + part + strings.Replace(answer, "IsLast=1", "IsLast=0", 1):   "",
		input + part + strings.Replace(input, "=m,", "=other,", 1) + answer: "",
		input + strings.Replace(part, ": r", ": another", 1) + answer:       "",
	} {
		if got := midiReply(strings.NewReader(raw), "m"); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

func TestMidiTailDropsPartialLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 300000)+"\nlast\npartial"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := string(midiTail(path)); got != "last\n" {
		t.Fatalf("bad tail length %d", len(got))
	}
}

func TestMidiSlowVoiceFollowupHistory(t *testing.T) {
	for _, tc := range []struct {
		prev, source, route string
		want                bool
	}{
		{"Расскажи о Луне", "dialogue", "llm", true},
		{"Какая погода в Москве", "dialogue", "llm", false},
		{"Включи радио", "dialogue", "llm", false},
		{"Расскажи о Луне", "conversation", "music", false},
		{"Расскажи о Луне", "native_timer", "yandex", false},
	} {
		e := &Engine{PreferLLM: true, LLM: completionFunc(func(context.Context, []llm.Message, bool) (string, error) { panic("unexpected LLM") })}
		ctx, _, ticket := e.dialogue().Start(t.Context())
		if !e.dialogue().Commit(ctx, ticket, tc.prev, "answer", false) {
			t.Fatal("history")
		}
		p := &nativeRequest{ctx: e.Prepare(t.Context()), legacyVins: true}
		d := RouteDecision{Route: tc.route, Source: tc.source}
		if earlyVoiceListen(e, p, d, "А почему?") != tc.want {
			t.Fatal(tc)
		}
		p.isText = true
		if earlyVoiceListen(e, p, d, "А почему?") {
			t.Fatal("text input")
		}
	}
}
