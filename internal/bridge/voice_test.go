package bridge

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	deferred "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/streaming"
	"google.golang.org/protobuf/proto"
)

func TestVoicePriority(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{}
	var classified, plain, agent int
	e := &Engine{PreferLLM: true, LLM: completionFunc(func(_ context.Context, _ []llm.Message, structured bool) (string, error) {
		if structured {
			classified++
			return "", errors.New("offline")
		}
		plain++
		return "Обычный ответ", nil
	}), Assistant: completionFunc(func(_ context.Context, _ []llm.Message, _ bool) (string, error) {
		agent++
		return "Ответ с данными", nil
	})}
	if err := e.SetRouting(cfg); err != nil {
		t.Fatal(err)
	}
	for request, want := range map[string]string{
		"Алиса, не включай свет": "llm", "как поставить таймер": "llm", "Сколько еще осталось на таймере?": "yandex",
		"Что сейчас играет": "yandex", "Стоп": "yandex", "Включи": "clarify", "Включи не свет, а музыку": "clarify", "Открой это": "clarify",
	} {
		if d := e.Decide(t.Context(), request); d.Route != want {
			t.Errorf("%s: %+v", request, d)
		}
	}
	for _, request := range []string{"Как устроена Вселенная?", "Что такое ночник?", "Что означает фраза поставь таймер на пять минут?", "Какая погода?", "А завтра?"} {
		if _, err := e.Resolve(t.Context(), request); err != nil {
			t.Fatal(err)
		}
	}
	if plain != 3 || agent != 2 || classified != 1 || companionPhrase("Алиса, ночник включи, пожалуйста!") != "включи ночник" {
		t.Fatal(plain, agent, classified)
	}
}

func TestVoiceSourceAndSuffix(t *testing.T) {
	for _, mode := range []string{"quick", "wait", "prefix", "mismatch"} {
		v := &llm.VoiceTurn{Model: "gpt-test"}
		v.Started.Store(true)
		v.Answered.Store(true)
		p := &nativeRequest{voice: v}
		var first string
		switch mode {
		case "wait":
			first = p.firstSpeech("")
		case "prefix", "mismatch":
			first = p.firstSpeech("Первый ответ.")
		}
		text := "Первый ответ. Конец."
		if mode == "mismatch" {
			text = "Другой ответ."
		}
		last := p.finalSpeech(text, text)
		if mode == "mismatch" {
			if last != "Ответ прервался." {
				t.Fatal(last)
			}
			continue
		}
		if strings.Count(first+last, "Чат Джи Пи Ти") != 1 || strings.Count(first+last, "Первый ответ.") != 1 || !strings.Contains(last, `voice="zahar"`) {
			t.Fatal(first, last)
		}
	}
}

func TestMidiSpokenProgressAndJoinedSentences(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	n, r, up, down := newCloudGateSession(t, "llm")
	n.VoiceModel = func() string { return "gpt-test" }
	n.ProgressAfter = 100 * time.Millisecond
	close(r.decision)
	var cues []string
	n.onProgress = func(id, text string) { cues = append(cues, text) }
	const id = "voice-stream"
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
	nextCloudGate(t, r.executing)
	n.mu.Lock()
	v := n.requests[id].voice
	n.mu.Unlock()
	v.Started.Store(true)
	waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
	waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
	part := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "DeferredAliceResponse")["directive"].(map[string]any)["payload"].(map[string]any)
	raw, err := base64.StdEncoding.DecodeString(part["serialized_response"].(string))
	var first deferred.TDeferedAliceResponseProto
	if err != nil || proto.Unmarshal(raw, &first) != nil || first.GetResponsePartialNum() != 1 || first.GetIsLast() {
		t.Fatal("invalid binary envelope")
	}
	var prev string
	feed := func(stream uint32, want string) {
		t.Helper()
		ev := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")["event"].(map[string]any)
		if spoken := ev["payload"].(map[string]any)["text"]; spoken != want {
			t.Fatalf("got %s want %s", spoken, want)
		}
		ref := ev["header"].(map[string]any)["messageId"].(string)
		send(websocket.MessageText, vinsDirective("TTS", "Speak", "speak", ref, int64(stream), map[string]any{"format": "Opus"}))
		if prev != "" {
			send(websocket.MessageText, vinsDirective("TTS", "Speak", "late", prev, int64(stream), map[string]any{"format": "Opus"}))
			stale, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": prev, "streamId": stream, "action": 0, "reason": 0}})
			send(websocket.MessageText, stale)
		}
		prev = ref
		send(websocket.MessageBinary, append(binary.BigEndian.AppendUint32(nil, stream), speechPacketFixture(stream, []byte{0xf8, 0x12, 0x34, byte(stream)})...))
		sc, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": ref, "streamId": stream, "action": 0, "reason": 0}})
		send(websocket.MessageText, sc)
	}
	if len(cues) != 0 {
		t.Fatal("journaled before audio")
	}
	feed(41, "Ожидаю ответа от Чат Джи Пи Ти.")
	if len(cues) != 1 || cues[0] != "Ожидаю ответа от Чат Джи Пи Ти." {
		t.Fatal(cues)
	}
	v.Prefixes <- "Local"
	feed(42, `<speaker voice="zahar">Local`)
	v.Answered.Store(true)
	close(r.answer)
	feed(43, `<speaker voice="zahar">answer`)
	var audio []byte
	var speakers int
	var final string
	for {
		b := nextCloudGate(t, down)
		f := wire.Decode(b, wire.ServerToClient)
		switch f.Kind() {
		case "TtsSpeak":
			speakers++
		case "opaque":
			audio = append(audio, b[4:]...)
		case "DeferredAliceResponse":
			if msg := f.Server.GetEvent().GetDeferredAliceResponse(); msg.GetIsLast() {
				final = msg.GetBaseResponse().GetText()
			}
		case "StreamControl":
			if speakers != 1 || final != "Local answer" {
				t.Fatal(speakers, final)
			}
			for stream := byte(41); stream < 44; stream++ {
				if bytes.Count(audio, []byte{0xf8, 0x12, 0x34, stream}) != 1 {
					t.Fatal("missing or repeated audio", stream)
				}
			}
			return
		}
	}
}

func TestCancelledTurnCannotCloseReusedStream(t *testing.T) {
	n, _, _, down := newCloudGateSession(t, "llm")
	ctx, cancel := context.WithCancel(t.Context())
	old := &nativeRequest{ctx: ctx, id: "old", ttsID: "oldTTS"}
	current := &nativeRequest{ctx: t.Context(), id: "current", ttsID: "newTTS", streaming: true}
	n.tts[old.ttsID] = old
	n.tts[current.ttsID] = current
	sendCloudGate(t, n, cloudGateSpeak(old.ttsID, 71))
	<-down
	cancel()
	old.canceled = true
	sendCloudGate(t, n, cloudGateSpeak(current.ttsID, 71))
	<-down
	packet := []byte{0xf8, 0x12, 0x34, 0x99}
	sendCloudGate(t, n, cloudGateSpeak(old.ttsID, 71), cloudGateClose(old.ttsID, 71))
	if n.streams[71] != current || n.blocked[71] != nil {
		t.Fatal("stale control detached new audio")
	}
	sendCloudGate(t, n, append(binary.BigEndian.AppendUint32(nil, 71), speechPacketFixture(71, packet)...), cloudGateClose(current.ttsID, 71))
	var audio []byte
	for len(down) > 0 {
		b := <-down
		f := wire.Decode(b, wire.ServerToClient)
		if f.Kind() == "opaque" {
			audio = append(audio, b[4:]...)
			continue
		}
		if sc := f.Server.GetStreamControl(); sc.GetClose() == nil || sc.GetMessageId() != current.id {
			t.Fatal("stale or misattributed control")
		}
	}
	if !current.audioClosed || bytes.Count(audio, packet) != 1 {
		t.Fatal("current audio not delivered")
	}
}
