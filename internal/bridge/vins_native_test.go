package bridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/coder/websocket"
	speechkit "github.com/skrashevich/quasar-go-genproto/proto/alice/cuttlefish/library/speechkit_proto"
	common "github.com/skrashevich/quasar-go-genproto/proto/alice/megamind/protos/common"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/skrashevich/quasar-bridge/internal/sound"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

const vinsTestText = "включи мещеру в эпл музыке"

type vinsTestResolver struct {
	release chan struct{}
	route   string
	answer  string
}

func (r vinsTestResolver) Resolve(ctx context.Context, text string) (Resolution, error) {
	select {
	case <-r.release:
	case <-ctx.Done():
		return Resolution{}, ctx.Err()
	}
	if text != vinsTestText {
		return Resolution{}, fmt.Errorf("unexpected text %q", text)
	}
	if r.route == "music" {
		if err := sound.Play(ctx, sound.Request{URL: "http://192.0.2.10:18102/stream.mp3", Title: "Мещера", Speak: true, Live: true}); err != nil {
			return Resolution{}, err
		}
	}
	return Resolution{Route: r.route, Answer: r.answer}, nil
}

func ptbfVoiceInputFrame(id string) []byte {
	req := &request.TAliceRequestProto{Request: &request.TAliceRequestProto_TRequest{Event: &common.TEvent{Type: new(common.EEventType_voice_input)}}}
	reqBytes, err := proto.Marshal(req)
	if err != nil {
		panic(err)
	}
	msg := &speechkit.TSpeechkitMessage{
		Header:  &speechkit.TMessageHeader{MessageId: new(id), Name: new("VoiceInput")},
		Payload: &anypb.Any{TypeUrl: "type.googleapis.com/NAlice.TAliceRequestProto", Value: reqBytes},
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		panic(err)
	}
	return append([]byte("PTBF"), data...)
}

func vinsDirective(namespace, name, messageID, refMessageID string, streamID int64, payload any) []byte {
	h := map[string]any{"namespace": namespace, "name": name, "messageId": messageID}
	if refMessageID != "" {
		h["refMessageId"] = refMessageID
	}
	if streamID != 0 {
		h["streamId"] = streamID
	}
	b, err := json.Marshal(map[string]any{"directive": map[string]any{"header": h, "payload": payload}})
	if err != nil {
		panic(err)
	}
	return b
}

func waitVinsEnvelope(t *testing.T, ctx context.Context, ch <-chan []byte, rootKey, namespace, name string) map[string]any {
	t.Helper()
	for {
		select {
		case b := <-ch:
			var ev map[string]any
			if err := json.Unmarshal(b, &ev); err != nil {
				continue
			}
			inner, _ := ev[rootKey].(map[string]any)
			if inner == nil {
				continue
			}
			h, _ := inner["header"].(map[string]any)
			if h == nil {
				continue
			}
			if h["namespace"] == namespace && h["name"] == name {
				return ev
			}
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s %s.%s", rootKey, namespace, name)
		}
	}
}

func TestLegacyVinsLocalMusicRouteHoldsCloudAndPlaysStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "music", answer: "Включаю Мещеру в Apple Music"})
	defer n.Close()

	const requestID = "midi-voice-1"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-up:
	case <-ctx.Done():
		t.Fatal("no gated cloud input")
	}

	asr := vinsDirective("ASR", "Result", "asr-1", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}

	earlyCloud := vinsDirective("Vins", "VinsResponse", "cloud-vins-1", requestID, 0, map[string]any{
		"header":         map[string]any{"request_id": "req-cloud", "response_id": "resp-cloud", "dialog_id": "dlg-cloud"},
		"voice_response": map[string]any{"output_speech": map[string]any{"type": "Simple", "text": "Сейчас включу"}, "has_voice_response": true, "should_listen": false},
		"response": map[string]any{
			"card":  map[string]any{"type": "simple_text", "text": "Сейчас включу"},
			"cards": []any{map[string]any{"type": "simple_text", "text": "Сейчас включу"}},
			"directives": []any{
				map[string]any{"type": "client_action", "name": "audio_play", "payload": map[string]any{"marker": "cloud-music"}},
			},
		},
	})
	if err := n.Server(ctx, websocket.MessageText, earlyCloud); err != nil {
		t.Fatal(err)
	}
	cloudTTS := vinsDirective("TTS", "Speak", "cloud-tts-1", requestID, 42, map[string]any{"format": "audio/opus"})
	if err := n.Server(ctx, websocket.MessageText, cloudTTS); err != nil {
		t.Fatal(err)
	}
	cloudAudio := append(binary.BigEndian.AppendUint32(nil, 42), []byte("cloud-opus-bytes")...)
	if err := n.Server(ctx, websocket.MessageBinary, cloudAudio); err != nil {
		t.Fatal(err)
	}
	cloudClose, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": "cloud-tts-1", "streamId": 42, "action": 0, "reason": 0}})
	if err := n.Server(ctx, websocket.MessageText, cloudClose); err != nil {
		t.Fatal(err)
	}

	select {
	case b := <-down:
		if !bytes.Equal(b, asr) {
			t.Fatalf("unexpected downstream frame before routing: %s", b)
		}
	case <-ctx.Done():
		t.Fatal("no ASR forwarding")
	}

	close(release)

	cancelEv := waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
	cancelPayload, _ := cancelEv["event"].(map[string]any)["payload"].(map[string]any)
	if cancelPayload["requestMessageId"] != requestID || cancelPayload["reason"] != "local_execution" {
		t.Fatalf("cancel payload=%v", cancelPayload)
	}

	respEv := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
	respDir, _ := respEv["directive"].(map[string]any)
	respHeader, _ := respDir["header"].(map[string]any)
	if respHeader["refMessageId"] != requestID {
		t.Fatalf("VinsResponse refMessageId=%v, want %s", respHeader["refMessageId"], requestID)
	}
	respPayload, _ := respDir["payload"].(map[string]any)
	voiceResp, _ := respPayload["voice_response"].(map[string]any)
	if voiceResp["has_voice_response"] != true || voiceResp["should_listen"] != true {
		t.Fatalf("voice_response=%v", voiceResp)
	}
	if output, _ := voiceResp["output_speech"].(map[string]any); output["text"] != "Включаю Мещеру в Apple Music" {
		t.Fatalf("output_speech=%v", output)
	}
	body, _ := respPayload["response"].(map[string]any)
	dirs, _ := body["directives"].([]any)
	if len(dirs) != 2 {
		t.Fatalf("directives=%v; cloud audio_play must be dropped", dirs)
	}
	placeholder, _ := dirs[0].(map[string]any)
	if placeholder["type"] != "client_action" || placeholder["name"] != "tts_play_placeholder" || placeholder["sub_name"] != "tts_play_placeholder" {
		t.Fatalf("placeholder=%v", placeholder)
	}
	play, _ := dirs[1].(map[string]any)
	if play["type"] != "client_action" || play["name"] != "audio_play" || play["sub_name"] != "audio_play" {
		t.Fatalf("audio_play directive=%v", play)
	}
	playPayload, _ := play["payload"].(map[string]any)
	stream, _ := playPayload["stream"].(map[string]any)
	if stream["type"] != "FmRadio" || stream["url"] != "http://192.0.2.10:18102/stream.mp3" {
		t.Fatalf("stream=%v", stream)
	}

	genEv := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")
	genEvent, _ := genEv["event"].(map[string]any)
	genHeader, _ := genEvent["header"].(map[string]any)
	ttsID, _ := genHeader["messageId"].(string)
	if ttsID == "" {
		t.Fatal("TTS.Generate without messageId")
	}

	speak := vinsDirective("TTS", "Speak", "cloud-tts-2", ttsID, 43, map[string]any{"format": "audio/opus"})
	if err := n.Server(ctx, websocket.MessageText, speak); err != nil {
		t.Fatal(err)
	}
	speakEv := waitVinsEnvelope(t, ctx, down, "directive", "TTS", "Speak")
	speakHeader, _ := speakEv["directive"].(map[string]any)["header"].(map[string]any)
	if speakHeader["refMessageId"] != requestID {
		t.Fatalf("TTS.Speak refMessageId=%v, want %s", speakHeader["refMessageId"], requestID)
	}
}

func TestLegacyVinsYandexRouteReplaysHeldCloudAndSendsJSONContinue(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "yandex"})
	defer n.Close()

	const requestID = "midi-voice-2"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-up:
	case <-ctx.Done():
		t.Fatal("no gated cloud input")
	}

	asr := vinsDirective("ASR", "Result", "asr-2", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}

	earlyCloud := vinsDirective("Vins", "VinsResponse", "cloud-vins-2", requestID, 0, map[string]any{
		"header":         map[string]any{"request_id": "req-cloud", "response_id": "resp-cloud", "dialog_id": "dlg-cloud"},
		"voice_response": map[string]any{"output_speech": map[string]any{"type": "Simple", "text": "Сейчас включу"}, "has_voice_response": true, "should_listen": false},
		"response": map[string]any{
			"card":  map[string]any{"type": "simple_text", "text": "Сейчас включу"},
			"cards": []any{map[string]any{"type": "simple_text", "text": "Сейчас включу"}},
			"directives": []any{
				map[string]any{"type": "client_action", "name": "audio_play", "payload": map[string]any{"marker": "cloud-music"}},
			},
		},
	})
	if err := n.Server(ctx, websocket.MessageText, earlyCloud); err != nil {
		t.Fatal(err)
	}

	close(release)

	contEv := waitVinsEnvelope(t, ctx, up, "event", "System", "ContinueRequest")
	contPayload, _ := contEv["event"].(map[string]any)["payload"].(map[string]any)
	if contPayload["requestMessageId"] != requestID {
		t.Fatalf("ContinueRequest payload=%v", contPayload)
	}

	var gotASR, gotReplay bool
	for range 2 {
		select {
		case b := <-down:
			switch {
			case bytes.Equal(b, asr):
				gotASR = true
			case bytes.Equal(b, earlyCloud):
				gotReplay = true
			default:
				t.Fatalf("altered downstream frame: %s", b)
			}
		case <-ctx.Done():
			t.Fatal("missing downstream frames")
		}
	}
	if !gotASR || !gotReplay {
		t.Fatalf("asr_forwarded=%v cloud_replayed=%v", gotASR, gotReplay)
	}
}

func TestLegacyVinsEarlyServerActionDroppedOnLocalRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "llm", answer: "Готово"})
	defer n.Close()

	const requestID = "midi-voice-3"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-up:
	case <-ctx.Done():
		t.Fatal("no gated cloud input")
	}

	asr := vinsDirective("ASR", "Result", "asr-3", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}

	earlyCloud := vinsDirective("Vins", "VinsResponse", "cloud-vins-3", requestID, 0, map[string]any{
		"header":         map[string]any{"request_id": "req-cloud", "response_id": "resp-cloud", "dialog_id": "dlg-cloud"},
		"voice_response": map[string]any{"output_speech": map[string]any{"type": "Simple", "text": "Сейчас включу"}, "has_voice_response": true, "should_listen": false},
		"response": map[string]any{
			"card":  map[string]any{"type": "simple_text", "text": "Сейчас включу"},
			"cards": []any{map[string]any{"type": "simple_text", "text": "Сейчас включу"}},
			"directives": []any{
				map[string]any{"type": "server_action", "name": "show_modal", "payload": map[string]any{"marker": "cloud-modal"}},
			},
		},
	})
	if err := n.Server(ctx, websocket.MessageText, earlyCloud); err != nil {
		t.Fatal(err)
	}

	select {
	case b := <-down:
		if !bytes.Equal(b, asr) {
			t.Fatalf("unexpected downstream frame before routing: %s", b)
		}
	case <-ctx.Done():
		t.Fatal("no ASR forwarding")
	}

	close(release)

	cancelEv := waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
	cancelPayload, _ := cancelEv["event"].(map[string]any)["payload"].(map[string]any)
	if cancelPayload["requestMessageId"] != requestID {
		t.Fatalf("cancel payload=%v", cancelPayload)
	}

	respEv := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
	respDir, _ := respEv["directive"].(map[string]any)
	respHeader, _ := respDir["header"].(map[string]any)
	if respHeader["refMessageId"] != requestID {
		t.Fatalf("VinsResponse refMessageId=%v, want %s", respHeader["refMessageId"], requestID)
	}
	respPayload, _ := respDir["payload"].(map[string]any)
	body, _ := respPayload["response"].(map[string]any)
	dirs, _ := body["directives"].([]any)
	if len(dirs) == 0 {
		t.Fatalf("local reply lost its directives: %v", dirs)
	}
	placeholder, _ := dirs[0].(map[string]any)
	if placeholder["type"] != "client_action" || placeholder["name"] != "tts_play_placeholder" {
		t.Fatalf("placeholder=%v", placeholder)
	}
	for _, d := range dirs {
		dm, _ := d.(map[string]any)
		if dm["type"] == "server_action" {
			t.Fatalf("held cloud server_action leaked into local reply: %v", d)
		}
	}

	for {
		select {
		case b := <-down:
			if bytes.Equal(b, earlyCloud) {
				t.Fatalf("held cloud server_action frame replayed on local route: %s", b)
			}
		default:
			return
		}
	}
}

func TestLegacyVinsEarlyServerActionReplayedOnYandexRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "yandex"})
	defer n.Close()

	const requestID = "midi-voice-4"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-up:
	case <-ctx.Done():
		t.Fatal("no gated cloud input")
	}

	asr := vinsDirective("ASR", "Result", "asr-4", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}

	earlyCloud := vinsDirective("Vins", "VinsResponse", "cloud-vins-4", requestID, 0, map[string]any{
		"header":         map[string]any{"request_id": "req-cloud", "response_id": "resp-cloud", "dialog_id": "dlg-cloud"},
		"voice_response": map[string]any{"output_speech": map[string]any{"type": "Simple", "text": "Сейчас включу"}, "has_voice_response": true, "should_listen": false},
		"response": map[string]any{
			"card":  map[string]any{"type": "simple_text", "text": "Сейчас включу"},
			"cards": []any{map[string]any{"type": "simple_text", "text": "Сейчас включу"}},
			"directives": []any{
				map[string]any{"type": "server_action", "name": "show_modal", "payload": map[string]any{"marker": "cloud-modal"}},
			},
		},
	})
	if err := n.Server(ctx, websocket.MessageText, earlyCloud); err != nil {
		t.Fatal(err)
	}

	close(release)

	contEv := waitVinsEnvelope(t, ctx, up, "event", "System", "ContinueRequest")
	contPayload, _ := contEv["event"].(map[string]any)["payload"].(map[string]any)
	if contPayload["requestMessageId"] != requestID {
		t.Fatalf("ContinueRequest payload=%v", contPayload)
	}

	var gotASR, gotReplay bool
	for range 2 {
		select {
		case b := <-down:
			switch {
			case bytes.Equal(b, asr):
				gotASR = true
			case bytes.Equal(b, earlyCloud):
				gotReplay = true
			default:
				t.Fatalf("altered downstream frame: %s", b)
			}
		case <-ctx.Done():
			t.Fatal("missing downstream frames")
		}
	}
	if !gotASR || !gotReplay {
		t.Fatalf("asr_forwarded=%v cloud_replayed=%v", gotASR, gotReplay)
	}
}

func TestMarshalVinsContinueCancelEnvelope(t *testing.T) {
	var env struct {
		Event struct {
			Header  map[string]any `json:"header"`
			Payload map[string]any `json:"payload"`
		} `json:"event"`
	}

	b, err := marshalVinsContinue("req-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatal(err)
	}
	if env.Event.Header["namespace"] != "System" {
		t.Fatalf("continue namespace = %v, want System", env.Event.Header["namespace"])
	}
	if _, ok := env.Event.Header["refMessageId"]; ok {
		t.Fatalf("continue refMessageId = %v, want absent", env.Event.Header["refMessageId"])
	}
	if env.Event.Payload["requestMessageId"] != "req-1" {
		t.Fatalf("continue payload = %+v", env.Event.Payload)
	}

	env = struct {
		Event struct {
			Header  map[string]any `json:"header"`
			Payload map[string]any `json:"payload"`
		} `json:"event"`
	}{}
	b, err = marshalVinsCancel("req-2")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatal(err)
	}
	if env.Event.Header["namespace"] != "System" {
		t.Fatalf("cancel namespace = %v, want System", env.Event.Header["namespace"])
	}
	if _, ok := env.Event.Header["refMessageId"]; ok {
		t.Fatalf("cancel refMessageId = %v, want absent", env.Event.Header["refMessageId"])
	}
	if env.Event.Payload["reason"] != "local_execution" {
		t.Fatalf("cancel payload = %+v", env.Event.Payload)
	}
	if _, ok := env.Event.Payload["local_execution"]; ok {
		t.Fatalf("cancel local_execution = %#v, want absent", env.Event.Payload["local_execution"])
	}
}

func TestLegacyVinsHoldsStreamingDeferredAndTimingsUntilLocalReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "music", answer: "Включаю Мещеру."})
	defer n.Close()

	const requestID = "midi-stream-1"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	<-up

	// Speaker sends its own VINS ContinueRequest with header refMessageId only;
	// Native.Client must intercept and hold it instead of leaking it upstream.
	speakerCont, _ := json.Marshal(map[string]any{
		"event": map[string]any{
			"header":  map[string]any{"namespace": "System", "name": "ContinueRequest", "messageId": "cont-1", "refMessageId": requestID},
			"payload": map[string]any{},
		},
	})
	if err := n.Client(ctx, websocket.MessageText, speakerCont); err != nil {
		t.Fatal(err)
	}
	select {
	case leaked := <-up:
		t.Fatalf("speaker ContinueRequest leaked upstream before routing: %s", leaked)
	default:
	}

	asr := vinsDirective("ASR", "Result", "asr-s1", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}
	if got := <-down; !bytes.Equal(got, asr) {
		t.Fatalf("unexpected frame instead of ASR: %s", got)
	}

	// Simulate exact live Midi sequence: VinsResponse -> 2x DeferredAliceResponse -> TtsSpeak -> Timings -> StreamControl.
	cloudVins := vinsDirective("Vins", "VinsResponse", "vins-m1", requestID, 0, map[string]any{
		"header":   map[string]any{"request_id": "app-req-1"},
		"response": map[string]any{"is_streaming": true, "directives": []any{map[string]any{"type": "client_action", "name": "tts_play_placeholder"}}},
	})
	deferred1 := vinsDirective("Vins", "DeferredAliceResponse", "def-1", requestID, 0, map[string]any{
		"RequestId": "app-req-1", "ResponsePartialNum": 1, "IsLast": false,
		"BaseResponse": map[string]any{"Text": "Включаю Яндекс Музыку"},
	})
	// Second deferred chunk correlates only by RequestId (empty refMessageId).
	deferred2 := vinsDirective("Vins", "DeferredAliceResponse", "def-2", "", 0, map[string]any{
		"request_id": "app-req-1", "response_partial_num": 2, "is_last": true,
		"base_response": map[string]any{"text": "Готово", "directives": []any{map[string]any{"type": "client_action", "name": "audio_play"}}},
	})
	cloudSpeak := vinsDirective("TTS", "Speak", "tts-m1", requestID, 55, map[string]any{"format": "Opus"})
	// Timings referencing TTS.Speak's messageId.
	cloudTimings := vinsDirective("TTS", "Timings", "tim-1", "tts-m1", 55, map[string]any{})
	cloudClose, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": "tts-m1", "streamId": 55, "action": 0, "reason": 0}})

	for _, f := range [][]byte{cloudVins, deferred1, deferred2, cloudSpeak, cloudTimings, cloudClose} {
		if err := n.Server(ctx, websocket.MessageText, f); err != nil {
			t.Fatalf("Server(%s) failed: %v", wire.Decode(f, wire.ServerToClient).Kind(), err)
		}
	}
	select {
	case leaked := <-down:
		t.Fatalf("cloud streaming frame leaked to speaker while tonearm was resolving: %s", leaked)
	default:
	}

	close(release)

	_ = waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
	respEv := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
	respDir, _ := respEv["directive"].(map[string]any)
	respHeader, _ := respDir["header"].(map[string]any)
	if respHeader["refMessageId"] != requestID {
		t.Fatalf("VinsResponse refMessageId=%v, want %s", respHeader["refMessageId"], requestID)
	}
	respPayload, _ := respDir["payload"].(map[string]any)
	voiceResp, _ := respPayload["voice_response"].(map[string]any)
	if outSpeech, _ := voiceResp["output_speech"].(map[string]any); outSpeech["text"] != "Включаю Мещеру." {
		t.Fatalf("output_speech=%v, want local answer", outSpeech)
	}

	// Late cloud frames arriving after local resolution (correlated only by
	// request_id or learned cloud TTS messageId) must still resolve to p and
	// be dropped instead of leaking to maind.
	lateDeferred := vinsDirective("Vins", "DeferredAliceResponse", "def-late", "", 0, map[string]any{
		"request_id": "app-req-1", "response_partial_num": 3, "is_last": true,
		"base_response": map[string]any{"text": "поздний облачный чанк"},
	})
	lateTimings := vinsDirective("TTS", "Timings", "tim-late", "tts-m1", 55, map[string]any{})
	for _, f := range [][]byte{lateDeferred, lateTimings} {
		if err := n.Server(ctx, websocket.MessageText, f); err != nil {
			t.Fatalf("late Server frame failed: %v", err)
		}
	}
	select {
	case leaked := <-down:
		t.Fatalf("late cloud frame leaked downstream after local resolution: %s", leaked)
	default:
	}
}

func TestLegacyVinsMalformedDeferredFailsClosedInHoldCloud(t *testing.T) {
	ctx, cancelReq := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReq()
	n := NewNative(ctx,
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		vinsTestResolver{release: make(chan struct{}), route: "llm"})
	defer n.Close()
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame("req-malformed")); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"directive":{"header":{"namespace":"Vins","name":"DeferredAliceResponse","messageId":"m-bad","refMessageId":"req-malformed"},"payload":{"base_response":{"directives":"not-an-array"}}}}`)
	f := wire.Decode(raw, wire.ServerToClient)
	held, err := n.holdCloud(f, websocket.MessageText, raw)
	if !held || err == nil {
		t.Fatalf("holdCloud = %v, %v; want held=true and fail-closed error", held, err)
	}
}

func TestLegacyVinsClientApprovalForwardsLateSpeakerContinueOnYandexRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "yandex"})
	defer n.Close()

	// Build a PTBF VoiceInput that already has wait_client_approval = true from maind.
	const requestID = "midi-approval-1"
	gatedInput, err := wire.EnableApproval(wire.Decode(ptbfVoiceInputFrame(requestID), wire.ClientToServer))
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Client(ctx, websocket.MessageBinary, gatedInput); err != nil {
		t.Fatal(err)
	}
	<-up

	asr := vinsDirective("ASR", "Result", "asr-a1", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}
	<-down

	close(release)

	// Wait briefly: bridge must NOT fabricate a ContinueRequest before maind approves.
	time.Sleep(30 * time.Millisecond)
	select {
	case fabricated := <-up:
		t.Fatalf("bridge fabricated ContinueRequest when clientApproval was true: %s", fabricated)
	default:
	}

	// Now maind sends its own ContinueRequest; bridge must forward it verbatim.
	speakerCont := []byte(`{"event":{"header":{"namespace":"System","name":"ContinueRequest","messageId":"cont-late","refMessageId":"` + requestID + `"},"payload":{}}}`)
	if err := n.Client(ctx, websocket.MessageText, speakerCont); err != nil {
		t.Fatal(err)
	}
	select {
	case forwarded := <-up:
		if !bytes.Equal(forwarded, speakerCont) {
			t.Fatalf("forwarded=%s, want verbatim %s", forwarded, speakerCont)
		}
	case <-ctx.Done():
		t.Fatal("speaker ContinueRequest was not forwarded upstream")
	}
}

func TestLegacyVinsYandexRouteReplaysStreamingSequenceInOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "yandex"})
	defer n.Close()

	const requestID = "midi-replay-seq-1"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	<-up

	asr := vinsDirective("ASR", "Result", "asr-r1", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}
	if got := <-down; !bytes.Equal(got, asr) {
		t.Fatalf("expected ASR passthrough, got %s", got)
	}

	cloudClose, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": "tts-r1", "streamId": 66, "action": 0, "reason": 0}})
	seq := [][]byte{
		vinsDirective("Vins", "VinsResponse", "vins-r1", requestID, 0, map[string]any{
			"header":   map[string]any{"request_id": "app-r1"},
			"response": map[string]any{"is_streaming": true, "directives": []any{map[string]any{"type": "client_action", "name": "tts_play_placeholder"}}},
		}),
		vinsDirective("Vins", "DeferredAliceResponse", "def-r1", "", 0, map[string]any{
			"request_id": "app-r1", "response_partial_num": 1, "is_last": true,
			"base_response": map[string]any{"text": "Облачный ответ"},
		}),
		vinsDirective("TTS", "Speak", "tts-r1", requestID, 66, map[string]any{"format": "Opus"}),
		vinsDirective("TTS", "Timings", "tim-r1", "tts-r1", 66, map[string]any{}),
		append(binary.BigEndian.AppendUint32(nil, 66), []byte("opus-chunk")...),
		cloudClose,
	}
	for _, f := range seq {
		kind := websocket.MessageText
		if len(f) > 0 && f[0] != '{' {
			kind = websocket.MessageBinary
		}
		if err := n.Server(ctx, kind, f); err != nil {
			t.Fatalf("Server failed: %v", err)
		}
	}
	select {
	case leaked := <-down:
		t.Fatalf("held cloud frame leaked before resolution: %s", leaked)
	default:
	}

	close(release)
	_ = waitVinsEnvelope(t, ctx, up, "event", "System", "ContinueRequest")

	for i, want := range seq {
		if wire.Decode(want, wire.ServerToClient).Kind() == "TtsTimings" {
			continue
		}
		select {
		case got := <-down:
			if !bytes.Equal(got, want) {
				t.Fatalf("replay frame %d mismatch: got %x want %x", i, got, want)
			}
		case <-ctx.Done():
			t.Fatalf("missing replayed frame %d", i)
		}
	}

	// A late directive may have no request or stream left to identify it.
	late := vinsDirective("TTS", "Timings", "late", "", 0, map[string]any{})
	if err := n.Server(ctx, websocket.MessageText, late); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-down:
		t.Fatalf("unexpected legacy frame after close: %x", got)
	default:
	}
}

func TestModernTimingsPassThrough(t *testing.T) {
	ctx := t.Context()
	var got []byte
	n := NewNative(ctx, nil, func(_ context.Context, _ websocket.MessageType, b []byte) error {
		got = b
		return nil
	}, vinsTestResolver{})
	defer n.Close()
	timings := vinsDirective("TTS", "Timings", "modern", "", 0, map[string]any{})
	data := aa(wire.Decode(timings, wire.ServerToClient).Server)
	if wire.Decode(data, wire.ServerToClient).Kind() != "TtsTimings" {
		t.Fatal("invalid AAPI timings fixture")
	}
	if err := n.Server(ctx, websocket.MessageBinary, data); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("AAPI timings changed: %x", got)
	}
}

func TestHoldCloudDeferredCancelResponseExecutorDirective(t *testing.T) {
	ctx, cancelReq := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReq()
	n := NewNative(ctx,
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		vinsTestResolver{release: make(chan struct{}), route: "llm"})
	defer n.Close()
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame("req-1")); err != nil {
		t.Fatal(err)
	}

	frame := wire.Decode(
		[]byte(`{"directive":{"header":{"namespace":"Vins","name":"DeferredAliceResponse","messageId":"m1","refMessageId":"req-1"},"payload":{"cancel_response":{"directives":[{"type":"executor_action","name":"run_shell"}]}}}}`),
		wire.ServerToClient,
	)
	held, err := n.holdCloud(frame, websocket.MessageText, frame.Raw)
	if !held || err == nil {
		t.Fatalf("holdCloud = %v, %v; want held=true and executor error", held, err)
	}
}

func TestLegacyVinsLocalReplyDropsTtsTimingsButForwardsSpeakAudioAndControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	up := make(chan []byte, 16)
	down := make(chan []byte, 16)
	release := make(chan struct{})
	n := NewNative(ctx,
		func(_ context.Context, _ websocket.MessageType, b []byte) error { up <- b; return nil },
		func(_ context.Context, _ websocket.MessageType, b []byte) error { down <- b; return nil },
		vinsTestResolver{release: release, route: "llm", answer: "Готово"})
	defer n.Close()

	const requestID = "midi-timings-1"
	if err := n.Client(ctx, websocket.MessageBinary, ptbfVoiceInputFrame(requestID)); err != nil {
		t.Fatal(err)
	}
	<-up

	asr := vinsDirective("ASR", "Result", "asr-t1", requestID, 0, map[string]any{
		"endOfUtt":     true,
		"responseCode": "OK",
		"recognition":  []any{map[string]any{"normalized": vinsTestText}},
	})
	if err := n.Server(ctx, websocket.MessageText, asr); err != nil {
		t.Fatal(err)
	}
	if got := <-down; !bytes.Equal(got, asr) {
		t.Fatalf("expected ASR passthrough, got %s", got)
	}

	close(release)

	_ = waitVinsEnvelope(t, ctx, up, "event", "System", "CancelRequest")
	respEv := waitVinsEnvelope(t, ctx, down, "directive", "Vins", "VinsResponse")
	respHeader, _ := respEv["directive"].(map[string]any)["header"].(map[string]any)
	if respHeader["refMessageId"] != requestID {
		t.Fatalf("VinsResponse refMessageId=%v, want %s", respHeader["refMessageId"], requestID)
	}

	genEv := waitVinsEnvelope(t, ctx, up, "event", "TTS", "Generate")
	genHeader, _ := genEv["event"].(map[string]any)["header"].(map[string]any)
	ttsID, _ := genHeader["messageId"].(string)
	if ttsID == "" {
		t.Fatal("TTS.Generate without messageId")
	}

	// Simulate the cloud TTS answers for the local TTS.Generate: a BOS/first-word
	// Timings frame without the 'time' field that aborts legacy Midi factory-7,
	// then Speak, binary Opus audio and the closing StreamControl.
	const streamID = 77
	timings := vinsDirective("TTS", "Timings", "tim-t1", ttsID, streamID, map[string]any{})
	speak := vinsDirective("TTS", "Speak", "spk-t1", ttsID, streamID, map[string]any{"format": "audio/opus"})
	opusFrame := append(binary.BigEndian.AppendUint32(nil, streamID), []byte("local-opus-chunk")...)
	control, _ := json.Marshal(map[string]any{"streamcontrol": map[string]any{"messageId": ttsID, "streamId": streamID, "action": 0, "reason": 0}})

	for _, f := range []struct {
		kind websocket.MessageType
		data []byte
	}{
		{websocket.MessageText, timings},
		{websocket.MessageText, speak},
		{websocket.MessageBinary, opusFrame},
		{websocket.MessageText, control},
	} {
		if err := n.Server(ctx, f.kind, f.data); err != nil {
			t.Fatal(err)
		}
	}

	var gotSpeak, gotOpus, gotControl bool
	for !gotControl {
		select {
		case b := <-down:
			if bytes.Equal(b, opusFrame) {
				gotOpus = true
				continue
			}
			var ev map[string]any
			if err := json.Unmarshal(b, &ev); err != nil {
				t.Fatalf("unexpected downstream frame: %s", b)
			}
			if dir, _ := ev["directive"].(map[string]any); dir != nil {
				h, _ := dir["header"].(map[string]any)
				ns, _ := h["namespace"].(string)
				name, _ := h["name"].(string)
				switch {
				case ns == "TTS" && name == "Timings":
					t.Fatalf("TtsTimings leaked downstream to legacy speaker: %s", b)
				case ns == "TTS" && name == "Speak":
					gotSpeak = true
					if h["refMessageId"] != requestID {
						t.Fatalf("TTS.Speak refMessageId=%v, want %s", h["refMessageId"], requestID)
					}
				}
			}
			if sc, _ := ev["streamcontrol"].(map[string]any); sc != nil {
				gotControl = true
				if sc["messageId"] != requestID {
					t.Fatalf("StreamControl messageId=%v, want %s", sc["messageId"], requestID)
				}
				if sc["streamId"] != float64(streamID) {
					t.Fatalf("StreamControl streamId=%v, want %d", sc["streamId"], streamID)
				}
			}
		case <-ctx.Done():
			t.Fatal("timed out draining downstream frames")
		}
	}
	if !gotSpeak || !gotOpus {
		t.Fatalf("speak_forwarded=%v opus_forwarded=%v; want both true", gotSpeak, gotOpus)
	}
}
