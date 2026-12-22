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
		if err := sound.Play(ctx, sound.Request{URL: "http://10.66.66.1:18102/stream.mp3", Title: "Мещера", Speak: true, Live: true}); err != nil {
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

	cancelEv := waitVinsEnvelope(t, ctx, up, "event", "Vins", "CancelRequest")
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
	if stream["type"] != "FmRadio" || stream["url"] != "http://10.66.66.1:18102/stream.mp3" {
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

	contEv := waitVinsEnvelope(t, ctx, up, "event", "Vins", "ContinueRequest")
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

	cancelEv := waitVinsEnvelope(t, ctx, up, "event", "Vins", "CancelRequest")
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

	contEv := waitVinsEnvelope(t, ctx, up, "event", "Vins", "ContinueRequest")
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
