package wire

import (
	"bytes"
	"encoding/json"
	"testing"

	speechkit "github.com/skrashevich/quasar-go-genproto/proto/alice/cuttlefish/library/speechkit_proto"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	recognition "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
	cancellation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/cancel_request"
	continuation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/continue_request"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestVinsStreamControlClientToServer(t *testing.T) {
	data := []byte(`{"streamcontrol":{"streamId":72}}`)
	f := Decode(data, ClientToServer)
	if !f.VinsJSON || f.Kind() != "StreamControl" {
		t.Fatalf("frame=%+v", f)
	}
	out, err := f.Marshal()
	if err != nil || !bytes.Equal(out, data) {
		t.Fatalf("round trip = %s, %v", out, err)
	}
}

func TestVinsStreamControlServerClose(t *testing.T) {
	data := []byte(`{"streamcontrol":{"messageId":"close-1","streamId":72,"action":0,"reason":3}}`)
	f := Decode(data, ServerToClient)
	sc := f.Server.GetStreamControl()
	if f.Kind() != "StreamControl" || sc == nil || sc.GetStreamId() != 72 || sc.GetClose() == nil || sc.GetClose().GetReason() != 3 {
		t.Fatalf("frame=%+v", f)
	}
	out, err := f.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(out, &root); err != nil {
		t.Fatal(err)
	}
	scJSON, ok := root["streamcontrol"].(map[string]any)
	if !ok || scJSON["messageId"] != "close-1" || scJSON["streamId"] != float64(72) || scJSON["action"] != float64(0) || scJSON["reason"] != float64(3) {
		t.Fatalf("marshaled=%s", out)
	}
}

func TestVinsContinueAndCancelRequest(t *testing.T) {
	cont := []byte(`{"event":{"header":{"namespace":"Vins","name":"ContinueRequest","messageId":"c-1","refMessageId":"r-1","streamId":5},"payload":{"requestMessageId":"r-1"}}}`)
	f := Decode(cont, ClientToServer)
	e := f.Client.GetEvent()
	if f.Kind() != "ContinueRequest" || e.GetHeader().GetMessageId() != "c-1" || e.GetContinueRequest().GetRequestMessageId() != "r-1" || e.GetHeader().GetStreamId() != 5 {
		t.Fatalf("frame=%+v", f)
	}
	out, err := f.Marshal()
	if err != nil || !bytes.Equal(out, cont) {
		t.Fatalf("round trip changed: %s", out)
	}
	cancel := []byte(`{"event":{"header":{"namespace":"Vins","name":"CancelRequest"},"payload":{"requestMessageId":"r-1"}}}`)
	f = Decode(cancel, ClientToServer)
	if f.Kind() != "CancelRequest" || f.Client.GetEvent().GetCancelRequest().GetRequestMessageId() != "r-1" {
		t.Fatalf("frame=%+v", f)
	}
}

func TestVinsAsrResultDirective(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"ASR","name":"Result","messageId":"a-1","refMessageId":"r-1"},"payload":{"endOfUtt":true,"responseCode":"OK","recognition":[{"normalized":"привет","words":[{"value":"привет"},{"value":"мир"}]}]}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "AsrResult" {
		t.Fatalf("kind=%q", f.Kind())
	}
	r := f.Server.GetEvent().GetAsrResult()
	if !r.GetEndOfUtt() || r.GetResponseCode() != recognition.EAsrResponseCode_OK {
		t.Fatalf("asr=%+v", r)
	}
	rec := r.GetRecognition()
	if len(rec) != 1 || rec[0].GetNormalized() != "привет" {
		t.Fatalf("recognition=%v", rec)
	}
	words := rec[0].GetWords()
	if len(words) != 2 || words[0].GetValue() != "привет" || words[1].GetValue() != "мир" {
		t.Fatalf("words=%v", words)
	}
	out, err := f.Marshal()
	if err != nil || !bytes.Equal(out, data) {
		t.Fatalf("AsrResult round trip must preserve raw JSON: %s", out)
	}
}

func TestVinsTtsSpeakCorrelatesSpeakerRequest(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"TTS","name":"Speak","messageId":"t-1","refMessageId":"r-1","streamId":5},"payload":{"format":"audio/opus"}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "TtsSpeak" || f.Server.GetEvent().GetTtsSpeak().GetFormat() != "audio/opus" {
		t.Fatalf("frame=%+v", f)
	}
	f.Server.GetEvent().Header.RefMessageId = "orig-1"
	out, err := f.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(out, &root); err != nil {
		t.Fatal(err)
	}
	dir, _ := root["directive"].(map[string]any)
	h, ok := dir["header"].(map[string]any)
	if !ok || h["refMessageId"] != "orig-1" || h["streamId"] != float64(5) {
		t.Fatalf("marshaled header=%v", h)
	}
	f = Decode([]byte(`{"directive":{"header":{"namespace":"TTS","name":"Speak"}}}`), ServerToClient)
	if f.Server.GetEvent().GetTtsSpeak().GetFormat() != "audio/opus" {
		t.Fatal("default TTS format lost")
	}
}

func TestVinsGenericKindNames(t *testing.T) {
	for _, tc := range []struct {
		data []byte
		kind string
	}{
		{[]byte(`{"directive":{"header":{"namespace":"Spotter","name":"Validation"}}}`), "SpotterValidation"},
		{[]byte(`{"directive":{"header":{"namespace":"TTS","name":"Generate"}}}`), "TtsGenerate"},
	} {
		f := Decode(tc.data, ServerToClient)
		if !f.VinsJSON || f.Kind() != tc.kind {
			t.Fatalf("%s: kind=%q", tc.data, f.Kind())
		}
		out, err := f.Marshal()
		if err != nil || !bytes.Equal(out, tc.data) {
			t.Fatalf("generic directive round trip: %s", out)
		}
	}
	f := Decode([]byte(`{"event":{"header":{"namespace":"Vins","name":"CustomEvent"}}}`), ClientToServer)
	if f.Kind() != "CustomEvent" {
		t.Fatalf("kind=%q", f.Kind())
	}
}

func TestNonVinsJSONStaysOpaque(t *testing.T) {
	for _, data := range [][]byte{
		[]byte(`{"header":{"authorization":"secret"},"payload":{"token":"secret"}}`),
		[]byte(`{"event":{"header":{"name":""}}}`),
		[]byte(`{"streamcontrol":{}}`),
		[]byte(`{"directive":{}}`),
	} {
		f := Decode(data, ClientToServer)
		if f.VinsJSON || f.Kind() != "opaque" {
			t.Fatalf("%s decoded as %q", data, f.Kind())
		}
		out, err := f.Marshal()
		if err != nil || !bytes.Equal(out, data) {
			t.Fatalf("opaque round trip changed: %s", out)
		}
	}
}

func TestLegacyAliceInputPopulatesClientAndKeepsLegacy(t *testing.T) {
	reqBytes, err := proto.Marshal(&request.TAliceRequestProto{Firmware: new("fw-1")})
	if err != nil {
		t.Fatal(err)
	}
	msg := &speechkit.TSpeechkitMessage{
		Header:  &speechkit.TMessageHeader{MessageId: new("msg-1"), Name: new("VoiceInput"), StreamId: new(int64(7))},
		Payload: &anypb.Any{TypeUrl: "type.googleapis.com/NAlice.TAliceRequestProto", Value: reqBytes},
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	raw := append([]byte("PTBF"), body...)
	f := Decode(raw, ClientToServer)
	if f.Legacy == nil || f.Kind() != "VoiceInput" {
		t.Fatalf("frame=%+v", f)
	}
	if string(f.Prefix) != "PTBF" {
		t.Fatalf("prefix=%q", f.Prefix)
	}
	e := f.Client.GetEvent()
	if e == nil || e.GetVoiceInput().GetFirmware() != "fw-1" || e.GetHeader().GetMessageId() != "msg-1" || e.GetHeader().GetStreamId() != 7 {
		t.Fatalf("client=%+v", e)
	}
	out, err := f.Marshal()
	if err != nil || !bytes.Equal(out, raw) {
		t.Fatalf("legacy round trip changed: %x vs %x", out, raw)
	}
	gated, err := EnableApproval(f)
	if err != nil {
		t.Fatalf("EnableApproval failed: %v", err)
	}
	gf := Decode(gated, ClientToServer)
	if !gf.Client.GetEvent().GetVoiceInput().GetRequest().GetUniproxyOptions().GetWaitClientApproval() {
		t.Fatal("EnableApproval did not set wait_client_approval inside legacy Any payload")
	}
}

func TestLegacyNonAlicePayloadDoesNotPopulateClient(t *testing.T) {
	msg := &speechkit.TSpeechkitMessage{
		Header:  &speechkit.TMessageHeader{MessageId: new("msg-2"), Name: new("SynchronizeState")},
		Payload: &anypb.Any{TypeUrl: "type.googleapis.com/example.LegacyPayload", Value: []byte{0x08, 0x01}},
	}
	body, _ := proto.Marshal(msg)
	raw := append([]byte("PTBF"), body...)
	f := Decode(raw, ClientToServer)
	if f.Client != nil || f.Kind() != "SynchronizeState" {
		t.Fatalf("frame=%+v", f)
	}
}

func TestVinsVinsResponseDirective(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"Vins","name":"VinsResponse","messageId":"v-1","refMessageId":"r-1"},"payload":{"header":{"request_id":"r-1","response_id":"v-1","dialog_id":"d-1","sequence_number":2},"voice_response":{"output_speech":{"text":"Ответ"},"should_listen":true,"has_voice_response":true},"response":{"cards":[{"type":"ShowCard","text":"card"}],"directives":[{"type":"client_action","name":"go_home","analytics_type":"home"}]}}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "AliceResponse" {
		t.Fatalf("kind=%q", f.Kind())
	}
	ar := f.Server.GetEvent().GetAliceResponse()
	if ar.GetVoiceResponse().GetOutputSpeech().GetText() != "Ответ" || !ar.GetVoiceResponse().GetShouldListen() {
		t.Fatalf("response=%+v", ar)
	}
	cards := ar.GetResponse().GetCards()
	if len(cards) != 1 || cards[0].GetText() != "card" {
		t.Fatalf("cards=%v", cards)
	}
	dirs := ar.GetResponse().GetDirectives()
	if len(dirs) != 1 || dirs[0].GetName() != "go_home" || dirs[0].GetAnalyticsType() != "home" {
		t.Fatalf("directives=%v", dirs)
	}
}

func TestVinsEventExceptionDirective(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"System","name":"EventException"},"payload":{}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "EventException" || f.Server.GetEvent().GetEventException() == nil {
		t.Fatalf("frame=%+v", f)
	}
}

func TestVinsFrameDetails(t *testing.T) {
	f := Decode([]byte(`{"streamcontrol":{"streamId":72}}`), ClientToServer)
	details, ok := f.Details().(map[string]any)
	if !ok {
		t.Fatalf("details=%#v", f.Details())
	}
	if _, ok := details["streamcontrol"]; !ok {
		t.Fatalf("details=%#v", details)
	}
}

func TestVinsStreamControlNonCloseRoundTrip(t *testing.T) {
	data := []byte(`{"streamcontrol":{"messageId":"m-1","streamId":72,"action":1,"reason":0}}`)
	f := Decode(data, ServerToClient)
	sc := f.Server.GetStreamControl()
	if f.Kind() != "StreamControl" || sc == nil || sc.GetClose() != nil {
		t.Fatalf("frame=%+v", f)
	}
	out, err := f.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(out, &root); err != nil {
		t.Fatal(err)
	}
	scJSON, ok := root["streamcontrol"].(map[string]any)
	if !ok || scJSON["action"] != float64(1) || scJSON["messageId"] != "m-1" || scJSON["streamId"] != float64(72) || scJSON["reason"] != float64(0) {
		t.Fatalf("marshaled=%s", out)
	}
}

func TestVinsEventExceptionRewritesRefMessageId(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"System","name":"EventException","messageId":"e-1","refMessageId":"tts-9","streamId":9},"payload":{}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "EventException" || f.Server.GetEvent().GetEventException() == nil {
		t.Fatalf("frame=%+v", f)
	}
	f.Server.GetEvent().Header.RefMessageId = "req-9"
	out, err := f.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(out, &root); err != nil {
		t.Fatal(err)
	}
	dir, _ := root["directive"].(map[string]any)
	h, ok := dir["header"].(map[string]any)
	if !ok || h["refMessageId"] != "req-9" || h["streamId"] != float64(9) {
		t.Fatalf("header=%v", h)
	}
	if _, ok := dir["payload"]; !ok {
		t.Fatalf("payload lost: %s", out)
	}
	untouched := Decode(data, ServerToClient)
	out, err = untouched.Marshal()
	if err != nil || !bytes.Equal(out, data) {
		t.Fatalf("untouched EventException round trip: %s", out)
	}
}

func TestVinsVinsResponseStringSequenceNumber(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"Vins","name":"VinsResponse","messageId":"v-2","refMessageId":"r-2"},"payload":{"header":{"sequence_number":"123","request_id":"r-2"},"voice_response":{"output_speech":{"text":"ок"}}}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "AliceResponse" {
		t.Fatalf("kind=%q", f.Kind())
	}
	ar := f.Server.GetEvent().GetAliceResponse()
	if ar.GetVoiceResponse().GetOutputSpeech().GetText() != "ок" {
		t.Fatalf("response=%+v", ar)
	}
}

func TestVinsVinsResponseMalformedPayloadStillGates(t *testing.T) {
	data := []byte(`{"directive":{"header":{"namespace":"Vins","name":"VinsResponse","messageId":"v-3","refMessageId":"r-3"},"payload":{"voice_response":{"should_listen":"yes"}}}}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "AliceResponse" || f.Server.GetEvent().GetAliceResponse() == nil {
		t.Fatalf("frame=%+v kind=%q", f, f.Kind())
	}
}

func TestLegacyPTBFControlEventsMirrorClient(t *testing.T) {
	cont, err := proto.Marshal(&continuation.TContinueRequest{RequestMessageId: "r-9"})
	if err != nil {
		t.Fatal(err)
	}
	msg := &speechkit.TSpeechkitMessage{
		Header:  &speechkit.TMessageHeader{MessageId: new("c-9"), Name: new("ContinueRequest")},
		Payload: &anypb.Any{TypeUrl: "type.googleapis.com/NAlice.TContinueRequest", Value: cont},
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	raw := append([]byte("PTBF"), body...)
	f := Decode(raw, ClientToServer)
	e := f.Client.GetEvent()
	if e == nil || e.GetContinueRequest().GetRequestMessageId() != "r-9" || e.GetHeader().GetMessageId() != "c-9" {
		t.Fatalf("frame=%+v", f)
	}
	out, err := f.Marshal()
	if err != nil || !bytes.Equal(out, raw) {
		t.Fatalf("legacy round trip changed: %x vs %x", out, raw)
	}

	cancelBody, err := proto.Marshal(&cancellation.TCancelRequest{RequestMessageId: "r-9"})
	if err != nil {
		t.Fatal(err)
	}
	msg.Header.Name = new("CancelRequest")
	msg.Payload = &anypb.Any{TypeUrl: "type.googleapis.com/NAlice.TCancelRequest", Value: cancelBody}
	body, err = proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	raw = append([]byte("PTBF"), body...)
	f = Decode(raw, ClientToServer)
	e = f.Client.GetEvent()
	if e == nil || e.GetCancelRequest().GetRequestMessageId() != "r-9" {
		t.Fatalf("frame=%+v", f)
	}
	out, err = f.Marshal()
	if err != nil || !bytes.Equal(out, raw) {
		t.Fatalf("legacy round trip changed: %x vs %x", out, raw)
	}
}

func vinsDirectiveEnvelope(ns, name, payload string) []byte {
	return []byte(`{"directive":{"header":{"namespace":"` + ns + `","name":"` + name + `","messageId":"mid-1","refMessageId":"ref-1"},"payload":` + payload + `}}`)
}

func vinsEventEnvelope(ns, name, payload string) []byte {
	return []byte(`{"event":{"header":{"namespace":"` + ns + `","name":"` + name + `","messageId":"mid-1","refMessageId":"ref-1"},"payload":` + payload + `}}`)
}

func TestDecodeVinsDeferredAliceResponseSnakeCase(t *testing.T) {
	payload := `{
		"request_id": "req-1",
		"response_partial_num": 2,
		"is_last": false,
		"base_response": {
			"text": "chunk text",
			"should_listen": true,
			"directives": [
				{"type": "client_action", "name": "show_animation", "sub_name": "happy"}
			]
		}
	}`
	data := vinsDirectiveEnvelope("Vins", "DeferredAliceResponse", payload)
	f := Decode(data, ServerToClient)
	if f.Kind() != "DeferredAliceResponse" {
		t.Fatalf("kind=%q, want DeferredAliceResponse", f.Kind())
	}
	resp := f.Server.GetEvent().GetDeferredAliceResponse()
	if resp == nil {
		t.Fatal("DeferredAliceResponse directive did not decode to a server event")
	}
	if resp.GetRequestId() != "req-1" || resp.GetResponsePartialNum() != 2 || resp.GetIsLast() {
		t.Fatalf("got id=%q num=%d last=%v", resp.GetRequestId(), resp.GetResponsePartialNum(), resp.GetIsLast())
	}
	br := resp.GetBaseResponse()
	if br == nil || br.GetText() != "chunk text" || !br.GetShouldListen() {
		t.Fatalf("BaseResponse = %+v", br)
	}
	dirs := br.GetDirectives()
	if len(dirs) != 1 || dirs[0].GetAnalyticsType() != "happy" {
		t.Fatalf("directives = %+v", dirs)
	}
}

func TestDecodeVinsDeferredAliceResponsePascalCase(t *testing.T) {
	payload := `{
		"RequestId": "req-2",
		"ResponsePartialNum": 3,
		"IsLast": true,
		"BaseResponse": {
			"Text": "pascal chunk",
			"ShouldListen": false,
			"Directives": [
				{"type": "server_action", "name": "stop_anim", "analytics_type": "anim_stop"}
			]
		}
	}`
	data := vinsDirectiveEnvelope("Uniproxy", "DeferredAliceResponse", payload)
	f := Decode(data, ServerToClient)
	resp := f.Server.GetEvent().GetDeferredAliceResponse()
	if resp == nil || resp.GetRequestId() != "req-2" || resp.GetResponsePartialNum() != 3 || !resp.GetIsLast() {
		t.Fatalf("resp = %+v", resp)
	}
	br := resp.GetBaseResponse()
	if br == nil || br.GetText() != "pascal chunk" {
		t.Fatalf("BaseResponse = %+v", br)
	}
	dirs := br.GetDirectives()
	if len(dirs) != 1 || dirs[0].GetAnalyticsType() != "anim_stop" {
		t.Fatalf("directives = %+v", dirs)
	}
}

func TestDecodeVinsDeferredAliceResponseCancelAndFailClosed(t *testing.T) {
	data := vinsDirectiveEnvelope("Vins", "DeferredAliceResponse",
		`{"request_id":"req-3","cancel_response":{"cancel":true,"directives":[{"type":"server_action","name":"stop","analytics_type":"s"}]}}`)
	f := Decode(data, ServerToClient)
	resp := f.Server.GetEvent().GetDeferredAliceResponse()
	if resp == nil || resp.GetBaseResponse() != nil {
		t.Fatalf("resp = %+v", resp)
	}
	cr := resp.GetCancelResponse()
	if cr == nil || !cr.GetCancel() || len(cr.GetDirectives()) != 1 || cr.GetDirectives()[0].GetAnalyticsType() != "s" {
		t.Fatalf("CancelResponse = %+v", cr)
	}

	data = vinsDirectiveEnvelope("Vins", "DeferredAliceResponse", `{"base_response":"bad-type"}`)
	f = Decode(data, ServerToClient)
	malformed := f.Server.GetEvent().GetDeferredAliceResponse()
	if malformed == nil {
		t.Fatal("malformed DeferredAliceResponse must still decode to a non-nil message")
	}
	if dirs := malformed.GetBaseResponse().GetDirectives(); len(dirs) != 1 || dirs[0].GetType() != "unparseable_payload" {
		t.Fatalf("malformed DeferredAliceResponse must attach unparseable_payload marker: %+v", dirs)
	}
}

func TestVinsDeferredResponseDualBaseAndCancelUnion(t *testing.T) {
	resp := decodeVinsDeferredResponsePayload(json.RawMessage(`{"request_id":"app-req-1","base_response":{"text":"привет","directives":[{"type":"executor_action","name":"exec-1"},{"type":"client_action","name":"tts_play_placeholder"}]},"cancel_response":{"cancel":true,"directives":[{"type":"client_action","name":"cancel-only"}]}}`))
	if resp.GetRequestId() != "app-req-1" {
		t.Fatalf("RequestId = %q, want app-req-1", resp.GetRequestId())
	}
	got := map[string]bool{}
	for _, d := range resp.GetCancelResponse().GetDirectives() {
		got[d.GetType()+":"+d.GetName()] = true
	}
	for _, want := range []string{"executor_action:exec-1", "client_action:tts_play_placeholder", "client_action:cancel-only"} {
		if !got[want] {
			t.Fatalf("union missing %s; got %+v", want, resp.GetCancelResponse().GetDirectives())
		}
	}
}

func TestVinsDeferredResponseBadDirectivesSliceFailsClosed(t *testing.T) {
	resp := decodeVinsDeferredResponsePayload(json.RawMessage(`{"base_response":{"directives":"not-an-array"}}`))
	dirs := resp.GetBaseResponse().GetDirectives()
	if len(dirs) != 1 || dirs[0].GetType() != "unparseable_payload" {
		t.Fatalf("directives = %+v, want unparseable_payload marker", dirs)
	}
}

func TestDecodeVinsTtsTimingsAndServerRequestReady(t *testing.T) {
	for _, c := range []struct{ ns, name string }{
		{"TTS", "Timings"},
		{"Uniproxy", "TtsTimings"},
	} {
		data := vinsDirectiveEnvelope(c.ns, c.name, `{}`)
		f := Decode(data, ServerToClient)
		if f.Kind() != "TtsTimings" || f.Server.GetEvent().GetTtsTimings() == nil {
			t.Errorf("%s/%s: got kind=%q", c.ns, c.name, f.Kind())
		}
	}
	data := vinsDirectiveEnvelope("Uniproxy", "ServerRequestReady", `{}`)
	f := Decode(data, ServerToClient)
	if f.Kind() != "ServerRequestReady" || f.Server.GetEvent().GetServerRequestReady() == nil {
		t.Errorf("ServerRequestReady: got kind=%q", f.Kind())
	}
}

func TestDecodeVinsContinueCancelAnyNamespace(t *testing.T) {
	data := vinsEventEnvelope("Spotter", "ContinueRequest", `{"request_message_id":"req-42"}`)
	f := Decode(data, ClientToServer)
	if cont := f.Client.GetEvent().GetContinueRequest(); cont == nil || cont.GetRequestMessageId() != "req-42" {
		t.Fatalf("ContinueRequest = %+v", cont)
	}

	data = vinsEventEnvelope("Dialog", "CancelRequest", `{}`)
	f = Decode(data, ClientToServer)
	if cancel := f.Client.GetEvent().GetCancelRequest(); cancel == nil || cancel.GetRequestMessageId() != "ref-1" {
		t.Fatalf("CancelRequest = %+v", cancel)
	}
}

func TestDecodeVinsResponseIsStreamingAndSubName(t *testing.T) {
	data := vinsDirectiveEnvelope("Vins", "VinsResponse", `{"response":{"is_streaming":true}}`)
	f := Decode(data, ServerToClient)
	r := f.Server.GetEvent().GetAliceResponse().GetResponse()
	if r == nil || !r.GetIsStreaming() {
		t.Fatalf("Response = %+v, want IsStreaming true", r)
	}

	data = vinsDirectiveEnvelope("Vins", "VinsResponse",
		`{"response":{"directives":[{"type":"client_action","name":"play_sound","sub_name":"chime"}]}}`)
	f = Decode(data, ServerToClient)
	dirs := f.Server.GetEvent().GetAliceResponse().GetResponse().GetDirectives()
	if len(dirs) != 1 || dirs[0].GetAnalyticsType() != "chime" {
		t.Fatalf("directives = %+v", dirs)
	}
}
