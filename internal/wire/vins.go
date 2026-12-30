package wire

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"encoding/json"
	"strings"

	directives "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	response "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	asr "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result"
	recognition "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
	cancellation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/cancel_request"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	continuation "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/continue_request"
	eventexception "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/event_exception"
	serverready "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/server_request_ready"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	tts "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_speak"
	ttstimings "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/tts_timings"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	streaming "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/streaming"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// invalidVinsDirective is the fail-closed marker attached whenever a VINS
// payload that can carry directives cannot be trusted: holdCloud rejects any
// directive it does not recognize as executor-safe, so an unparseable payload
// aborts rather than silently passing.
func invalidVinsDirective() *directives.TDirective {
	return &directives.TDirective{Type: "unparseable_payload", Name: "unparseable_payload"}
}

// populateLegacyClient mirrors a recognized legacy Alice input (VoiceInput,
// TextInput, SpeechInput) or control event (ContinueRequest, CancelRequest)
// into the native client schema while keeping f.Legacy untouched, so legacy
// frames still round-trip byte-identically.
func populateLegacyClient(f *Frame) {
	lh := f.Legacy.GetHeader()
	name := lh.GetName()
	switch name {
	case "VoiceInput", "TextInput", "SpeechInput", "ContinueRequest", "CancelRequest":
	default:
		return
	}
	payload := f.Legacy.GetPayload()
	if payload == nil {
		return
	}
	eh := &header.TEventHeader{
		MessageId:    lh.GetMessageId(),
		RefMessageId: lh.GetRefMessageId(),
		StreamId:     lh.StreamId,
		Ack:          lh.Ack,
		RtLogId:      lh.RtLogId,
	}
	ev := &client.TClientMessage_TEvent{Header: eh}
	switch name {
	case "VoiceInput", "TextInput", "SpeechInput":
		if !strings.HasSuffix(payload.GetTypeUrl(), "TAliceRequestProto") {
			return
		}
		req := new(request.TAliceRequestProto)
		if proto.Unmarshal(payload.GetValue(), req) != nil {
			return
		}
		switch name {
		case "VoiceInput":
			ev.Event = &client.TClientMessage_TEvent_VoiceInput{VoiceInput: req}
		case "TextInput":
			ev.Event = &client.TClientMessage_TEvent_TextInput{TextInput: req}
		case "SpeechInput":
			ev.Event = &client.TClientMessage_TEvent_SpeechInput{SpeechInput: req}
		}
	case "ContinueRequest":
		if !strings.HasSuffix(payload.GetTypeUrl(), "TContinueRequest") {
			return
		}
		cont := new(continuation.TContinueRequest)
		if proto.Unmarshal(payload.GetValue(), cont) != nil {
			return
		}
		ev.Event = &client.TClientMessage_TEvent_ContinueRequest{ContinueRequest: cont}
	case "CancelRequest":
		if !strings.HasSuffix(payload.GetTypeUrl(), "TCancelRequest") {
			return
		}
		cancel := new(cancellation.TCancelRequest)
		if proto.Unmarshal(payload.GetValue(), cancel) != nil {
			return
		}
		ev.Event = &client.TClientMessage_TEvent_CancelRequest{CancelRequest: cancel}
	}
	f.Client = &client.TClientMessage{Message: &client.TClientMessage_Event{Event: ev}}
}

type vinsStreamControl struct {
	MessageID string `json:"messageId"`
	StreamID  *int64 `json:"streamId"`
	Action    *int32 `json:"action"`
	Reason    int32  `json:"reason"`
}

type vinsEventHeader struct {
	Namespace    string `json:"namespace"`
	Name         string `json:"name"`
	MessageID    string `json:"messageId"`
	RefMessageID string `json:"refMessageId"`
	StreamID     *int64 `json:"streamId"`
}

type vinsHeadered struct {
	Header  vinsEventHeader `json:"header"`
	Payload json.RawMessage `json:"payload"`
}

func decodeVinsJSON(data, trimmed []byte, d Direction) Frame {
	var env struct {
		Event         *vinsHeadered      `json:"event"`
		Directive     *vinsHeadered      `json:"directive"`
		StreamControl *vinsStreamControl `json:"streamcontrol"`
	}
	if json.Unmarshal(trimmed, &env) != nil {
		return Frame{Raw: data}
	}
	switch {
	case env.StreamControl != nil && env.StreamControl.StreamID != nil:
		if d == ServerToClient {
			return decodeVinsStreamControl(data, env.StreamControl)
		}
		return Frame{Raw: data, VinsJSON: true, VinsKind: "StreamControl"}
	case env.Event != nil && env.Event.Header.Name != "":
		if d == ClientToServer {
			return decodeVinsEvent(data, env.Event)
		}
		return Frame{Raw: data, VinsJSON: true, VinsKind: vinsKindName(env.Event.Header.Namespace, env.Event.Header.Name)}
	case env.Directive != nil && env.Directive.Header.Name != "":
		if d == ServerToClient {
			return decodeVinsDirective(data, env.Directive)
		}
		return Frame{Raw: data, VinsJSON: true, VinsKind: vinsKindName(env.Directive.Header.Namespace, env.Directive.Header.Name)}
	}
	return Frame{Raw: data}
}

func decodeVinsStreamControl(data []byte, sc *vinsStreamControl) Frame {
	msg := &stream.TStreamControl{MessageId: sc.MessageID, StreamId: *sc.StreamID}
	// In SpeechKit VINS JSON, action 0 means the stream is closing.
	if sc.Action != nil && *sc.Action == 0 {
		msg.Action = &stream.TStreamControl_Close{Close: &stream.TStreamControl_TActionClose{Reason: stream.TStreamControl_TActionClose_EReason(sc.Reason)}}
	}
	return Frame{
		Raw:      data,
		VinsJSON: true,
		VinsKind: "StreamControl",
		Server:   &server.TServerMessage{Message: &server.TServerMessage_StreamControl{StreamControl: msg}},
	}
}

// vinsRequestRef extracts the target request id from a ContinueRequest or
// CancelRequest payload across camelCase, snake_case and PascalCase shapes.
type vinsRequestRef struct {
	RequestMessageID       string `json:"requestMessageId"`
	RequestMessageIDSnake  string `json:"request_message_id"`
	RequestMessageIDPascal string `json:"RequestMessageId"`
}

func decodeVinsEvent(data []byte, ev *vinsHeadered) Frame {
	h := ev.Header
	eh := &header.TEventHeader{MessageId: h.MessageID, RefMessageId: h.RefMessageID, StreamId: h.StreamID}
	generic := Frame{Raw: data, VinsJSON: true, VinsKind: vinsKindName(h.Namespace, h.Name)}
	switch h.Name {
	case "RequestStat":
		if h.Namespace != "Log" {
			return generic
		}
		stat := decodeRequestStat(ev.Payload, h.RefMessageID)
		if stat == nil {
			return generic
		}
		event := &client.TClientMessage_TEvent{Header: eh, Event: &client.TClientMessage_TEvent_RequestStat{RequestStat: stat}}
		generic.Client = &client.TClientMessage{Message: &client.TClientMessage_Event{Event: event}}
		return generic
	case "ContinueRequest", "CancelRequest":
		var p vinsRequestRef
		_ = json.Unmarshal(ev.Payload, &p)
		requestID := cmp.Or(p.RequestMessageID, p.RequestMessageIDSnake, p.RequestMessageIDPascal, h.RefMessageID)
		if requestID == "" {
			return generic
		}
		te := &client.TClientMessage_TEvent{Header: eh}
		switch h.Name {
		case "ContinueRequest":
			te.Event = &client.TClientMessage_TEvent_ContinueRequest{ContinueRequest: &continuation.TContinueRequest{RequestMessageId: requestID}}
		case "CancelRequest":
			te.Event = &client.TClientMessage_TEvent_CancelRequest{CancelRequest: &cancellation.TCancelRequest{RequestMessageId: requestID}}
		}
		return Frame{Raw: data, VinsJSON: true, Client: &client.TClientMessage{Message: &client.TClientMessage_Event{Event: te}}}
	}
	return generic
}

func decodeVinsDirective(data []byte, dir *vinsHeadered) Frame {
	h := dir.Header
	eh := &header.TEventHeader{MessageId: h.MessageID, RefMessageId: h.RefMessageID, StreamId: h.StreamID}
	switch {
	case h.Namespace == "ASR" && h.Name == "Result":
		if r := decodeAsrPayload(dir.Payload); r != nil {
			return Frame{
				Raw:      data,
				VinsJSON: true,
				Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_AsrResult{AsrResult: r}}}},
			}
		}
	case h.Namespace == "TTS" && h.Name == "Speak":
		format := "audio/opus"
		var p struct {
			Format string `json:"format"`
		}
		if json.Unmarshal(dir.Payload, &p) == nil && p.Format != "" {
			format = p.Format
			switch strings.ToLower(p.Format) {
			case "opus", "audio/opus":
				format = "audio/opus"
			}
		}
		return Frame{
			Raw:      data,
			VinsJSON: true,
			Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_TtsSpeak{TtsSpeak: &tts.TTtsSpeak{Format: format}}}}},
		}
	case (h.Namespace == "TTS" && h.Name == "Timings") || h.Name == "TtsTimings":
		return Frame{
			Raw:      data,
			VinsJSON: true,
			Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_TtsTimings{TtsTimings: new(ttstimings.TTtsTimings)}}}},
		}
	case h.Name == "ServerRequestReady":
		return Frame{
			Raw:      data,
			VinsJSON: true,
			Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_ServerRequestReady{ServerRequestReady: new(serverready.TServerRequestReady)}}}},
		}
	case h.Name == "DeferredAliceResponse":
		return Frame{
			Raw:      data,
			VinsJSON: true,
			Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_DeferredAliceResponse{DeferredAliceResponse: decodeVinsDeferredResponsePayload(dir.Payload)}}}},
		}
	case h.Namespace == "System" && h.Name == "EventException":
		return Frame{
			Raw:      data,
			VinsJSON: true,
			Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_EventException{EventException: new(eventexception.TEventException)}}}},
		}
	case h.Namespace == "Vins" && (h.Name == "VinsResponse" || h.Name == "UniproxyVinsResponse"):
		if resp := decodeVinsResponsePayload(dir.Payload); resp != nil {
			return Frame{
				Raw:      data,
				VinsJSON: true,
				Server:   &server.TServerMessage{Message: &server.TServerMessage_Event{Event: &server.TServerMessage_TEvent{Header: eh, Event: &server.TServerMessage_TEvent_AliceResponse{AliceResponse: resp}}}},
			}
		}
	}
	return Frame{Raw: data, VinsJSON: true, VinsKind: vinsKindName(h.Namespace, h.Name)}
}

func decodeAsrPayload(payload json.RawMessage) *asr.TAsrResult {
	var p struct {
		EndOfUtt     bool   `json:"endOfUtt"`
		ResponseCode string `json:"responseCode"`
		Recognition  []struct {
			Normalized string `json:"normalized"`
			Words      []struct {
				Value string `json:"value"`
			} `json:"words"`
		} `json:"recognition"`
	}
	if json.Unmarshal(payload, &p) != nil {
		return nil
	}
	result := &asr.TAsrResult{EndOfUtt: new(p.EndOfUtt)}
	if p.ResponseCode == "OK" {
		result.ResponseCode = new(recognition.EAsrResponseCode_OK)
	}
	for _, r := range p.Recognition {
		tr := &recognition.TAsrRecognition{Normalized: new(r.Normalized)}
		for _, w := range r.Words {
			tr.Words = append(tr.Words, &recognition.TAsrRecognition_TWord{Value: new(w.Value)})
		}
		result.Recognition = append(result.Recognition, tr)
	}
	return result
}

// decodeVinsResponsePayload decodes a VinsResponse payload. It fails closed:
// if the outer object, response object, or directives list cannot be parsed,
// the response carries invalidVinsDirective() so holdCloud rejects it. header
// and voice_response are parsed best-effort so unrelated field type quirks
// (string sequence_number, non-bool should_listen) do not trip false alarms
// when directives parsed cleanly.
func decodeVinsResponsePayload(payload json.RawMessage) *response.TAliceResponseProto {
	isNull := func(b json.RawMessage) bool { return len(b) == 0 || bytes.Equal(b, []byte("null")) }
	var root map[string]json.RawMessage
	if json.Unmarshal(payload, &root) != nil {
		return &response.TAliceResponseProto{
			Response: &response.TAliceResponseProto_TResponse{
				Directives: []*directives.TDirective{invalidVinsDirective()},
			},
		}
	}
	resp := &response.TAliceResponseProto{}
	if raw, ok := root["header"]; ok && !isNull(raw) {
		var hdr map[string]json.RawMessage
		if json.Unmarshal(raw, &hdr) == nil {
			str := func(key string) string {
				var s string
				if b, ok := hdr[key]; ok && json.Unmarshal(b, &s) == nil {
					return s
				}
				return ""
			}
			rid, rsid, did := str("request_id"), str("response_id"), str("dialog_id")
			if rid != "" || rsid != "" || did != "" {
				resp.Header = &response.TAliceResponseProto_THeader{
					RequestId:  new(rid),
					ResponseId: new(rsid),
					DialogId:   new(did),
				}
			}
		}
	}
	if raw, ok := root["voice_response"]; ok && !isNull(raw) {
		var vr map[string]json.RawMessage
		if json.Unmarshal(raw, &vr) == nil {
			vrpb := &response.TAliceResponseProto_TVoiceResponse{}
			if osRaw, ok := vr["output_speech"]; ok && !isNull(osRaw) {
				var os struct {
					Text string `json:"text"`
				}
				if json.Unmarshal(osRaw, &os) == nil && os.Text != "" {
					vrpb.OutputSpeech = &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{Text: new(os.Text)}
				}
			}
			if b, ok := vr["should_listen"]; ok {
				var v bool
				if json.Unmarshal(b, &v) == nil {
					vrpb.ShouldListen = v
				}
			}
			if b, ok := vr["has_voice_response"]; ok {
				var v bool
				if json.Unmarshal(b, &v) == nil {
					vrpb.HasVoiceResponse = v
				}
			}
			resp.VoiceResponse = vrpb
		}
	}
	raw, ok := root["response"]
	if !ok || isNull(raw) {
		return resp
	}
	var rm map[string]json.RawMessage
	if json.Unmarshal(raw, &rm) != nil {
		return &response.TAliceResponseProto{
			Response: &response.TAliceResponseProto_TResponse{
				Directives: []*directives.TDirective{invalidVinsDirective()},
			},
		}
	}
	var cards []*response.TAliceResponseProto_TResponse_TCard
	if b, ok := rm["cards"]; ok && !isNull(b) {
		var cs []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(b, &cs) == nil {
			for _, c := range cs {
				cards = append(cards, &response.TAliceResponseProto_TResponse_TCard{Type: c.Type, Text: new(c.Text)})
			}
		}
	}
	if len(cards) == 0 {
		if b, ok := rm["card"]; ok && !isNull(b) {
			var c struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(b, &c) == nil && c.Text != "" {
				cards = append(cards, &response.TAliceResponseProto_TResponse_TCard{Type: c.Type, Text: new(c.Text)})
			}
		}
	}
	isStreaming := false
	if b, ok := rm["is_streaming"]; ok {
		_ = json.Unmarshal(b, &isStreaming)
	}
	var dirs []*directives.TDirective
	if b, ok := rm["directives"]; ok && !isNull(b) {
		var ds []vinsDeferredDirective
		if json.Unmarshal(b, &ds) != nil {
			dirs = append(dirs, invalidVinsDirective())
		} else {
			for _, d := range ds {
				dirs = append(dirs, d.directive())
			}
		}
	}
	if len(cards) > 0 || len(dirs) > 0 || isStreaming {
		resp.Response = &response.TAliceResponseProto_TResponse{Cards: cards, Directives: dirs, IsStreaming: isStreaming}
	}
	return resp
}

type vinsDeferredDirective struct {
	Type          string          `json:"type"`
	Name          string          `json:"name"`
	AnalyticsType string          `json:"analytics_type"`
	SubName       string          `json:"sub_name"`
	Payload       json.RawMessage `json:"payload"`
}

// Project only the music fields needed for local playback history. Optional
// metadata must never hide an action from directive validation.
func (d vinsDeferredDirective) directive() *directives.TDirective {
	out := &directives.TDirective{Type: d.Type, Name: d.Name, AnalyticsType: cmp.Or(d.AnalyticsType, d.SubName)}
	if d.Type != "client_action" || len(d.Payload) > 64<<10 || len(d.Payload) == 0 {
		return out
	}
	switch d.Name {
	case "audio_play", "music_play", "radio_play":
		var data struct {
			Stream struct {
				ID string `json:"id"`
			} `json:"stream"`
			Metadata struct {
				Title string `json:"title"`
			} `json:"metadata"`
		}
		if json.Unmarshal(d.Payload, &data) != nil {
			return out
		}
		fields := map[string]any{}
		if id := data.Stream.ID; id != "" && len(id) <= 2048 {
			fields["stream"] = map[string]any{"id": id}
		}
		if title := data.Metadata.Title; title != "" && len(title) <= 512 {
			fields["metadata"] = map[string]any{"title": title}
		}
		if len(fields) > 0 {
			if s, err := structpb.NewStruct(fields); err == nil {
				out.PayloadType = &directives.TDirective_Payload{Payload: s}
			}
		}
	}
	return out
}

// decodeVinsDeferredResponsePayload decodes a DeferredAliceResponse directive
// payload (streaming chunks). It never returns nil and fails closed: any
// unparseable outer object, branch object, or directives slice attaches
// invalidVinsDirective(), and the union of directives across all present
// base/cancel branches (snake_case and PascalCase) is stored on the active
// oneof branch so no directive can be hidden.
func decodeVinsDeferredResponsePayload(payload json.RawMessage) *streaming.TDeferedAliceResponseProto {
	isNull := func(b json.RawMessage) bool { return len(b) == 0 || bytes.Equal(b, []byte("null")) }
	var root map[string]json.RawMessage
	if json.Unmarshal(payload, &root) != nil {
		return &streaming.TDeferedAliceResponseProto{
			TDeferredResponse: &streaming.TDeferedAliceResponseProto_BaseResponse{
				BaseResponse: &streaming.TDeferedAliceResponseProto_TBaseResponse{
					Directives: []*directives.TDirective{invalidVinsDirective()},
				},
			},
		}
	}
	if raw, ok := root["serialized_response"]; ok {
		var encoded string
		var decoded streaming.TDeferedAliceResponseProto
		invalid := func() *streaming.TDeferedAliceResponseProto {
			return &streaming.TDeferedAliceResponseProto{TDeferredResponse: &streaming.TDeferedAliceResponseProto_BaseResponse{BaseResponse: &streaming.TDeferedAliceResponseProto_TBaseResponse{Directives: []*directives.TDirective{invalidVinsDirective()}}}}
		}
		for _, k := range []string{"base_response", "BaseResponse", "baseResponse", "cancel_response", "CancelResponse", "cancelResponse"} {
			if _, present := root[k]; present {
				return invalid()
			}
		}
		if json.Unmarshal(raw, &encoded) != nil || encoded == "" || len(encoded) > 4<<20 {
			return invalid()
		}
		data, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			data, err = base64.RawStdEncoding.DecodeString(encoded)
		}
		if err != nil || proto.Unmarshal(data, &decoded) != nil || (decoded.GetBaseResponse() == nil && decoded.GetCancelResponse() == nil) {
			return invalid()
		}
		return &decoded
	}
	resp := &streaming.TDeferedAliceResponseProto{}
	strVal := func(keys ...string) string {
		for _, k := range keys {
			if b, ok := root[k]; ok {
				var s string
				if json.Unmarshal(b, &s) == nil && s != "" {
					return s
				}
			}
		}
		return ""
	}
	numVal := func(keys ...string) uint32 {
		for _, k := range keys {
			if b, ok := root[k]; ok {
				var u uint32
				if json.Unmarshal(b, &u) == nil {
					return u
				}
			}
		}
		return 0
	}
	boolVal := func(keys ...string) bool {
		for _, k := range keys {
			if b, ok := root[k]; ok {
				var v bool
				if json.Unmarshal(b, &v) == nil {
					return v
				}
			}
		}
		return false
	}
	resp.RequestId = strVal("request_id", "RequestId", "requestId")
	resp.ResponsePartialNum = numVal("response_partial_num", "ResponsePartialNum", "responsePartialNum")
	resp.IsLast = boolVal("is_last", "IsLast", "isLast")

	type branchFields struct {
		text, voice  *string
		shouldListen *bool
		cancel       *bool
		dirs         []*directives.TDirective
	}
	parseBranch := func(raw json.RawMessage) branchFields {
		bf := branchFields{}
		var bm map[string]json.RawMessage
		if json.Unmarshal(raw, &bm) != nil {
			bf.dirs = []*directives.TDirective{invalidVinsDirective()}
			return bf
		}
		getStr := func(m map[string]json.RawMessage, keys ...string) *string {
			for _, k := range keys {
				if b, ok := m[k]; ok {
					var s string
					if json.Unmarshal(b, &s) == nil {
						return &s
					}
				}
			}
			return nil
		}
		getBool := func(m map[string]json.RawMessage, keys ...string) *bool {
			for _, k := range keys {
				if b, ok := m[k]; ok {
					var v bool
					if json.Unmarshal(b, &v) == nil {
						return &v
					}
				}
			}
			return nil
		}
		bf.text = getStr(bm, "text", "Text")
		bf.voice = getStr(bm, "voice", "Voice")
		bf.shouldListen = getBool(bm, "should_listen", "ShouldListen", "shouldListen")
		bf.cancel = getBool(bm, "cancel", "Cancel")
		for _, key := range []string{"directives", "Directives"} {
			b, ok := bm[key]
			if !ok || isNull(b) {
				continue
			}
			var ds []vinsDeferredDirective
			if json.Unmarshal(b, &ds) != nil {
				bf.dirs = append(bf.dirs, invalidVinsDirective())
				continue
			}
			for _, d := range ds {
				bf.dirs = append(bf.dirs, d.directive())
			}
		}
		return bf
	}
	var base, cancelB branchFields
	baseSeen, cancelSeen := false, false
	for _, key := range []string{"base_response", "BaseResponse", "baseResponse"} {
		if raw, ok := root[key]; ok && !isNull(raw) {
			baseSeen = true
			bf := parseBranch(raw)
			if base.text == nil {
				base.text = bf.text
			}
			if base.voice == nil {
				base.voice = bf.voice
			}
			if base.shouldListen == nil {
				base.shouldListen = bf.shouldListen
			}
			base.dirs = append(base.dirs, bf.dirs...)
		}
	}
	for _, key := range []string{"cancel_response", "CancelResponse", "cancelResponse"} {
		if raw, ok := root[key]; ok && !isNull(raw) {
			cancelSeen = true
			bf := parseBranch(raw)
			if cancelB.cancel == nil {
				cancelB.cancel = bf.cancel
			}
			cancelB.dirs = append(cancelB.dirs, bf.dirs...)
		}
	}
	if baseSeen || cancelSeen {
		union := append(append([]*directives.TDirective{}, base.dirs...), cancelB.dirs...)
		if cancelSeen {
			cr := &streaming.TDeferedAliceResponseProto_TCancelResponse{}
			if cancelB.cancel != nil {
				cr.Cancel = *cancelB.cancel
			}
			cr.Directives = union
			resp.TDeferredResponse = &streaming.TDeferedAliceResponseProto_CancelResponse{CancelResponse: cr}
		} else {
			br := &streaming.TDeferedAliceResponseProto_TBaseResponse{}
			if base.text != nil {
				br.Text = base.text
			}
			if base.shouldListen != nil {
				br.ShouldListen = *base.shouldListen
			}
			if base.voice != nil {
				br.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), *base.voice))
			}
			br.Directives = union
			resp.TDeferredResponse = &streaming.TDeferedAliceResponseProto_BaseResponse{BaseResponse: br}
		}
	}
	return resp
}

func vinsKindName(namespace, name string) string {
	switch {
	case namespace == "Spotter" && name == "Validation":
		return "SpotterValidation"
	case namespace == "TTS" && name == "Generate":
		return "TtsGenerate"
	case (namespace == "TTS" && name == "Timings") || name == "TtsTimings":
		return "TtsTimings"
	}
	return name
}

func (f Frame) marshalVinsJSON() ([]byte, error) {
	bare := f.Raw
	if n := len(f.Prefix); n > 0 && n <= len(f.Raw) && bytes.Equal(f.Raw[:n], f.Prefix) {
		bare = f.Raw[n:]
	}
	if f.Server == nil {
		return bare, nil
	}
	if sc := f.Server.GetStreamControl(); sc != nil {
		root := map[string]json.RawMessage{}
		if len(bare) > 0 {
			if err := json.Unmarshal(bare, &root); err != nil {
				root = map[string]json.RawMessage{}
			}
		}
		scJSON := map[string]json.RawMessage{}
		if inner, ok := root["streamcontrol"]; ok && len(inner) > 0 {
			if err := json.Unmarshal(inner, &scJSON); err != nil || scJSON == nil {
				scJSON = map[string]json.RawMessage{}
			}
		}
		id, err := json.Marshal(sc.GetMessageId())
		if err != nil {
			return bare, err
		}
		scJSON["messageId"] = id
		sid, err := json.Marshal(sc.GetStreamId())
		if err != nil {
			return bare, err
		}
		scJSON["streamId"] = sid
		if sc.GetClose() != nil {
			scJSON["action"] = json.RawMessage(`0`)
			if reason, err := json.Marshal(int32(sc.GetClose().GetReason())); err == nil {
				scJSON["reason"] = reason
			}
		}
		scBytes, err := json.Marshal(scJSON)
		if err != nil {
			return bare, err
		}
		root["streamcontrol"] = scBytes
		return json.Marshal(root)
	}
	if e := f.Server.GetEvent(); e != nil {
		if out, ok := rewriteVinsDirectiveHeader(bare, e.GetHeader()); ok {
			return out, nil
		}
	}
	return bare, nil
}

func rewriteVinsDirectiveHeader(raw []byte, h *header.TEventHeader) ([]byte, bool) {
	if h == nil || len(raw) == 0 {
		return nil, false
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, false
	}
	dirRaw, ok := root["directive"]
	if !ok {
		return nil, false
	}
	var dir map[string]json.RawMessage
	if err := json.Unmarshal(dirRaw, &dir); err != nil {
		return nil, false
	}
	hdrRaw, ok := dir["header"]
	if !ok {
		return nil, false
	}
	var hdr map[string]json.RawMessage
	if err := json.Unmarshal(hdrRaw, &hdr); err != nil {
		return nil, false
	}
	changed := false
	if ref := h.GetRefMessageId(); ref != "" {
		if b, err := json.Marshal(ref); err == nil {
			if old, ok := hdr["refMessageId"]; !ok || !bytes.Equal(old, b) {
				hdr["refMessageId"] = b
				changed = true
			}
		}
	}
	if h.StreamId != nil {
		if b, err := json.Marshal(*h.StreamId); err == nil {
			if old, ok := hdr["streamId"]; !ok || !bytes.Equal(old, b) {
				hdr["streamId"] = b
				changed = true
			}
		}
	}
	if !changed {
		return nil, false
	}
	if b, err := json.Marshal(hdr); err == nil {
		dir["header"] = b
		if b, err := json.Marshal(dir); err == nil {
			root["directive"] = b
			if out, err := json.Marshal(root); err == nil {
				return out, true
			}
		}
	}
	return nil, false
}
