package bridge

import (
	"cmp"
	"encoding/json/v2"

	"github.com/coder/websocket"

	directive "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"

	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

// isLegacyVinsFrame reports whether a frame belongs to the legacy Midi PTBF
// protocol or to VINS JSON. Both answer with JSON envelopes instead of AAPI
// protobuf frames and must never use AAPI progress or continuation shapes.
func isLegacyVinsFrame(f wire.Frame) bool {
	return string(f.Prefix) == "PTBF" || f.VinsJSON || f.Legacy != nil
}

func marshalVinsContinue(requestMessageID string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"event": map[string]any{
			"header": map[string]any{
				"namespace":    "Vins",
				"name":         "ContinueRequest",
				"messageId":    newID(),
				"refMessageId": requestMessageID,
			},
			"payload": map[string]any{
				"requestMessageId": requestMessageID,
			},
		},
	})
}

func marshalVinsCancel(requestMessageID string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"event": map[string]any{
			"header": map[string]any{
				"namespace":    "Vins",
				"name":         "CancelRequest",
				"messageId":    newID(),
				"refMessageId": requestMessageID,
			},
			"payload": map[string]any{
				"requestMessageId": requestMessageID,
				"reason":           "local_execution",
				"local_execution":  map[string]any{},
			},
		},
	})
}

func marshalVinsTTSGenerate(ttsID, text string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"event": map[string]any{
			"header": map[string]any{
				"namespace": "TTS",
				"name":      "Generate",
				"messageId": ttsID,
			},
			"payload": map[string]any{
				"text":   text,
				"lang":   "ru-RU",
				"format": "audio/opus",
				"voice":  "shitova.us",
			},
		},
	})
}

// replyVinsJSON answers a legacy PTBF/VINS JSON request with the VINS JSON
// VinsResponse envelope: the same placeholder, sound and listening policy the
// AAPI reply applies, expressed as directives inside the JSON payload.
func (n *Native) replyVinsJSON(p *nativeRequest, text, voice, speech string) error {
	requestID := p.request.GetHeader().GetRequestId()
	if requestID == "" {
		requestID = p.id
	}
	silentPlayback := n.hasSilentPlayback(p)
	shouldListen := n.ShouldListen && !silentPlayback && reply.ListeningAllowed(p.ctx)
	soundDirectives := n.takeSound(p)

	directives := make([]map[string]any, 0, len(soundDirectives)+1)
	if !silentPlayback {
		directives = append(directives, map[string]any{
			"type":     "client_action",
			"name":     "tts_play_placeholder",
			"sub_name": "tts_play_placeholder",
			"payload":  map[string]any{"channel": "Dialog"},
		})
	}
	for _, d := range soundDirectives {
		dm := map[string]any{
			"type":     d.GetType(),
			"name":     d.GetName(),
			"sub_name": cmp.Or(d.GetAnalyticsType(), d.GetName()),
		}
		if d.GetAnalyticsType() != "" {
			dm["analytics_type"] = d.GetAnalyticsType()
		}
		if d.GetIsLedSilent() {
			dm["is_led_silent"] = true
		}
		switch {
		case d.GetPayload() != nil:
			dm["payload"] = d.GetPayload().AsMap()
		case len(d.GetPayloadRaw()) > 0:
			dm["payload_raw"] = d.GetPayloadRaw()
		default:
			dm["payload"] = map[string]any{}
		}
		directives = append(directives, dm)
	}

	var voiceResp map[string]any
	if silentPlayback {
		voiceResp = map[string]any{
			"has_voice_response": false,
			"should_listen":      false,
		}
	} else {
		voiceResp = map[string]any{
			"output_speech":      map[string]any{"type": "Simple", "text": voice},
			"has_voice_response": true,
			"should_listen":      shouldListen,
		}
	}

	headerPayload := map[string]any{
		"request_id":  requestID,
		"response_id": newID(),
		"dialog_id":   p.request.GetHeader().GetDialogId(),
	}
	if p.request.GetHeader().GetSequenceNumber() != 0 {
		headerPayload["sequence_number"] = p.request.GetHeader().GetSequenceNumber()
	}

	b, err := json.Marshal(map[string]any{
		"directive": map[string]any{
			"header": map[string]any{
				"namespace":    "Vins",
				"name":         "VinsResponse",
				"messageId":    newID(),
				"refMessageId": p.id,
			},
			"payload": map[string]any{
				"header":         headerPayload,
				"voice_response": voiceResp,
				"response": map[string]any{
					"card":       map[string]any{"type": "simple_text", "text": text},
					"cards":      []map[string]any{{"type": "simple_text", "text": text}},
					"directives": directives,
				},
			},
		},
	})
	if err != nil {
		return err
	}
	if err := n.down(p.ctx, websocket.MessageText, b); err != nil {
		return err
	}
	n.captureDelivered(p, text, true, silentPlayback || len(soundDirectives) > 0, true)
	if silentPlayback {
		return nil
	}
	return n.synthesize(p, speech)
}

// safeVinsCloudOutput accepts an early cloud VINS VinsResponse whenever every
// directive is a client_action, server_action or uniproxy_action (or carries
// no type). VinsResponse is downstream-only, so a held frame is safe to
// buffer while tonearm/llm resolves: dropped on the local route, replayed
// verbatim on the "yandex" route.
func safeVinsCloudOutput(directives []*directive.TDirective) bool {
	for _, d := range directives {
		switch d.GetType() {
		case "", "client_action", "server_action", "uniproxy_action":
		default:
			return false
		}
	}
	return true
}
