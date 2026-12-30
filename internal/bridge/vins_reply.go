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
				"namespace": "System",
				"name":      "ContinueRequest",
				"messageId": newID(),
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
				"namespace": "System",
				"name":      "CancelRequest",
				"messageId": newID(),
			},
			"payload": map[string]any{
				"requestMessageId": requestMessageID,
				"reason":           "local_execution",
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
				"text":    text,
				"voice":   "shitova.us",
				"emotion": "neutral",
				"lang":    "ru-RU",
				"format":  "audio/opus",
				"quality": "UltraHigh",
			},
		},
	})
}

// replyVinsJSON answers a legacy PTBF/VINS JSON request with the VINS JSON
// VinsResponse envelope: the same placeholder, sound and listening policy the
// AAPI reply applies, expressed as directives inside the JSON payload.
func (n *Native) replyVinsJSON(p *nativeRequest, text, voice, speech string) error {
	silentPlayback := n.hasSilentPlayback(p)
	shouldListen := n.ShouldListen && !silentPlayback && reply.ListeningAllowed(p.ctx)
	soundDirectives := n.takeSound(p)

	if err := n.sendVinsResponse(p, text, voice, silentPlayback, shouldListen, soundDirectives, false); err != nil {
		return err
	}
	n.captureDelivered(p, text, true, silentPlayback || len(soundDirectives) > 0, true)
	if silentPlayback {
		return nil
	}
	return n.synthesize(p, speech)
}

func vinsDirectives(soundDirectives []*directive.TDirective, placeholder bool) []map[string]any {
	directives := make([]map[string]any, 0, len(soundDirectives)+1)
	if placeholder {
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

	return directives
}

func (n *Native) sendVinsResponse(p *nativeRequest, text, voice string, silentPlayback, shouldListen bool, soundDirectives []*directive.TDirective, streaming bool) error {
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
		"request_id":  p.applicationID(),
		"response_id": cmp.Or(p.responseID, newID()),
		"dialog_id":   p.request.GetHeader().GetDialogId(),
	}
	if p.request.GetHeader().GetSequenceNumber() != 0 {
		headerPayload["sequence_number"] = p.request.GetHeader().GetSequenceNumber()
	}

	body := map[string]any{"directives": vinsDirectives(soundDirectives, !silentPlayback)}
	if streaming {
		body["is_streaming"] = true
	} else {
		card := map[string]any{"type": "simple_text", "text": text}
		body["card"], body["cards"] = card, []map[string]any{card}
	}
	return n.sendVinsDirective(p, "VinsResponse", map[string]any{"header": headerPayload, "voice_response": voiceResp, "response": body})
}

func (n *Native) sendVinsDirective(p *nativeRequest, name string, payload map[string]any) error {
	if err := p.ctx.Err(); err != nil {
		return err
	}
	b, err := json.Marshal(map[string]any{"directive": map[string]any{
		"header":  map[string]any{"namespace": "Vins", "name": name, "messageId": newID(), "refMessageId": p.id},
		"payload": payload,
	}})
	if err != nil {
		return err
	}
	return n.down(p.ctx, websocket.MessageText, b)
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
