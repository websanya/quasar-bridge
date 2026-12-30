package wire

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"strings"

	stat "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/request_stat"
)

// Project only playback evidence. The raw payload also contains credentials.
// The original message is forwarded unchanged.
func decodeRequestStat(payload []byte, ref string) *stat.TRequestStat {
	var fields map[string]jsontext.Value
	if len(payload) > 64<<10 || json.Unmarshal(payload, &fields) != nil || fields == nil {
		return nil
	}
	var canceled bool
	var failure string
	ts := &stat.TRequestStat_TTimestamps{}
	for name, raw := range fields {
		switch statKey(name) {
		case "refmessageid", "requestmessageid":
			var id string
			if json.Unmarshal(raw, &id) != nil || id == "" || (ref != "" && ref != id) {
				return nil
			}
			ref = id
		case "cancelled", "canceled", "cancelledtts", "canceledtts":
			var b bool
			if json.Unmarshal(raw, &b) != nil {
				return nil
			}
			canceled = canceled || b
		case "error":
			var s string
			if json.Unmarshal(raw, &s) != nil {
				failure = "other"
			} else if s != "" {
				s = strings.ToLower(s)
				switch {
				case IsNoSpeech(s):
					failure = "no_speech"
				case strings.Contains(s, "cancel"):
					canceled = true
				case strings.Contains(s, "timeout") || strings.Contains(s, "timed out") || strings.Contains(s, "deadline"):
					failure = "timeout"
				default:
					failure = "other"
				}
			}
		case "timestamps":
			var times map[string]jsontext.Value
			if json.Unmarshal(raw, &times) != nil {
				return nil
			}
			for k, v := range times {
				var dest **string
				switch statKey(k) {
				case "onsoundplayerbegintime":
					dest = &ts.OnSoundPlayerBeginTime
				case "onsoundplayerendtime":
					dest = &ts.OnSoundPlayerEndTime
				case "onplayerbegin":
					dest = &ts.OnPlayerBegin
				case "onplayerend":
					dest = &ts.OnPlayerEnd
				default:
					continue
				}
				num := string(v)
				if v.Kind() == '"' && json.Unmarshal(v, &num) != nil {
					continue
				}
				if n, err := strconv.ParseUint(num, 10, 64); err == nil && n > 0 {
					*dest = new(num)
				}
			}
		}
	}
	if ref == "" || len(ref) > 128 || strings.TrimSpace(ref) != ref {
		return nil
	}
	if canceled {
		failure = "canceled"
	}
	s := &stat.TRequestStat{RequestMessageId: ref, Timestamps: ts}
	if failure != "" {
		s.Error = &failure
	}
	return s
}

// The SDK reports an empty listening window through RequestStat.Error.
func IsNoSpeech(s string) bool {
	switch statKey(strings.TrimSpace(s)) {
	case "nospeech", "nospeechdetected", "nospeechdetectederror", "errornospeechdetected":
		return true
	}
	return false
}

func statKey(s string) string { return strings.ToLower(strings.ReplaceAll(s, "_", "")) }
