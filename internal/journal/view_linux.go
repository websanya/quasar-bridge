package journal

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"syscall"
)

const conversationPath = "/data/opt/quasar-bridge/private/conversations.jsonl"
const window = 192 << 10
const pageSize = 100

type source struct {
	path    string
	backups int
}
type page struct {
	Source string           `json:"source"`
	Rows   []map[string]any `json:"rows"`
	Next   string           `json:"next"`
}
type query struct {
	Source string
	Cursor string
}

var expired = errors.New("expired log cursor")

// Only the station build wires this into the authenticated, peer-bound listener.
// Use a separate limit so a long export never occupies all inbox slots.
func (w *Writer) LogHandler() http.Handler {
	files := map[string]source{
		"conversation": {conversationPath, 2},
		"bridge":       {"/tmp/quasar-bridge.log", 1},
		"hardware":     {"/tmp/station-hw.log", 1},
		"alice":        {"/data/quasar/daemons_logs/maind.log", 1},
		"media":        {"/data/quasar/daemons_logs/mediad.log", 1},
	}
	return w.handler(files)
}

func (w *Writer) handler(files map[string]source) http.Handler {
	var key [32]byte
	rand.Read(key[:])
	slot := make(chan struct{}, 1)
	return http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			out.WriteHeader(429)
			return
		}
		var q query
		dec := json.NewDecoder(http.MaxBytesReader(out, r.Body, 1024))
		dec.DisallowUnknownFields()
		if dec.Decode(&q) != nil || dec.Decode(new(any)) != io.EOF || len(q.Cursor) > 43 {
			out.WriteHeader(400)
			return
		}
		src, ok := files[q.Source]
		if !ok {
			out.WriteHeader(400)
			return
		}
		if q.Source == "conversation" {
			c := w.Config()
			if !c.Enabled || c.Path != src.path {
				out.WriteHeader(404)
				return
			}
			src.backups = c.MaxBackups
		}
		p, err := readPage(src, q, key[:])
		if errors.Is(err, expired) {
			out.WriteHeader(409)
			return
		}
		if errors.Is(err, os.ErrNotExist) {
			out.WriteHeader(404)
			return
		}
		if err != nil {
			out.WriteHeader(503)
			return
		}
		out.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(out).Encode(p)
	})
}

// A cursor identifies a boundary in a specific file, including after a rename.
// Bind it to the source, process and preceding bytes so a truncated file cannot
// silently move the reader to an unrelated record.
func boundary(f *os.File, name string, inode uint64, offset int64, key []byte) (string, error) {
	var sample [64]byte
	n := min(offset, int64(len(sample)))
	if _, err := f.ReadAt(sample[:n], offset-n); err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s:%d:%d:", name, inode, offset)
	mac.Write(sample[:n])
	return fmt.Sprintf("%x.%d", mac.Sum(nil)[:12], offset), nil
}

func openLogRead(path string) (*os.File, os.FileInfo, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, ErrUnsafe
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	st, err := f.Stat()
	if err != nil || !os.SameFile(before, st) || !st.Mode().IsRegular() {
		f.Close()
		return nil, nil, ErrUnsafe
	}
	sys := st.Sys().(*syscall.Stat_t)
	if sys.Nlink != 1 || sys.Uid != uint32(os.Geteuid()) || st.Mode().Perm()&0022 != 0 {
		f.Close()
		return nil, nil, ErrUnsafe
	}
	return f, st, nil
}

var ErrUnsafe = errors.New("unsafe log source")

func readPage(src source, q query, key []byte) (page, error) {
	p := page{Source: q.Source, Rows: []map[string]any{}}
	var want int64
	if q.Cursor != "" {
		_, tail, _ := strings.Cut(q.Cursor, ".")
		n, err := strconv.ParseInt(tail, 10, 64)
		if err != nil || n < 1 {
			return p, expired
		}
		want = n
	}
	found := false
	seen := map[uint64]bool{}
	for i := 0; i <= src.backups; i++ {
		path := src.path
		if i > 0 {
			path += "." + strconv.Itoa(i)
		}
		f, st, err := openLogRead(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return p, err
		}
		done, err := func() (bool, error) {
			defer f.Close()
			found = true
			inode := st.Sys().(*syscall.Stat_t).Ino
			if seen[inode] {
				return true, expired
			}
			seen[inode] = true
			end := st.Size()
			if want > 0 {
				if end < want {
					return false, nil
				}
				mark, err := boundary(f, q.Source, inode, want, key)
				if err != nil {
					return true, err
				}
				if !hmac.Equal([]byte(mark), []byte(q.Cursor)) {
					return false, nil
				}
				end = want
				want = 0
			}
			if end == 0 {
				return false, nil
			}
			if len(p.Rows) > 0 {
				p.Next, err = boundary(f, q.Source, inode, end, key)
				return true, err
			}
			start := max(int64(0), end-window)
			buf := make([]byte, end-start)
			if _, err := f.ReadAt(buf, start); err != nil {
				return true, err
			}
			// Skip a final line still being written. Never decode a fragment as JSON.
			pos := bytes.LastIndexByte(buf, '\n') + 1
			if pos == 0 && start > 0 {
				p.Rows = append(p.Rows, map[string]any{"event": "oversized", "truncated": true})
			}
			for pos > 0 && len(p.Rows) < pageSize {
				left := bytes.LastIndexByte(buf[:pos-1], '\n') + 1
				if left == 0 && start != 0 {
					if len(p.Rows) > 0 {
						break
					}
					p.Rows = append(p.Rows, map[string]any{"event": "oversized", "truncated": true})
					pos = 0
					break
				}
				line := buf[left : pos-1]
				if len(line) > 0 {
					p.Rows = append(p.Rows, project(q.Source, line))
				}
				pos = left
			}
			if off := start + int64(pos); off > 0 {
				p.Next, err = boundary(f, q.Source, inode, off, key)
				return true, err
			}
			return false, nil
		}()
		if done || err != nil {
			return p, err
		}
	}
	if want > 0 {
		return p, expired
	}
	if !found {
		return p, os.ErrNotExist
	}
	return p, nil
}

var secret = regexp.MustCompile(`(?i)(?:\b(?:[\w-]*[_-])?(?:authorization|bearer|basic|password|passwd|cookie|secret|api[_-]?key|token)\b|пароль|токен|(?:https?|wss?)://|sk-[\w-]{12,}|eyJ[\w-]{10,}\.|-----BEGIN|[A-Za-z0-9_+/=-]{52,})`)
var sdkLine = regexp.MustCompile(`^\[[\d:]+\] \[([\d:. -]+)\] \[([\w.-]{1,48})\] \[([a-zA-Z]+)\] \[([\w.:-]{1,96})\] (.*)$`)
var sdkEvent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_().]{0,60}(?: [A-Za-z]+\.[A-Za-z]+)?`)
var sdkState = regexp.MustCompile(`^(?:onAliceStateChanged|onPlayerStateChanged|onPlaybackStateChanged): ([A-Z_]{1,36})`)
var operational = regexp.MustCompile(`^(time|level|msg|message|timestamp|target|request|error|error_class|version|active_frames|aggregate_(?:text_bytes|present|final|index)|bytes|calls|cards|code|completed|connection|count|direction|directives|elapsed_ms|event|event_type|fallback|finished_reported|first_text_ms|format|framing|has_stream|hypotheses|matched|mode|name|network_access|offset_known|offset_ms|ok|packet_id|payload_bytes|periodicity|phase|playback_reported|player_state|prefix_tag|present|quick|ready|required|route|routing_revision|search_end_ms|search_start_ms|sent|skipped|source|status|stream|stream_tag|text_bytes|tool|tools|transport_type|unknown_request_bytes|voice_text_bytes|voiced_fraction|wait_client_approval|whisper|zcr|service)$`)
var conversation = regexp.MustCompile(`^(time|event|request|session|kind|route|text|speech|delivered|elapsed_ms|truncated|playback|playback_started|playback_ended|error_class|input_source|previous|listen_requested|phase|duration_ms|reason)$`)

// Only shipped event names may carry free-form words from operational logs.
// All other string fields must be short machine values, never payloads.
var formatControl = regexp.MustCompile(`[\x00-\x08\x0B-\x1F\x7F\p{Cf}]`)
var machineValue = regexp.MustCompile(`^[A-Za-z0-9._:()/-]{1,96}$`)

func knownMessage(s string) bool {
	switch s {
	case "AirPlay configuration rejected", "ChatGPT authentication command failed", "Home Assistant check failed", "LLM check failed":
		return true
	case "LLM compatibility check failed", "LLM model discovery failed", "MCP check failed", "acoustic_whisper":
		return true
	case "acoustic_whisper_unavailable", "airplay_media_failed", "airplay_shutdown_failed", "airplay_start_failed":
		return true
	case "airplay_stop_failed", "assistant_answer_rejected", "assistant_tool", "background_lookup":
		return true
	case "cannot encode LLM compatibility parameters", "configuration rejected", "connection handler panicked", "conversation log rejected":
		return true
	case "conversation_log_write_failed", "diagnostic flags are mutually exclusive", "diagnostic_query_canceled", "diagnostic_query_failed":
		return true
	case "diagnostics listener failed", "diagnostics listener unavailable", "diagnostics listening", "external_media_configured":
		return true
	case "external_media_endpoints_invalid", "external_media_endpoints_skipped", "failed to spawn connection thread", "frame":
		return true
	case "home_inventory", "home_warm", "inbox indication unavailable", "inbox_config_rejected":
		return true
	case "inbox_listener_unavailable", "inbox_storage_unavailable", "invalid web search timezone", "listener failed":
		return true
	case "listening", "llm_failure_after_cancel", "mcp_server", "music playback needs assistant_tools.music_base_url reachable by the speaker":
		return true
	case "music queue configuration rejected", "music_control", "music_stream_track", "native_asr_aggregate":
		return true
	case "native_asr_final", "native_cloud_route_after_local_stream", "native_cloud_shape", "native_diagnostics_failed":
		return true
	case "native_fallback", "native_listen_revoke_failed", "native_local_stop_unavailable", "native_music_failed":
		return true
	case "native_playback_status", "native_player_state", "native_prefetch_retry", "native_progress_started":
		return true
	case "native_recovery_failed", "native_reply_failed", "native_request_shape", "native_retry_guard":
		return true
	case "native_route", "native_route_decision", "native_server_ready", "native_stop_tts_failed":
		return true
	case "native_timings_dropped", "native_tts_prefetch", "native_tts_ready", "native_voice_interrupt":
		return true
	case "native_voice_stop", "news_cache_refresh", "nightlight restored after idle", "quasar-bridge starting":
		return true
	case "query failed", "ring release not confirmed", "ring write not confirmed", "routing rejected":
		return true
	case "routing_reload_rejected", "routing_reloaded", "server failed", "speaker_alice_pro_subscription_state":
		return true
	case "speaker_device_subscription_state", "speaker_subscription_state", "spotter_channel_complete", "station-hw listening":
		return true
	case "telemetry: structured logging initialized", "ticker tick panicked; continuing", "tts_whisper_enabled", "voice_web_search":
		return true
	case "ws_read_closed", "ws_session_error":
		return true

	}
	return false
}

func errorKind(s string) string {
	s = strings.ToLower(s)
	for _, token := range []string{"deadline exceeded", "timeout", "connection refused", "reset by peer", "closed network connection", "broken pipe", "permission denied", "address not available", "not found", "canceled", "cancelled", "unauthorized", "forbidden", "too many requests", "eof"} {
		if strings.Contains(s, token) {
			return token
		}
	}
	return "unknown"
}

func project(source string, line []byte) map[string]any {
	// The factory SDK includes raw payloads and private links. Only expose the
	// event envelope and known states. Conversation text has its own opt-in log.
	if source == "alice" || source == "media" {
		m := sdkLine.FindSubmatch(line)
		if m == nil {
			return map[string]any{"event": "unstructured", "redacted": true}
		}
		op := string(sdkEvent.Find(m[5]))
		if op == "" || secret.MatchString(op) {
			op = "sdk"
		}
		row := map[string]any{"time": strings.Replace(string(m[1]), " ", "T", 1) + "Z", "component": string(m[2]), "level": strings.ToUpper(string(m[3])), "location": string(m[4]), "event": op}
		if a := sdkState.FindSubmatch(m[5]); a != nil {
			row["state"] = string(a[1])
		}
		return row
	}
	var raw map[string]any
	if json.Unmarshal(line, &raw) != nil || raw == nil {
		return map[string]any{"event": "unstructured", "redacted": true}
	}
	if sub, ok := raw["fields"].(map[string]any); ok && source == "hardware" {
		for k, v := range sub {
			if _, exists := raw[k]; !exists {
				raw[k] = v
			}
		}
		delete(raw, "fields")
	}
	fields := operational
	if source == "conversation" {
		fields = conversation
	}
	row := map[string]any{}
	for k, v := range raw {
		if !fields.MatchString(k) {
			row["redacted"] = true
			continue
		}
		switch val := v.(type) {
		case bool, float64:
			row[k] = v
		case string:
			val = formatControl.ReplaceAllString(val, "")
			freeText := source == "conversation" && (k == "text" || k == "speech")
			message := k == "message" || k == "msg"
			if k == "error" {
				row[k] = errorKind(val)
				row["redacted"] = true
			} else if secret.MatchString(val) || (message && !knownMessage(val)) || (!freeText && !message && !machineValue.MatchString(val)) {
				row[k] = "[скрыто]"
				row["redacted"] = true
			} else {
				row[k] = val
			}
		default:
			row["redacted"] = true
		}
	}
	return row
}
