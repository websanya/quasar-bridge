package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/reply"
	"github.com/skrashevich/quasar-bridge/internal/sound"
)

type externalMediaRequest struct {
	Text    string `json:"text"`
	Speaker string `json:"speaker,omitempty"`
	Active  bool   `json:"active"`
	DryRun  bool   `json:"dry_run,omitempty"`
}

type externalMediaAudio struct {
	URL      string `json:"url"`
	Live     bool   `json:"live"`
	Title    string `json:"title"`
	StreamID string `json:"stream_id,omitempty"`
}

type externalMediaResponse struct {
	Handled           bool                `json:"handled"`
	Active            bool                `json:"active"`
	Speech            string              `json:"speech"`
	Speak             bool                `json:"speak"`
	Audio             *externalMediaAudio `json:"audio"`
	Stop              bool                `json:"stop"`
	SuppressListening bool                `json:"suppress_listening"`
}

// externalMediaEndpointConfig is one item of QUASAR_EXTERNAL_MEDIA_ENDPOINTS.
type externalMediaEndpointConfig struct {
	URL      string                  `json:"url"`
	TokenEnv string                  `json:"token_env"`
	Token    string                  `json:"token"`
	Triggers externalMediaTriggerList `json:"triggers"`
}

// externalMediaTriggerList accepts both a JSON array and a comma or
// semicolon separated string.
type externalMediaTriggerList []string

func (l *externalMediaTriggerList) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var arr []string
		if err := json.Unmarshal(data, &arr); err != nil {
			return err
		}
		*l = normalizeExternalMediaTriggers(arr)
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	*l = normalizeExternalMediaTriggers(splitExternalMediaList(s))
	return nil
}

type externalMediaEndpoint struct {
	URL      string
	Token    string
	Triggers []string
}

type externalMediaActiveKey struct {
	Speaker string
	Index   int
}

type externalMediaPendingHit struct {
	Index int
	Text  string
	At    time.Time
}

var (
	extMediaMatchClient = &http.Client{Timeout: 350 * time.Millisecond}
	extMediaPlayClient  = &http.Client{Timeout: 20 * time.Second}

	extMediaMu        sync.Mutex

	extMediaActiveAt  = map[externalMediaActiveKey]time.Time{}
	extMediaActiveTTL = 2 * time.Hour

	extMediaPendingMu  sync.Mutex
	extMediaPending    = map[string]externalMediaPendingHit{}
	extMediaPendingTTL = 15 * time.Second
)

const extMediaDefaultSpeaker = "default"

func init() {
	// Link play_sound with external media without an import cycle: the sound
	// package calls this hook after a successful playback.
	sound.RegisterPlayHook(func(ctx context.Context, req sound.Request) {
		speaker := externalMediaSpeakerKey(ctx)
		if req.URL != "" {
			origin := externalMediaOrigin(req.URL)
			if origin == "" {
				return
			}
			for i, ep := range externalMediaEndpoints() {
				if externalMediaOrigin(ep.URL) == origin {
					setExternalMediaActiveFor(speaker, i, true)
				}
			}
			return
		}
		if req.Command == "stop" || req.Command == "pause" {
			clearExternalMediaActiveFor(speaker)
		}
	})
}

func externalMediaURL() string {
	return strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_URL"))
}

func externalMediaToken() string {
	return strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_TOKEN"))
}

func splitExternalMediaList(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ';' })
}

func normalizeExternalMediaTriggers(parts []string) []string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(p)), "ё", "е")
		if t != "" {
			out = append(out, t)
		}
	}
	return out
}

func externalMediaTriggers() []string {
	return normalizeExternalMediaTriggers(splitExternalMediaList(os.Getenv("QUASAR_EXTERNAL_MEDIA_TRIGGERS")))
}

// externalMediaEndpoints resolves the webhook chain. Priority:
// QUASAR_EXTERNAL_MEDIA_ENDPOINTS, then QUASAR_EXTERNAL_MEDIA_URLS, then the
// legacy single QUASAR_EXTERNAL_MEDIA_URL.
func externalMediaEndpoints() []externalMediaEndpoint {
	if raw := strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_ENDPOINTS")); raw != "" {
		var configs []externalMediaEndpointConfig
		if err := json.Unmarshal([]byte(raw), &configs); err == nil {
			globalToken := externalMediaToken()
			globalTriggers := externalMediaTriggers()
			endpoints := make([]externalMediaEndpoint, 0, len(configs))
			for _, cfg := range configs {
				endpointURL := strings.TrimSpace(cfg.URL)
				if endpointURL == "" {
					continue
				}
				token := strings.TrimSpace(cfg.Token)
				if envName := strings.TrimSpace(cfg.TokenEnv); envName != "" {
					if value := strings.TrimSpace(os.Getenv(envName)); value != "" {
						token = value
					}
				}
				if token == "" {
					token = globalToken
				}
				triggers := []string(cfg.Triggers)
				if len(triggers) == 0 {
					triggers = globalTriggers
				}
				endpoints = append(endpoints, externalMediaEndpoint{URL: endpointURL, Token: token, Triggers: triggers})
			}
			if len(endpoints) > 0 {
				return endpoints
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_URLS")); raw != "" {
		token := externalMediaToken()
		triggers := externalMediaTriggers()
		endpoints := make([]externalMediaEndpoint, 0, len(raw))
		for _, part := range splitExternalMediaList(raw) {
			if endpointURL := strings.TrimSpace(part); endpointURL != "" {
				endpoints = append(endpoints, externalMediaEndpoint{URL: endpointURL, Token: token, Triggers: triggers})
			}
		}
		if len(endpoints) > 0 {
			return endpoints
		}
	}
	if endpointURL := externalMediaURL(); endpointURL != "" {
		return []externalMediaEndpoint{{URL: endpointURL, Token: externalMediaToken(), Triggers: externalMediaTriggers()}}
	}
	return nil
}

func externalMediaEnabled() bool {
	return len(externalMediaEndpoints()) > 0
}

func externalMediaSpeakerKey(ctx context.Context) string {
	if ctx != nil {
		if key := dialogue.SpeakerKey(ctx); key != "" {
			return key
		}
	}
	return extMediaDefaultSpeaker
}

func externalMediaActiveFor(speaker string, index int) bool {
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	key := externalMediaActiveKey{Speaker: speaker, Index: index}
	markedAt, ok := extMediaActiveAt[key]
	if ok && time.Since(markedAt) >= extMediaActiveTTL {
		delete(extMediaActiveAt, key)
		ok = false
	}
	return ok
}

func setExternalMediaActiveFor(speaker string, index int, active bool) {
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	key := externalMediaActiveKey{Speaker: speaker, Index: index}
	if active {
		extMediaActiveAt[key] = time.Now()
	} else {
		delete(extMediaActiveAt, key)
	}
}

func clearExternalMediaActiveFor(speaker string) {
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	for key := range extMediaActiveAt {
		if key.Speaker == speaker {
			delete(extMediaActiveAt, key)
		}
	}
}

// markExternalMediaActive and markExternalMediaInactive keep the old
// speaker-wide semantics for compatibility.
func markExternalMediaActive(ctx context.Context) {
	speaker := externalMediaSpeakerKey(ctx)
	endpoints := externalMediaEndpoints()
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	now := time.Now()
	for i := range endpoints {
		extMediaActiveAt[externalMediaActiveKey{Speaker: speaker, Index: i}] = now
	}
}

func markExternalMediaInactive(ctx context.Context) {
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	if ctx == nil {
		extMediaActiveAt = map[externalMediaActiveKey]time.Time{}
		return
	}
	speaker := externalMediaSpeakerKey(ctx)
	for key := range extMediaActiveAt {
		if key.Speaker == speaker {
			delete(extMediaActiveAt, key)
		}
	}
}

func externalMediaActive(ctx context.Context) bool {
	speaker := externalMediaSpeakerKey(ctx)
	extMediaMu.Lock()
	defer extMediaMu.Unlock()
	for key, markedAt := range extMediaActiveAt {
		if key.Speaker != speaker {
			continue
		}
		if time.Since(markedAt) >= extMediaActiveTTL {
			delete(extMediaActiveAt, key)
			continue
		}
		return true
	}
	return false
}

func setExternalMediaPending(speaker string, index int, text string) {
	extMediaPendingMu.Lock()
	defer extMediaPendingMu.Unlock()
	extMediaPending[speaker] = externalMediaPendingHit{Index: index, Text: strings.TrimSpace(text), At: time.Now()}
}

func takeExternalMediaPending(speaker string) (externalMediaPendingHit, bool) {
	extMediaPendingMu.Lock()
	defer extMediaPendingMu.Unlock()
	hit, ok := extMediaPending[speaker]
	delete(extMediaPending, speaker)
	if !ok || time.Since(hit.At) >= extMediaPendingTTL {
		return externalMediaPendingHit{}, false
	}
	return hit, true
}

func externalMediaOrigin(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return ""
	}
	return strings.ToLower(parsed.Scheme) + "://" + strings.ToLower(parsed.Host)
}

func externalMediaMatchesTrigger(text string, triggers []string) bool {
	if len(triggers) == 0 {
		return true
	}
	low := strings.ReplaceAll(strings.ToLower(text), "ё", "е")
	for _, t := range triggers {
		if strings.Contains(low, t) {
			return true
		}
	}
	return false
}

// externalMediaProbeOrder lists endpoint indexes for probing: endpoints
// already active for the speaker come first, then the rest in config order.
func externalMediaProbeOrder(ctx context.Context) []int {
	endpoints := externalMediaEndpoints()
	speaker := externalMediaSpeakerKey(ctx)
	var active, rest []int
	for i := range endpoints {
		if externalMediaActiveFor(speaker, i) {
			active = append(active, i)
		} else {
			rest = append(rest, i)
		}
	}
	order := make([]int, 0, len(endpoints))
	order = append(order, active...)
	return append(order, rest...)
}

func callExternalMedia(ctx context.Context, client *http.Client, endpoint externalMediaEndpoint, payload externalMediaRequest) (*externalMediaResponse, error) {
	if endpoint.URL == "" {
		return nil, fmt.Errorf("external media url is not configured")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token := strings.TrimSpace(endpoint.Token); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("external media status %d", resp.StatusCode)
	}
	var out externalMediaResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// externalMediaMatches runs a fast dry-run check (~1ms on LAN) so unrelated
// queries pass straight through to Yandex / Home Assistant / LLM. Endpoints
// already active for the speaker are probed first; the trigger filter only
// applies to endpoints that are not active. The winning endpoint index is
// remembered for handleExternalMedia.
func externalMediaMatches(ctx context.Context, text string) bool {
	endpoints := externalMediaEndpoints()
	if len(endpoints) == 0 {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	speaker := externalMediaSpeakerKey(ctx)
	for _, index := range externalMediaProbeOrder(ctx) {
		endpoint := endpoints[index]
		active := externalMediaActiveFor(speaker, index)
		if !active && !externalMediaMatchesTrigger(text, endpoint.Triggers) {
			continue
		}
		resp, err := callExternalMedia(ctx, extMediaMatchClient, endpoint, externalMediaRequest{
			Text:    text,
			Speaker: speaker,
			Active:  active,
			DryRun:  true,
		})
		if err == nil && resp != nil && resp.Handled {
			setExternalMediaPending(speaker, index, text)
			return true
		}
	}
	return false
}

func handleExternalMedia(ctx context.Context, text string) (string, error) {
	endpoints := externalMediaEndpoints()
	if len(endpoints) == 0 {
		return "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	speaker := externalMediaSpeakerKey(ctx)

	index := -1
	var resp *externalMediaResponse
	var err error
	if pending, ok := takeExternalMediaPending(speaker); ok && pending.Text == strings.TrimSpace(text) && pending.Index >= 0 && pending.Index < len(endpoints) {
		// Call exactly the endpoint chosen during the dry-run preflight.
		index = pending.Index
		resp, err = callExternalMedia(ctx, extMediaPlayClient, endpoints[index], externalMediaRequest{
			Text:    text,
			Speaker: speaker,
			Active:  externalMediaActiveFor(speaker, index),
		})
		if err != nil {
			return "", err
		}
		if resp == nil || !resp.Handled {
			return "", nil
		}
	} else {
		// Fallback pass: no usable pending hit, walk the chain in the same
		// order until one endpoint handles the text.
		var lastErr error
		handled := false
		for _, probe := range externalMediaProbeOrder(ctx) {
			endpoint := endpoints[probe]
			active := externalMediaActiveFor(speaker, probe)
			if !active && !externalMediaMatchesTrigger(text, endpoint.Triggers) {
				continue
			}
			out, callErr := callExternalMedia(ctx, extMediaPlayClient, endpoint, externalMediaRequest{
				Text:    text,
				Speaker: speaker,
				Active:  active,
			})
			if callErr != nil {
				lastErr = callErr
				continue
			}
			if out != nil && out.Handled {
				index, resp, err, handled = probe, out, nil, true
				break
			}
		}
		if !handled {
			return "", lastErr
		}
	}

	if resp.SuppressListening {
		reply.SuppressListening(ctx)
	}
	if resp.Stop {
		if err := sound.Play(ctx, sound.Request{Command: "stop"}); err != nil {
			return "", err
		}
	} else if resp.Audio != nil && strings.TrimSpace(resp.Audio.URL) != "" {
		streamID := strings.TrimSpace(resp.Audio.StreamID)
		if streamID == "" {
			streamID = newID()
		}
		if err := sound.Play(ctx, sound.Request{
			URL:      resp.Audio.URL,
			StreamID: streamID,
			Title:    resp.Audio.Title,
			Speak:    resp.Speak,
			Live:     resp.Audio.Live,
		}); err != nil {
			return "", err
		}
	}
	// Apply the endpoint verdict after playback so a stop triggered above
	// cannot wipe a fresh active mark.
	setExternalMediaActiveFor(speaker, index, resp.Active)
	return strings.TrimSpace(resp.Speech), nil
}
