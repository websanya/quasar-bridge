package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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

var (
	extMediaMatchClient = &http.Client{Timeout: 350 * time.Millisecond}
	extMediaPlayClient  = &http.Client{Timeout: 20 * time.Second}

	extMediaMu        sync.Mutex
	extMediaActiveAt  = map[string]time.Time{}
	extMediaActiveTTL = 2 * time.Hour
)

const extMediaDefaultSpeaker = "default"

func externalMediaURL() string {
	return strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_URL"))
}

func externalMediaToken() string {
	return strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_TOKEN"))
}

func externalMediaTriggers() []string {
	raw := strings.TrimSpace(os.Getenv("QUASAR_EXTERNAL_MEDIA_TRIGGERS"))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.ToLower(strings.TrimSpace(p)); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func externalMediaEnabled() bool {
	return externalMediaURL() != ""
}

func externalMediaSpeakerKey(ctx context.Context) string {
	if ctx != nil {
		if key := dialogue.SpeakerKey(ctx); key != "" {
			return key
		}
	}
	return extMediaDefaultSpeaker
}

func markExternalMediaActive(ctx context.Context) {
	extMediaMu.Lock()
	extMediaActiveAt[externalMediaSpeakerKey(ctx)] = time.Now()
	extMediaMu.Unlock()
}

func markExternalMediaInactive(ctx context.Context) {
	extMediaMu.Lock()
	if ctx == nil {
		extMediaActiveAt = map[string]time.Time{}
	} else {
		delete(extMediaActiveAt, externalMediaSpeakerKey(ctx))
	}
	extMediaMu.Unlock()
}

func externalMediaActive(ctx context.Context) bool {
	key := externalMediaSpeakerKey(ctx)
	extMediaMu.Lock()
	markedAt, ok := extMediaActiveAt[key]
	if ok && time.Since(markedAt) >= extMediaActiveTTL {
		delete(extMediaActiveAt, key)
		ok = false
	}
	extMediaMu.Unlock()
	return ok
}

func externalMediaMatchesTrigger(text string) bool {
	triggers := externalMediaTriggers()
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

func callExternalMedia(ctx context.Context, client *http.Client, payload externalMediaRequest) (*externalMediaResponse, error) {
	endpoint := externalMediaURL()
	if endpoint == "" {
		return nil, fmt.Errorf("external media url is not configured")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := externalMediaToken(); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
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
// queries pass straight through to Yandex / Home Assistant / LLM.
func externalMediaMatches(ctx context.Context, text string) bool {
	if !externalMediaEnabled() {
		return false
	}
	active := externalMediaActive(ctx)
	if !active && !externalMediaMatchesTrigger(text) {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := callExternalMedia(ctx, extMediaMatchClient, externalMediaRequest{
		Text:    text,
		Speaker: externalMediaSpeakerKey(ctx),
		Active:  active,
		DryRun:  true,
	})
	return err == nil && resp != nil && resp.Handled
}

func handleExternalMedia(ctx context.Context, text string) (string, error) {
	if !externalMediaEnabled() {
		return "", nil
	}
	resp, err := callExternalMedia(ctx, extMediaPlayClient, externalMediaRequest{
		Text:    text,
		Speaker: externalMediaSpeakerKey(ctx),
		Active:  externalMediaActive(ctx),
	})
	if err != nil || resp == nil || !resp.Handled {
		return "", err
	}
	if resp.Active {
		markExternalMediaActive(ctx)
	} else {
		markExternalMediaInactive(ctx)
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
	return strings.TrimSpace(resp.Speech), nil
}
