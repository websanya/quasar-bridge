// Package sound scopes playback to the speaker handling the current request.
package sound

import (
	"context"
	"errors"
	"strings"
	"sync"
	"uuid"
)

type Request struct {
	Sound    string `json:"sound,omitempty"`
	URL      string `json:"url,omitempty"`
	Command  string `json:"command,omitempty"`
	StreamID string `json:"stream_id,omitempty"`
	Title    string `json:"title,omitempty"`
	OffsetMS int64  `json:"offset_ms,omitzero"`
	Speak    bool   `json:"-"`
	Live     bool   `json:"-"`
}

type PlaybackState struct {
	Present     bool
	OffsetKnown bool
	StreamID    string
	OffsetMS    int64
	PlayerState string
}
type playbackKey struct{}

func WithPlaybackState(ctx context.Context, state PlaybackState) context.Context {
	return context.WithValue(ctx, playbackKey{}, state)
}
func CurrentPlayback(ctx context.Context) PlaybackState {
	s, _ := ctx.Value(playbackKey{}).(PlaybackState)
	return s
}

// Quasar stream identifiers use Yandex TGUID spelling (8-8-8-8).
func NewStreamID() string {
	h := strings.ReplaceAll(uuid.NewV4().String(), "-", "")
	return h[:8] + "-" + h[8:16] + "-" + h[16:24] + "-" + h[24:]
}

type playerKey struct{}

func HasPlayer(ctx context.Context) bool {
	player, ok := ctx.Value(playerKey{}).(func(context.Context, Request) error)
	return ok && player != nil
}

func WithPlayer(ctx context.Context, player func(context.Context, Request) error) context.Context {
	return context.WithValue(ctx, playerKey{}, player)
}

// playHook lets other packages react to playback without being imported from
// this leaf package. The bridge registers its external media hook in init.
var playHook struct {
	mu sync.Mutex
	fn func(context.Context, Request)
}

// RegisterPlayHook installs a callback that runs after a successful playback
// of an HTTP URL or a stop/pause command.
func RegisterPlayHook(fn func(context.Context, Request)) {
	playHook.mu.Lock()
	playHook.fn = fn
	playHook.mu.Unlock()
}

func currentPlayHook() func(context.Context, Request) {
	playHook.mu.Lock()
	defer playHook.mu.Unlock()
	return playHook.fn
}

func Play(ctx context.Context, request Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	player, ok := ctx.Value(playerKey{}).(func(context.Context, Request) error)
	if !ok || player == nil {
		return errors.New("play_sound requires a current speaker request")
	}
	if err := player(ctx, request); err != nil {
		return err
	}
	if request.URL != "" || request.Command == "stop" || request.Command == "pause" {
		if hook := currentPlayHook(); hook != nil {
			hook(ctx, request)
		}
	}
	return nil
}
