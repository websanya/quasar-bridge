package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/skrashevich/quasar-bridge/internal/sound"
)

func TestExternalMediaMatchesDryRunAndBearer(t *testing.T) {
	var gotAuth string
	var gotReq externalMediaRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(externalMediaResponse{Handled: gotReq.Text == "play jazz"})
	}))
	defer srv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "secret-tok")
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TRIGGERS", "jazz")
	markExternalMediaInactive(nil)

	if externalMediaMatches(context.Background(), "what is the weather") {
		t.Fatalf("expected trigger prefilter to skip unmatched query")
	}
	if !externalMediaMatches(context.Background(), "play jazz") {
		t.Fatalf("expected matching query to return handled=true")
	}
	if gotAuth != "Bearer secret-tok" {
		t.Fatalf("unexpected Authorization header: %q", gotAuth)
	}
	if !gotReq.DryRun {
		t.Fatalf("expected dry_run=true during match preflight")
	}
}

func TestHandleExternalMediaPlayAndStop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req externalMediaRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Text == "stop" {
			_ = json.NewEncoder(w).Encode(externalMediaResponse{
				Handled:           true,
				Active:            false,
				Stop:              true,
				SuppressListening: true,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(externalMediaResponse{
			Handled:           true,
			Active:            true,
			Speech:            "Playing Jazz.",
			Speak:             true,
			SuppressListening: true,
			Audio: &externalMediaAudio{
				URL:      "http://127.0.0.1:18102/live.mp3?from=1",
				Live:     true,
				Title:    "Jazz",
				StreamID: "tonearm-1",
			},
		})
	}))
	defer srv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")
	markExternalMediaInactive(nil)

	var played []sound.Request
	ctx := sound.WithPlayer(context.Background(), func(_ context.Context, req sound.Request) error {
		played = append(played, req)
		return nil
	})

	speech, err := handleExternalMedia(ctx, "play jazz")
	if err != nil {
		t.Fatalf("handleExternalMedia play error: %v", err)
	}
	if speech != "Playing Jazz." {
		t.Fatalf("unexpected speech: %q", speech)
	}
	if !externalMediaActive(ctx) {
		t.Fatalf("expected speaker to be marked active")
	}
	if len(played) != 1 || !played[0].Live || !played[0].Speak || played[0].Title != "Jazz" {
		t.Fatalf("unexpected sound request: %+v", played)
	}

	speech, err = handleExternalMedia(ctx, "stop")
	if err != nil {
		t.Fatalf("handleExternalMedia stop error: %v", err)
	}
	if speech != "" || externalMediaActive(ctx) {
		t.Fatalf("expected silent stop and inactive state, got speech=%q active=%v", speech, externalMediaActive(ctx))
	}
	if len(played) != 2 || played[1].Command != "stop" {
		t.Fatalf("expected stop command, got %+v", played)
	}
}
