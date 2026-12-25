package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/sound"
)

func resetExternalMediaState(t *testing.T) {
	t.Helper()
	extMediaMu.Lock()
	extMediaActiveAt = map[externalMediaActiveKey]time.Time{}
	extMediaMu.Unlock()
	extMediaPendingMu.Lock()
	extMediaPending = map[string]externalMediaPendingHit{}
	extMediaPendingMu.Unlock()
}

type recordedExternalMedia struct {
	mu    sync.Mutex
	auth  string
	last  externalMediaRequest
	count int
}

func (r *recordedExternalMedia) serve(responder func(externalMediaRequest) externalMediaResponse) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var payload externalMediaRequest
		_ = json.NewDecoder(req.Body).Decode(&payload)
		r.mu.Lock()
		r.auth = req.Header.Get("Authorization")
		r.last = payload
		r.count++
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(responder(payload))
	})
}

func (r *recordedExternalMedia) snapshot() (string, externalMediaRequest, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.auth, r.last, r.count
}

func TestExternalMediaMatchesDryRunAndBearer(t *testing.T) {
	resetExternalMediaState(t)
	rec := &recordedExternalMedia{}
	srv := httptest.NewServer(rec.serve(func(req externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: req.Text == "play jazz"}
	}))
	defer srv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "secret-tok")
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TRIGGERS", "jazz")

	if externalMediaMatches(context.Background(), "what is the weather") {
		t.Fatalf("expected trigger prefilter to skip unmatched query")
	}
	if !externalMediaMatches(context.Background(), "play jazz") {
		t.Fatalf("expected matching query to return handled=true")
	}
	auth, last, _ := rec.snapshot()
	if auth != "Bearer secret-tok" {
		t.Fatalf("unexpected Authorization header: %q", auth)
	}
	if !last.DryRun {
		t.Fatalf("expected dry_run=true during match preflight")
	}

	// Empty token must not produce an Authorization header.
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")
	if !externalMediaMatches(context.Background(), "play jazz") {
		t.Fatalf("expected matching query to return handled=true")
	}
	if auth, _, _ = rec.snapshot(); auth != "" {
		t.Fatalf("expected no Authorization header with empty token, got %q", auth)
	}
}

func TestHandleExternalMediaPlayAndStop(t *testing.T) {
	resetExternalMediaState(t)
	rec := &recordedExternalMedia{}
	srv := httptest.NewServer(rec.serve(func(req externalMediaRequest) externalMediaResponse {
		if req.Text == "stop" {
			return externalMediaResponse{
				Handled:           true,
				Active:            false,
				Stop:              true,
				SuppressListening: true,
			}
		}
		return externalMediaResponse{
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
		}
	}))
	defer srv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")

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

func TestExternalMediaEndpointChain(t *testing.T) {
	resetExternalMediaState(t)
	tonearm := &recordedExternalMedia{}
	companion := &recordedExternalMedia{}
	tonearmSrv := httptest.NewServer(tonearm.serve(func(req externalMediaRequest) externalMediaResponse {
		if strings.Contains(strings.ToLower(req.Text), "jazz") {
			return externalMediaResponse{Handled: true, Speech: "Tonearm jazz."}
		}
		return externalMediaResponse{}
	}))
	defer tonearmSrv.Close()
	companionSrv := httptest.NewServer(companion.serve(func(externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: true, Speech: "Companion."}
	}))
	defer companionSrv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_ENDPOINTS", `[
		{"url": "`+tonearmSrv.URL+`", "token": "tonearm-tok", "triggers": ["jazz"]},
		{"url": "`+companionSrv.URL+`", "token_env": "QUASAR_TEST_COMPANION_TOKEN"}
	]`)
	t.Setenv("QUASAR_TEST_COMPANION_TOKEN", "companion-tok")
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")

	ctx := context.Background()
	speaker := externalMediaSpeakerKey(ctx)

	if !externalMediaMatches(ctx, "play jazz") {
		t.Fatalf("expected tonearm to handle jazz query")
	}
	if _, _, count := tonearm.snapshot(); count != 1 {
		t.Fatalf("expected tonearm probed once, got %d", count)
	}
	if _, _, count := companion.snapshot(); count != 0 {
		t.Fatalf("expected companion skipped for jazz query, got %d probes", count)
	}

	if !externalMediaMatches(ctx, "play classical") {
		t.Fatalf("expected companion to handle unmatched query")
	}
	_, companionLast, companionCount := companion.snapshot()
	if companionCount != 1 {
		t.Fatalf("expected companion probed once, got %d", companionCount)
	}
	if !companionLast.DryRun {
		t.Fatalf("expected dry_run=true during match preflight")
	}
	if auth, _, _ := companion.snapshot(); auth != "Bearer companion-tok" {
		t.Fatalf("expected token from token_env, got %q", auth)
	}
	if auth, _, _ := tonearm.snapshot(); auth != "Bearer tonearm-tok" {
		t.Fatalf("expected endpoint token, got %q", auth)
	}

	// The pending hit routes the real call to the companion endpoint.
	var played []sound.Request
	playCtx := sound.WithPlayer(ctx, func(_ context.Context, req sound.Request) error {
		played = append(played, req)
		return nil
	})
	speech, err := handleExternalMedia(playCtx, "play classical")
	if err != nil {
		t.Fatalf("handleExternalMedia error: %v", err)
	}
	if speech != "Companion." {
		t.Fatalf("unexpected speech: %q", speech)
	}
	_, companionLast, companionCount = companion.snapshot()
	if companionCount != 2 || companionLast.DryRun {
		t.Fatalf("expected companion real call, got count=%d dryRun=%v", companionCount, companionLast.DryRun)
	}
	if _, _, tonearmCount := tonearm.snapshot(); tonearmCount != 1 {
		t.Fatalf("expected tonearm untouched by pending-routed call, got %d probes", tonearmCount)
	}
	if externalMediaActiveFor(speaker, 0) || externalMediaActiveFor(speaker, 1) {
		t.Fatalf("expected no active endpoints after non-active responses")
	}
	_ = played

	// A text mismatch falls back to a full chain walk.
	if _, err := handleExternalMedia(playCtx, "play something else"); err != nil {
		t.Fatalf("handleExternalMedia fallback error: %v", err)
	}
	if _, _, tonearmCount := tonearm.snapshot(); tonearmCount != 1 {
		t.Fatalf("expected tonearm skipped by trigger filter in fallback, got %d probes", tonearmCount)
	}
	if _, companionLast, companionCount := companion.snapshot(); companionCount != 3 || companionLast.DryRun {
		t.Fatalf("expected companion fallback real call, got count=%d dryRun=%v", companionCount, companionLast.DryRun)
	}
}

func TestExternalMediaURLsList(t *testing.T) {
	resetExternalMediaState(t)
	first := &recordedExternalMedia{}
	second := &recordedExternalMedia{}
	firstSrv := httptest.NewServer(first.serve(func(externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: true}
	}))
	defer firstSrv.Close()
	secondSrv := httptest.NewServer(second.serve(func(externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: true}
	}))
	defer secondSrv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URLS", firstSrv.URL+";"+secondSrv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "shared-tok")

	if !externalMediaMatches(context.Background(), "play anything") {
		t.Fatalf("expected chain to handle query")
	}
	if auth, _, _ := first.snapshot(); auth != "Bearer shared-tok" {
		t.Fatalf("expected shared token, got %q", auth)
	}
}

func TestExternalMediaActiveEndpointProbedFirst(t *testing.T) {
	resetExternalMediaState(t)
	first := &recordedExternalMedia{}
	second := &recordedExternalMedia{}
	firstSrv := httptest.NewServer(first.serve(func(externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: true}
	}))
	defer firstSrv.Close()
	secondSrv := httptest.NewServer(second.serve(func(externalMediaRequest) externalMediaResponse {
		return externalMediaResponse{Handled: true, Active: true}
	}))
	defer secondSrv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_ENDPOINTS", `[
		{"url": "`+firstSrv.URL+`"},
		{"url": "`+secondSrv.URL+`"}
	]`)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")

	ctx := context.Background()
	speaker := externalMediaSpeakerKey(ctx)
	setExternalMediaActiveFor(speaker, 1, true)

	if !externalMediaMatches(ctx, "play anything") {
		t.Fatalf("expected handled=true from active endpoint")
	}
	if _, _, count := first.snapshot(); count != 0 {
		t.Fatalf("expected active endpoint to be probed first, first endpoint got %d probes", count)
	}
	if _, last, count := second.snapshot(); count != 1 || !last.Active {
		t.Fatalf("expected active endpoint probed with active=true, got count=%d active=%v", count, last.Active)
	}
}

func TestExternalMediaActiveIsolation(t *testing.T) {
	resetExternalMediaState(t)
	ctx := context.Background()
	speaker := externalMediaSpeakerKey(ctx)

	setExternalMediaActiveFor(speaker, 0, true)
	if !externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected active for (%s, 0)", speaker)
	}
	if externalMediaActiveFor(speaker, 1) {
		t.Fatalf("expected active state isolated between endpoints")
	}
	if externalMediaActiveFor("other-room", 0) {
		t.Fatalf("expected active state isolated between speakers")
	}
	if !externalMediaActive(ctx) {
		t.Fatalf("expected speaker-wide active check to see (%s, 0)", speaker)
	}

	// Expired marks are treated as inactive.
	extMediaMu.Lock()
	extMediaActiveAt[externalMediaActiveKey{Speaker: speaker, Index: 0}] = time.Now().Add(-extMediaActiveTTL - time.Second)
	extMediaMu.Unlock()
	if externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected expired active mark to be dropped")
	}

	setExternalMediaActiveFor("other-room", 1, true)
	clearExternalMediaActiveFor("other-room")
	if externalMediaActiveFor("other-room", 1) {
		t.Fatalf("expected clear to drop endpoint state")
	}
}

func TestExternalMediaPlayHookActivation(t *testing.T) {
	resetExternalMediaState(t)
	firstSrv := httptest.NewServer(http.NotFoundHandler())
	defer firstSrv.Close()
	secondSrv := httptest.NewServer(http.NotFoundHandler())
	defer secondSrv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_ENDPOINTS", `[
		{"url": "`+firstSrv.URL+`"},
		{"url": "`+secondSrv.URL+`"}
	]`)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")

	ctx := context.Background()
	speaker := externalMediaSpeakerKey(ctx)
	playCtx := sound.WithPlayer(ctx, func(_ context.Context, _ sound.Request) error { return nil })

	if err := sound.Play(playCtx, sound.Request{URL: firstSrv.URL + "/stream.mp3"}); err != nil {
		t.Fatalf("sound.Play error: %v", err)
	}
	if !externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected same-origin playback to activate endpoint 0")
	}
	if externalMediaActiveFor(speaker, 1) {
		t.Fatalf("expected other endpoint untouched")
	}

	resetExternalMediaState(t)
	if err := sound.Play(playCtx, sound.Request{URL: "http://127.0.0.1:1/radio.mp3"}); err != nil {
		t.Fatalf("sound.Play error: %v", err)
	}
	if externalMediaActiveFor(speaker, 0) || externalMediaActiveFor(speaker, 1) {
		t.Fatalf("expected foreign origin playback to activate nothing")
	}

	// stop/pause clears active state, built-in sounds do not touch it.
	setExternalMediaActiveFor(speaker, 0, true)
	if err := sound.Play(playCtx, sound.Request{Command: "pause"}); err != nil {
		t.Fatalf("sound.Play error: %v", err)
	}
	if externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected pause command to clear active state")
	}
	setExternalMediaActiveFor(speaker, 1, true)
	if err := sound.Play(playCtx, sound.Request{Sound: "notification"}); err != nil {
		t.Fatalf("sound.Play error: %v", err)
	}
	if !externalMediaActiveFor(speaker, 1) {
		t.Fatalf("expected built-in sound playback to keep active state")
	}
}

func TestExternalMediaActiveResetAndStop(t *testing.T) {
	resetExternalMediaState(t)
	rec := &recordedExternalMedia{}
	srv := httptest.NewServer(rec.serve(func(req externalMediaRequest) externalMediaResponse {
		switch req.Text {
		case "drop session":
			return externalMediaResponse{Handled: true, Active: false}
		case "kill audio":
			return externalMediaResponse{Handled: true, Stop: true}
		default:
			return externalMediaResponse{Handled: true, Active: true, Audio: &externalMediaAudio{URL: "http://127.0.0.1:1/stream.mp3"}}
		}
	}))
	defer srv.Close()

	t.Setenv("QUASAR_EXTERNAL_MEDIA_URL", srv.URL)
	t.Setenv("QUASAR_EXTERNAL_MEDIA_TOKEN", "")

	var played []sound.Request
	ctx := sound.WithPlayer(context.Background(), func(_ context.Context, req sound.Request) error {
		played = append(played, req)
		return nil
	})
	speaker := externalMediaSpeakerKey(ctx)

	if _, err := handleExternalMedia(ctx, "play stream"); err != nil {
		t.Fatalf("handleExternalMedia error: %v", err)
	}
	if !externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected active after handled=true/active=true")
	}

	if _, err := handleExternalMedia(ctx, "drop session"); err != nil {
		t.Fatalf("handleExternalMedia error: %v", err)
	}
	if externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected active=false response to clear endpoint state")
	}

	if _, err := handleExternalMedia(ctx, "play stream"); err != nil {
		t.Fatalf("handleExternalMedia error: %v", err)
	}
	if !externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected active restored")
	}

	before := len(played)
	if _, err := handleExternalMedia(ctx, "kill audio"); err != nil {
		t.Fatalf("handleExternalMedia error: %v", err)
	}
	if len(played) != before+1 || played[before].Command != "stop" {
		t.Fatalf("expected audio stop command, got %+v", played[before:])
	}
	if externalMediaActiveFor(speaker, 0) {
		t.Fatalf("expected stop to clear active state")
	}
}
