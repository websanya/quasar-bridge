package llm

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestQuickWebFallbackAndTiming(t *testing.T) {
	for _, tc := range []struct {
		status, attempts  int
		cancel, proof, ok bool
	}{
		{200, 1, false, true, true}, {400, 2, false, true, true}, {400, 2, false, false, false},
		{400, 1, true, false, false}, {429, 1, false, false, false}, {500, 1, false, false, false},
	} {
		parent, cancel := context.WithCancel(t.Context())
		ctx, turn := PublicWeb(parent, true, true)
		n := 0
		c := chatGPTFixtureClient(t, nil)
		c.HTTP.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
			n++
			var body struct {
				Choice string `json:"tool_choice"`
				Tools  []struct {
					Context string `json:"search_context_size"`
					Type    string `json:"type"`
					Live    bool   `json:"external_web_access"`
				} `json:"tools"`
			}
			want := "low"
			if n > 1 {
				want = ""
			}
			if err := json.UnmarshalRead(r.Body, &body); err != nil || body.Choice != "required" || len(body.Tools) != 1 || body.Tools[0].Type != "web_search" || !body.Tools[0].Live || body.Tools[0].Context != want {
				t.Fatal("incorrect search request")
			}
			code := tc.status
			if n > 1 {
				code = 200
			}
			item := ""
			if tc.proof {
				item = `{"type":"web_search_call","status":"completed"},`
			}
			stream := "data: {\"type\":\"response.web_search_call.in_progress\"}\n\ndata: {\"type\":\"response.web_search_call.completed\"}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"abc\"}\n\n" + completedEvent(`{"status":"completed","output":[`+item+`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}`)
			if tc.cancel {
				cancel()
			}
			return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(stream))}, nil
		})
		answer, err := c.Complete(ctx, []Message{{Role: "user", Content: "public"}}, false)
		cancel()
		if (err == nil) != tc.ok || n != tc.attempts || turn.Completed() != tc.ok || turn.fallback != (n > 1) || (!tc.ok && answer != "") {
			t.Fatalf("%+v n=%d err=%v", tc, n, err)
		}
		if tc.ok && (turn.firstSearch.IsZero() || turn.lastSearch.Before(turn.firstSearch) || turn.firstText.Before(turn.lastSearch)) {
			t.Fatal("missing timing")
		}
	}
	_, auto := PublicWeb(t.Context(), false, true)
	if auto.quick {
		t.Fatal("unexpected low context for auto search")
	}
}

func TestPublicWebResponses(t *testing.T) {
	for _, tc := range []struct {
		choice, status string
		ok             bool
	}{
		{"required", "completed", true}, {"required", "", false}, {"required", "searching", false},
		{"required", "failed", false}, {"auto", "", true}, {"auto", "completed", true}, {"auto", "failed", false},
	} {
		t.Run(tc.choice+"_"+tc.status, func(t *testing.T) {
			c := chatGPTFixtureClient(t, func(r *http.Request) string {
				var body struct {
					Tools []struct {
						Type string `json:"type"`
						Live bool   `json:"external_web_access"`
					} `json:"tools"`
					Choice string `json:"tool_choice"`
				}
				if err := json.UnmarshalRead(r.Body, &body); err != nil || len(body.Tools) != 1 || body.Tools[0].Type != "web_search" || !body.Tools[0].Live || body.Choice != tc.choice {
					t.Fatalf("unexpected tools: %+v %v", body, err)
				}
				out := ""
				if tc.status != "" {
					out = `{"type":"web_search_call","status":"` + tc.status + `"},`
				}
				return completedEvent(`{"status":"completed","output":[` + out + `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Ответ."}]}]}`)
			})
			ctx, turn := PublicWeb(t.Context(), tc.choice == "required", false)
			answer, err := c.Complete(ctx, []Message{{Role: "user", Content: "public"}}, false)
			if tc.ok && (err != nil || answer != "Ответ.") || !tc.ok && (!errors.Is(err, ErrWebNotVerified) || answer != "") {
				t.Fatalf("answer=%q err=%v", answer, err)
			}
			if turn.Completed() != (tc.status == "completed") {
				t.Fatal("wrong search state")
			}
			if len(c.HostedTools) != 0 {
				t.Fatal("web setting leaked to next turn")
			}
		})
	}
}

func TestSearchCannotBypassToolVeto(t *testing.T) {
	c := chatGPTFixtureClient(t, func(r *http.Request) string { t.Fatal("unexpected network"); return "" })
	ctx, _ := PublicWeb(t.Context(), true, true)
	for _, blocked := range []bool{false, true} {
		if _, err := c.Complete(WithoutHostedTools(ctx), nil, blocked); !errors.Is(err, ErrWebNotVerified) {
			t.Fatalf("veto missing %v", err)
		}
	}
	if _, err := c.Complete(ctx, nil, true); !errors.Is(err, ErrWebNotVerified) {
		t.Fatal(err)
	}
	if _, err := c.Chat(ctx, nil, []Tool{{Type: "function"}}); !errors.Is(err, ErrWebNotVerified) {
		t.Fatal(err)
	}
}
