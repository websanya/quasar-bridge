package assistant

import (
	"context"
	"errors"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/skrashevich/quasar-bridge/internal/llm"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSafeToolFailureStationControl(t *testing.T) {
	srv := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	srv.AddTool(&mcp.Tool{Name: "station_control", InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "missing field PRIVATE"}}, StructuredContent: map[string]any{"url": "PRIVATE"}}, nil
	})
	server := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true}))
	defer server.Close()
	cfg := DefaultConfig()
	cfg.Web, cfg.History, cfg.Time = false, false, false
	cfg.MCPServers = []MCPServerConfig{{Name: "station-companion", URL: server.URL, AllowedTools: []string{"station_control"}}}
	tools, closeTools := (&Tools{Config: cfg}).ForRequest(t.Context())
	defer closeTools()
	defs := tools.Definitions()
	if len(defs) != 1 || !strings.Contains(defs[0].Function.Description, "duration_secs") {
		t.Fatal("missing tool contract")
	}
	var call llm.ToolCall
	call.ID = "test"
	call.Function.Name = defs[0].Function.Name
	call.Function.Arguments = "{}"
	value, err := tools.Call(t.Context(), call.Function.Name, "{}")
	if value != nil || err == nil || err.Error() != "invalid_arguments" {
		t.Fatal("raw response retained")
	}
	msg, err := (&Agent{Tools: tools}).execute(t.Context(), call, new(bool), "model")
	if err != nil || msg.Content != `{"error":"invalid_arguments"}` {
		t.Fatal("unsafe tool response")
	}
}

func TestSafeToolFailure(t *testing.T) {
	for s, want := range map[string]string{"missing field PRIVATE": "invalid_arguments", "unknown variant PRIVATE": "invalid_arguments", "unknown station alias: PRIVATE": "unknown_station", "Колонка не подтвердила переключение ночника.": "device_unconfirmed", "Жду, пока освободится кольцо, чтобы включить ночник.": "ring_busy", "PRIVATE": "tool_rejected"} {
		err := &toolFailure{rejectedClass([]string{s}), errors.New(s)}
		if got := toolErrorClass(err); got != want {
			t.Error(got)
		}
	}
	for err, want := range map[error]string{context.Canceled: "canceled", context.DeadlineExceeded: "timeout", nil: "none", errors.New("PRIVATE"): "tool_failed"} {
		if toolErrorClass(err) != want {
			t.Fatal(want)
		}
	}
	var seen []string
	ctx := llm.WithVoice(t.Context(), &llm.VoiceTurn{RequestTag: "turn", ToolError: func(s string, d time.Duration) { seen = append(seen, s) }})
	llm.ReportToolResult(ctx, "none", time.Second)
	if llm.ReportToolResult(ctx, "timeout", time.Second) != "turn" || len(seen) != 1 || seen[0] != "timeout" {
		t.Fatal(seen)
	}
}
