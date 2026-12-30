package bridge

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// A proxy that decodes and reserializes unknown frames would corrupt future
// protocol fields or opaque audio. Exercise the real WebSocket path instead.
func TestProxyPreservesUnknownPayloadAndAuthentication(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" || r.URL.RawQuery != "feature=protobuf" {
			http.Error(w, "lost request context", http.StatusUnauthorized)
			return
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			kind, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if err := c.Write(r.Context(), kind, data); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	p := &Proxy{Upstream: "ws" + strings.TrimPrefix(upstream.URL, "http") + "/uni.ws"}
	server := httptest.NewServer(p)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/uni.ws?feature=protobuf", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer fixture-token"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	for _, data := range [][]byte{{0, 255, 1, 2, 128, 254}, []byte(`{"header":{"future":true},"payload":{"token":"not-for-logs"}}`)} {
		if err := c.Write(ctx, websocket.MessageBinary, data); err != nil {
			t.Fatal(err)
		}
		kind, got, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if kind != websocket.MessageBinary || !bytes.Equal(got, data) {
			t.Fatalf("payload changed: kind=%v bytes=%x", kind, got)
		}
	}
}

func TestProxyRejectsUnavailableUpstreamBeforeUpgrade(t *testing.T) {
	p := &Proxy{Upstream: "ws://127.0.0.1:1/uni.ws"}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/uni.ws", nil))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", w.Code)
	}
}

// Replay the two sampled Log.Spotter streams with synthetic bytes. The device
// may close immediately after its second Ack, with or without a close frame.
func TestProxySpotterClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		normal bool
		acks   int
		want   string
	}{
		{"EOF", false, 2, "spotter_channel_complete"},
		{"normal", true, 2, "spotter_channel_complete"},
		{"AAPI EOF", false, 2, "spotter_channel_complete"},
		{"AAPI incomplete", false, 1, "ws_read_closed"},
		{"missing ack", true, 1, "ws_read_closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })
			type frame struct {
				kind websocket.MessageType
				data []byte
			}
			text := func(body string) frame { return frame{websocket.MessageText, []byte(body)} }
			frames := []frame{text(`{"event":{"header":{"namespace":"System","name":"SynchronizeState","messageId":"s"}}}`)}
			replies := []frame{text(`{"directive":{"header":{"namespace":"System","name":"SynchronizeStateResponse","refMessageId":"s"}}}`)}
			for _, id := range []uint32{1, 3} {
				frames = append(frames, text(fmt.Sprintf(`{"event":{"header":{"namespace":"Log","name":"Spotter","messageId":"m%d","streamId":%d}}}`, id, id)))
				frames = append(frames, frame{websocket.MessageBinary, spotterChunk(id, 845)})
				for range 100 {
					frames = append(frames, frame{websocket.MessageBinary, spotterChunk(id, 81)})
				}
				frames = append(frames, text(fmt.Sprintf(`{"streamcontrol":{"streamId":%d,"action":0,"reason":0}}`, id)))
				replies = append(replies, text(fmt.Sprintf(`{"directive":{"header":{"namespace":"Log","name":"Ack","refMessageId":"m%d"}}}`, id)))
			}
			if strings.HasPrefix(tc.name, "AAPI") {
				requests, acks := aapiSpotterFrames(t)
				frames, replies = nil, nil
				for _, b := range requests {
					frames = append(frames, frame{websocket.MessageBinary, b})
				}
				for _, b := range acks {
					replies = append(replies, frame{websocket.MessageBinary, b})
				}
			}
			replies = replies[:1+tc.acks]
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer c.CloseNow()
				for _, f := range frames {
					kind, data, err := c.Read(ctx)
					if err != nil || kind != f.kind || !bytes.Equal(data, f.data) {
						return
					}
				}
				for _, f := range replies {
					if c.Write(ctx, f.kind, f.data) != nil {
						return
					}
				}
				_, _, _ = c.Read(ctx)
			}))
			defer up.Close()
			done := make(chan struct{})
			p := &Proxy{Upstream: "ws" + strings.TrimPrefix(up.URL, "http")}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				p.ServeHTTP(w, r)
			}))
			defer server.Close()
			c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseNow()
			for _, f := range frames {
				if err := c.Write(ctx, f.kind, f.data); err != nil {
					t.Fatal(err)
				}
			}
			for _, f := range replies {
				kind, data, err := c.Read(ctx)
				if err != nil || kind != f.kind || !bytes.Equal(data, f.data) {
					t.Fatal("missing or changed response", err)
				}
			}
			if tc.normal {
				_ = c.Close(websocket.StatusNormalClosure, "")
			} else {
				_ = c.CloseNow()
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("proxy did not stop")
			}
			got := logs.String()
			if strings.Count(got, tc.want) != 1 || strings.Count(got, "spotter_channel_complete")+strings.Count(got, "ws_read_closed") != 1 {
				t.Fatalf("want %s, got %s", tc.want, got)
			}
		})
	}
}
