package inbox

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"time"
)

var ifaceName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,15}$`)

type Config struct {
	Interface string `json:"interface"`
	Listen    string `json:"listen"`
	Peer      string `json:"peer"`
	Bearer    string `json:"bearer"`
}

func LoadConfig(path string) (Config, error) {
	var c Config
	fi, err := os.Lstat(path)
	if err != nil || !private(fi, 0600) || fi.Size() > 2048 {
		return Config{}, ErrStorage
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, ErrStorage
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
		return Config{}, ErrInvalid
	}
	addr, e := netip.ParseAddrPort(c.Listen)
	peer, p := netip.ParseAddr(c.Peer)
	if !ifaceName.MatchString(c.Interface) || e != nil || p != nil || !addr.Addr().Is4() || !addr.Addr().IsPrivate() || !peer.Is4() || !peer.IsPrivate() || peer == addr.Addr() || addr.Port() < 1024 || len(c.Bearer) < 40 || strings.ContainsAny(c.Bearer, " \t\r\n") {
		return Config{}, ErrInvalid
	}
	return c, nil
}
func (b *Box) Handler(cfg Config, version string, allow func(Request) bool, logs http.Handler, preferences ...http.Handler) http.Handler {
	sem := make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || host != cfg.Peer || len(cfg.Bearer) < 40 || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+cfg.Bearer)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.RequestURI() == "/v1/logs" && logs != nil {
			logs.ServeHTTP(w, r)
			return
		}
		isSettings := r.URL.RequestURI() == "/v1/preferences"
		if isSettings && (len(preferences) != 1 || preferences[0] == nil) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !isSettings && r.URL.RequestURI() != "/v1/inbox" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			w.WriteHeader(503)
			return
		}
		if isSettings {
			preferences[0].ServeHTTP(w, r)
			return
		}
		var in Request
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF || !allow(in) {
			w.WriteHeader(400)
			return
		}
		out, err := b.Do(r.Context(), in)
		if err != nil {
			switch {
			case errors.Is(err, ErrFull):
				w.WriteHeader(409)
			case errors.Is(err, ErrInvalid):
				w.WriteHeader(400)
			default:
				w.WriteHeader(503)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Snapshot
			Version string `json:"version"`
		}{out, version})
	})
}

// An unavailable tunnel must not keep the ordinary voice bridge from starting.
func Serve(ctx context.Context, cfg Config, h http.Handler) {
	for ctx.Err() == nil {
		srv := &http.Server{Addr: cfg.Listen, Handler: h, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096, ErrorLog: log.New(io.Discard, "", 0)}
		if ln, err := listen(ctx, cfg); err == nil {
			stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
			_ = srv.Serve(ln)
			stop()
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("inbox_listener_unavailable")
		select {
		case <-ctx.Done():
			return
		case <-time.After(15 * time.Second):
		}
	}
}
func Hint(ctx context.Context, pending bool) {
	d := net.Dialer{Timeout: 50 * time.Millisecond}
	conn, err := d.DialContext(ctx, "unixgram", "/run/station-hints/unread.sock")
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	signal := "clear"
	if pending {
		signal = "unread"
	}
	_, _ = conn.Write([]byte(signal))
}
