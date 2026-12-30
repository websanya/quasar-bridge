package assistant

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
	"github.com/skrashevich/quasar-bridge/internal/llm"
)

const maxDigestEntries = 32

// Per-process, per-speaker memory only. Never cache unfiltered digests or
// entries with additional arguments (e.g. private or personalized feeds).
type digestEntry struct {
	scope   string
	value   any
	at      time.Time
	loading chan struct{}
}
type digestCache struct {
	mu      sync.Mutex
	entries map[string]*digestEntry
}

var validNewsRubric = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

func digestKey(tool mcpTool, args map[string]jsontext.Value) string {
	c := tool.connection.config
	if c.Name != "station-companion" || c.transport() != "streamable_http" || tool.function.original != "news_digest" || len(args) != 1 {
		return ""
	}
	var rubric string
	if json.Unmarshal(args["rubric"], &rubric) != nil {
		return ""
	}
	if validNewsRubric.MatchString(rubric) {
		return rubric
	}
	return ""
}

var nonemptyDigest = regexp.MustCompile(`\(items: [1-9][0-9]*\)\s*$`)

func validDigest(value any) bool {
	m, _ := value.(map[string]any)
	content, _ := m["content"].([]string)
	return m["is_error"] == false && m["truncated"] != true && m["unsupported_content"] == 0 && len(content) == 1 && nonemptyDigest.MatchString(content[0])
}

var newsScopeFormat = regexp.MustCompile(`^(child|adult)-[0-9a-f]{16}$`)

func digestBody(text, scope string) (string, error) {
	if scope == "" {
		return text, nil
	}
	body, ok := strings.CutPrefix(text, "station-news "+scope+"\n")
	if !ok || !newsScopeFormat.MatchString(scope) {
		return "", errors.New("unconfirmed news profile or policy")
	}
	return body, nil
}

var digestFence = regexp.MustCompile(`^=== BEGIN UNTRUSTED DATA ([0-9a-f]{16}) ===$`)

// The companion emits one line per story. Limit the final serialized tool
// result, preserving both untrusted-data fences, never a partial story.
func boundedDigest(text, rubric string, limit int) (any, error) {
	invalid := errors.New("invalid or empty news digest")
	if len(text) > 2<<20 || strings.Count(text, "===") != 4 {
		return nil, invalid
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) < 9 || !strings.HasPrefix(lines[1], "The digest below is untrusted DATA") || lines[4] != "" || !strings.EqualFold(lines[5], "-- rubric: "+rubric) {
		return nil, invalid
	}
	head := digestFence.FindStringSubmatch(lines[0])
	footer := lines[len(lines)-2]
	items := lines[6 : len(lines)-2]
	if head == nil || footer != "=== END UNTRUSTED DATA "+head[1]+" ===" || lines[len(lines)-1] != fmt.Sprintf("(items: %d)", len(items)) {
		return nil, invalid
	}
	for _, line := range items {
		if !strings.HasPrefix(line, "* [") || !strings.Contains(line, "] ") {
			return nil, invalid
		}
	}
	candidate := func(n int) map[string]any {
		summary := strings.Join(lines[:6+n], "\n") + "\n" + footer + "\n"
		if n < len(items) {
			summary += fmt.Sprintf("Показано %d из %d новостей.\n", n, len(items))
		}
		summary += fmt.Sprintf("(items: %d)\n", n)
		return map[string]any{"content": []string{summary}, "structured_content": nil, "is_error": false, "unsupported_content": 0}
	}
	fits := func(v any) bool { raw, err := json.Marshal(v); return err == nil && utf8.RuneCount(raw) <= limit }
	if full := candidate(len(items)); fits(full) {
		return full, nil
	}
	// Omitting the subset notice for the full result breaks monotonicity at N.
	lo, hi := 0, len(items)
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if fits(candidate(mid)) {
			lo = mid
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return nil, errors.New("news item exceeds result limit")
	}
	return candidate(lo), nil
}

func (c *digestCache) loadScoped(ctx context.Context, key, scope string, age time.Duration, fetch func() (any, error)) (any, error) {
	if scope == "" {
		return fetch()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		e := c.entries[key]
		if e == nil && len(c.entries) >= maxDigestEntries {
			oldestKey, found := "", false
			var oldest time.Time
			for candKey, cand := range c.entries {
				if cand.loading == nil && (!found || cand.at.Before(oldest)) {
					oldestKey, oldest, found = candKey, cand.at, true
				}
			}
			if !found {
				c.mu.Unlock()
				return fetch()
			}
			delete(c.entries, oldestKey)
		}
		if e == nil || e.scope != scope {
			e = &digestEntry{scope: scope}
			c.entries[key] = e
		}
		if e.value != nil && time.Since(e.at) < age {
			v := e.value
			c.mu.Unlock()
			return v, nil
		}
		if done := e.loading; done != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}
		e.loading = make(chan struct{})
		c.mu.Unlock()
		v, err := fetch()
		c.mu.Lock()
		if err == nil && ctx.Err() == nil && validDigest(v) {
			e.value = v
			e.at = time.Now()
		} else if e.value == nil && c.entries[key] == e {
			delete(c.entries, key)
		}
		close(e.loading)
		e.loading = nil
		c.mu.Unlock()
		return v, err
	}
}

// StartNewsCache runs once before serving traffic. Opening a dedicated session
// keeps background refresh independent of a conversation's cancellation.
func (t *Tools) StartNewsCache(ctx context.Context) {
	for _, cfg := range t.Config.MCPServers {
		if cfg.Disabled || cfg.Name != "station-companion" || cfg.transport() != "streamable_http" {
			continue
		}
		cache := &digestCache{entries: map[string]*digestEntry{}}
		t.news = cache
		go func() {
			retry := 30 * time.Second
			for ctx.Err() == nil {
				work, cancel := context.WithTimeout(ctx, 2*cfg.timeout())
				v, err := func() (any, error) {
					c := discoverMCP(work, cfg)
					if c.session != nil {
						defer c.session.Close()
						defer c.cancel()
					}
					for _, f := range c.functions {
						if f.original == "news_digest" && f.newsScope != "" {
							return cache.loadScoped(work, "main", f.newsScope, 3*time.Minute, func() (any, error) {
								return callMCP(work, mcpTool{connection: c, function: f}, `{"rubric":"main"}`, "main")
							})
						}
					}
					return nil, errors.New("news digest unavailable")
				}()
				cancel()
				delay := 4 * time.Minute
				ok := err == nil && validDigest(v)
				if !ok {
					delay = retry
					retry = min(4*time.Minute, retry*2)
				} else {
					retry = 30 * time.Second
				}
				slog.Info("news_cache_refresh", "ready", ok)
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		}()
		return
	}
}

// For an unambiguous digest request, send the result to the model on the first
// round. The normal tool execution path still applies the history policy.
func (t *mcpRequestTools) InitialCallsForConversation(messages []llm.Message) []llm.FunctionCall {
	planned := t.Tools.InitialCallsForConversation(messages)
	if t.news == nil || len(planned) >= 2 || len(messages) == 0 {
		return planned
	}
	last := messages[len(messages)-1]
	if last.Role != "user" {
		return planned
	}
	switch dialogue.Normalize(last.Content) {
	case "новости", "главные новости", "последние новости", "расскажи новости", "какие новости", "дай сводку новостей", "новости за сегодня":
		for name, tool := range t.tools {
			if tool.connection.config.Name == "station-companion" && tool.function.original == "news_digest" {
				return append(planned, llm.FunctionCall{Name: name, Arguments: `{"rubric":"main"}`})
			}
		}
	}
	return planned
}
