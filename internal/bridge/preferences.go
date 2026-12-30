package bridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/skrashevich/quasar-bridge/internal/reply"
)

// A separate, closed set of per-station choices. Never expose the general
// configuration editor, prompts, arbitrary rules or service endpoints here.
type VoicePreferences struct {
	Routing  string `json:"routing"`
	Detail   string `json:"detail"`
	Listen   string `json:"listen"`
	Revision string `json:"revision"`
}

func (v VoicePreferences) valid() bool {
	raw, err := hex.DecodeString(v.Revision)
	return err == nil && len(raw) == 16 && hex.EncodeToString(raw) == v.Revision &&
		(v.Routing == "auto" || v.Routing == "llm" || v.Routing == "yandex") &&
		(v.Detail == "short" || v.Detail == "normal" || v.Detail == "full") &&
		(v.Listen == "true" || v.Listen == "false")
}

type Preferences struct {
	write   sync.Mutex
	mu      sync.RWMutex
	current VoicePreferences
	path    string
	audio   *stationAudio
}

func revisionID() string { var b [16]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }
func OpenPreferences(dir string, listen bool, model string) (*Preferences, error) {
	p := &Preferences{path: filepath.Join(dir, "preferences.json"), audio: newStationAudio(model)}
	v := VoicePreferences{Routing: "auto", Detail: "normal", Listen: strconv.FormatBool(listen), Revision: revisionID()}
	info, err := os.Lstat(p.path)
	if err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 1024 {
			return nil, errors.New("invalid preference file")
		}
		raw, err := os.ReadFile(p.path)
		v = VoicePreferences{}
		if err != nil || json.Unmarshal(raw, &v, json.RejectUnknownMembers(true)) != nil || !v.valid() {
			return nil, errors.New("invalid preferences")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	p.current = v
	return p, nil
}

type prefKey struct{}

func (p *Preferences) currentFor(ctx context.Context) VoicePreferences {
	if v, ok := ctx.Value(prefKey{}).(VoicePreferences); ok {
		return v
	}
	if p == nil {
		return VoicePreferences{}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.current
}
func (p *Preferences) bind(ctx context.Context) context.Context {
	if p == nil {
		return ctx
	}
	v := p.currentFor(ctx)
	if v.Listen == "false" {
		reply.SuppressListening(ctx)
	}
	return context.WithValue(ctx, prefKey{}, v)
}

func (p *Preferences) save(v VoicePreferences) (VoicePreferences, int) {
	if !v.valid() {
		return VoicePreferences{}, 400
	}
	// Serialize writers, keeping flash I/O off the voice request's read lock.
	p.write.Lock()
	defer p.write.Unlock()
	if p.current.Revision != v.Revision {
		return VoicePreferences{}, 409
	}
	if p.current == v {
		return v, 200
	}
	v.Revision = revisionID()
	data, err := json.Marshal(v)
	if err != nil {
		return VoicePreferences{}, 500
	}
	f, err := os.CreateTemp(filepath.Dir(p.path), ".preferences-*")
	if err != nil {
		return VoicePreferences{}, 503
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err != nil || closeErr != nil || os.Rename(f.Name(), p.path) != nil {
		return VoicePreferences{}, 503
	}
	p.mu.Lock()
	p.current = v
	p.mu.Unlock()
	// Rename succeeded. A retry must use the new revision even on a sync error.
	dir, err := os.Open(filepath.Dir(p.path))
	if err != nil {
		return VoicePreferences{}, 503
	}
	defer dir.Close()
	if dir.Sync() != nil {
		return VoicePreferences{}, 503
	}
	return v, 200
}
func (p *Preferences) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	var fields map[string]string
	if err != nil || json.Unmarshal(b, &fields) != nil {
		w.WriteHeader(400)
		return
	}
	var out any
	code := 400
	switch fields["action"] {
	case "preferences":
		if len(fields) == 1 {
			out, code = p.currentFor(r.Context()), 200
		}
	case "set_preferences":
		if len(fields) == 5 {
			out, code = p.save(VoicePreferences{fields["routing"], fields["detail"], fields["listen"], fields["revision"]})
		}
	case "audio_status", "set_volume", "set_output":
		out, code = p.audio.handle(r.Context(), fields)
	}
	if code != 200 {
		w.WriteHeader(code)
		return
	}
	raw, err := json.Marshal(out)
	if err != nil {
		w.WriteHeader(500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}
