package inbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

const maxItems = 32
const maxText = 650
const maxResult = 1500
const maxFile = 1 << 20

var (
	ErrFull    = errors.New("нет места для нового сообщения")
	ErrInvalid = errors.New("недопустимая команда")
	ErrStorage = errors.New("хранилище недоступно")
	idPattern  = regexp.MustCompile("^[a-f0-9]{32}$")
)

type Item struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Text    string `json:"text"`
	Result  string `json:"result,omitempty"`
	State   string `json:"state"`
	Created int64  `json:"created"`
	Read    bool   `json:"read"`
}
type Request struct {
	Action string `json:"action"`
	ID     string `json:"id,omitempty"`
	Text   string `json:"text,omitempty"`
}
type Snapshot struct {
	Items []Item `json:"items"`
}
type Box struct {
	mu      sync.Mutex
	pending atomic.Bool
	dir     string
	items   []Item
	search  func(context.Context, string) (string, error)
	blink   func(context.Context, bool)
	wake    chan struct{}
	ctx     context.Context
	stop    context.CancelFunc
	done    chan struct{}
	current string
	cancel  context.CancelFunc
}

func private(fi os.FileInfo, mode os.FileMode) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid() && fi.Mode() == mode
}
func Open(parent context.Context, dir string, search func(context.Context, string) (string, error), blink func(context.Context, bool)) (*Box, error) {
	if dir == "" || search == nil || parent.Err() != nil {
		return nil, ErrInvalid
	}
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, ErrStorage
	}
	fi, err := os.Lstat(dir)
	if err != nil || !private(fi, os.ModeDir|0700) {
		return nil, ErrStorage
	}
	b := &Box{dir: dir, search: search, blink: blink, wake: make(chan struct{}, 1), done: make(chan struct{})}
	if err = b.load(); err != nil {
		return nil, err
	}
	b.pending.Store(hasPending(b.items))
	b.ctx, b.stop = context.WithCancel(parent)
	go b.worker()
	return b, nil
}
func (b *Box) Close() { b.stop(); <-b.done }
func (b *Box) signal() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}
func hasUnread(items []Item) bool {
	for _, it := range items {
		if !it.Read && (it.State == "ready" || it.State == "failed") {
			return true
		}
	}
	return false
}
func hasPending(items []Item) bool {
	for _, it := range items {
		if !it.Read {
			return true
		}
	}
	return false
}
func (b *Box) Pending() bool { return b.pending.Load() }
func (b *Box) List() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshotLocked()
}
func (b *Box) snapshotLocked() Snapshot {
	out := make([]Item, len(b.items))
	for i, it := range b.items {
		out[len(out)-1-i] = it
	}
	return Snapshot{Items: out}
}
func ValidText(s string) bool {
	return utf8.ValidString(s) && strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= maxText && !strings.ContainsAny(s, "<>\x00")
}
func (b *Box) Do(ctx context.Context, r Request) (Snapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ctx.Err() != nil || b.ctx.Err() != nil {
		return Snapshot{}, context.Canceled
	}
	if r.Action == "list" {
		return b.snapshotLocked(), nil
	}
	if r.ID != "" && !idPattern.MatchString(r.ID) {
		return Snapshot{}, ErrInvalid
	}
	next := append([]Item{}, b.items...)
	i := -1
	for j, it := range next {
		if it.ID == r.ID {
			i = j
			break
		}
	}
	notify := false
	switch r.Action {
	case "notify", "search":
		r.Text = strings.TrimSpace(r.Text)
		if !ValidText(r.Text) {
			return Snapshot{}, ErrInvalid
		}
		if i >= 0 {
			if next[i].Text == r.Text && next[i].Kind == r.Action {
				return b.snapshotLocked(), nil
			}
			return Snapshot{}, ErrInvalid
		}
		if len(next) >= maxItems {
			for j, it := range next {
				if it.Read {
					next = append(next[:j], next[j+1:]...)
					break
				}
			}
			if len(next) >= maxItems {
				return Snapshot{}, ErrFull
			}
		}
		if r.ID == "" {
			var id [16]byte
			rand.Read(id[:])
			r.ID = hex.EncodeToString(id[:])
		}
		it := Item{ID: r.ID, Kind: r.Action, Text: r.Text, State: "ready", Created: time.Now().Unix()}
		if r.Action == "search" {
			it.State = "queued"
		} else {
			notify = true
		}
		next = append(next, it)
	case "cancel", "delete", "ack":
		if i < 0 {
			return Snapshot{}, ErrInvalid
		}
		it := &next[i]
		switch r.Action {
		case "cancel":
			if it.State != "queued" && it.State != "running" {
				return Snapshot{}, ErrInvalid
			}
			it.State = "canceled"
			it.Read = true
		case "ack":
			if it.State != "ready" && it.State != "failed" {
				return Snapshot{}, ErrInvalid
			}
			it.Read = true
		case "delete":
			next = append(next[:i], next[i+1:]...)
		}
	default:
		return Snapshot{}, ErrInvalid
	}
	clear := (r.Action == "ack" || r.Action == "delete") && hasUnread(b.items) && !hasUnread(next)
	if err := b.commit(next); err != nil {
		return Snapshot{}, err
	}
	if b.current == r.ID && (r.Action == "cancel" || r.Action == "delete") {
		b.cancel()
	}
	if r.Action == "search" {
		b.signal()
	}
	if (notify || clear) && b.blink != nil {
		b.blink(b.ctx, notify)
	}
	return b.snapshotLocked(), nil
}
func (b *Box) lookup(ctx context.Context, q string) (s string, err error) {
	defer func() {
		if recover() != nil {
			s, err = "", ErrInvalid
		}
	}()
	return b.search(ctx, q)
}
func (b *Box) worker() {
	defer close(b.done)
	for b.ctx.Err() == nil {
		b.mu.Lock()
		var job Item
		for i, it := range b.items {
			if it.State != "queued" {
				continue
			}
			next := append([]Item{}, b.items...)
			next[i].State = "running"
			if b.commit(next) == nil {
				job = it
			}
			break
		}
		if job.ID == "" {
			b.mu.Unlock()
			select {
			case <-b.ctx.Done():
				return
			case <-b.wake:
			case <-time.After(30 * time.Second):
			}
			continue
		}
		ctx, cancel := context.WithTimeout(b.ctx, 2*time.Minute)
		b.current, b.cancel = job.ID, cancel
		b.mu.Unlock()
		result, err := b.lookup(ctx, job.Text)
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		cancel()
		b.mu.Lock()
		b.current = ""
		b.cancel = nil
		b.mu.Unlock()
		for b.ctx.Err() == nil && !b.finish(job, result, err) {
			select {
			case <-b.ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}
}
func (b *Box) finish(job Item, result string, err error) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, it := range b.items {
		if it.ID != job.ID || it.State != "running" {
			continue
		}
		next := append([]Item{}, b.items...)
		v := &next[i]
		if err != nil || strings.TrimSpace(result) == "" {
			v.State = "failed"
		} else {
			v.State = "ready"
			v.Result = string([]rune(result)[:min(utf8.RuneCountInString(result), maxResult)])
		}
		if b.commit(next) != nil {
			return false
		}
		if b.blink != nil {
			b.blink(b.ctx, true)
		}
		break
	}
	return true
}
func (b *Box) load() error {
	path := filepath.Join(b.dir, "inbox.json")
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !private(fi, 0600) || fi.Size() > maxFile {
		return ErrStorage
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ErrStorage
	}
	var raw Snapshot
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&raw) != nil || dec.Decode(new(any)) != io.EOF || len(raw.Items) > maxItems || raw.Items == nil {
		return ErrStorage
	}
	seen := map[string]bool{}
	changed := false
	for i, it := range raw.Items {
		if !idPattern.MatchString(it.ID) || seen[it.ID] || !ValidText(it.Text) || utf8.RuneCountInString(it.Result) > maxResult || it.Created <= 0 {
			return ErrStorage
		}
		seen[it.ID] = true
		if it.Kind == "notify" && it.State == "ready" {
			continue
		}
		if it.Kind != "search" {
			return ErrStorage
		}
		switch it.State {
		case "running":
			raw.Items[i].State = "failed"
			changed = true
		case "queued", "failed", "canceled", "ready":
		default:
			return ErrStorage
		}
	}
	if changed {
		return b.commit(raw.Items)
	}
	b.items = raw.Items
	return nil
}
func (b *Box) commit(next []Item) error {
	data, err := json.Marshal(Snapshot{Items: next})
	if err != nil || len(data) > maxFile {
		return ErrStorage
	}
	tmp, err := os.CreateTemp(b.dir, ".inbox-*")
	if err != nil {
		return ErrStorage
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	if tmp.Close() != nil || err != nil || os.Rename(tmp.Name(), filepath.Join(b.dir, "inbox.json")) != nil {
		return ErrStorage
	}
	b.items = next
	b.pending.Store(hasPending(next))
	if dir, e := os.Open(b.dir); e == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
