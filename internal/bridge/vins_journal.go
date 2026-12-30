package bridge

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"strings"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/journal"
)

const midiJournal = "/data/opt/quasar-bridge/private/conversations.jsonl"

// Some factory-7 deferred envelopes have no usable text in the JSON projection.
// Only recover a delivered Yandex turn on this device. Never copy a raw SDK line.
func (c *conversation) trackDeferred(id string, finished, empty bool) {
	c.mu.Lock()
	if target := c.aliases[id]; target != "" {
		id = target
	}
	t, ok := c.turns[id]
	if !ok || t.route != "yandex" || t.finished {
		c.mu.Unlock()
		return
	}
	t.finished = finished
	if t.recovery != nil && (finished || empty) {
		t.recovery.Stop()
		t.recovery = nil
	}
	if empty && !finished && c.writer.Config().Path == midiJournal {
		t.recovery = c.retryMidi(id, 250*time.Millisecond)
	}
	c.turns[id] = t
	c.mu.Unlock()
}

// Called with c.mu held. A newer partial supersedes even a running callback.
func (c *conversation) retryMidi(id string, delay time.Duration) *time.Timer {
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		c.mu.Lock()
		current := c.turns[id].recovery == timer
		c.mu.Unlock()
		cfg := c.writer.Config()
		if !current || !cfg.Enabled || cfg.Path != midiJournal {
			return
		}
		text := readMidiReply(id)
		c.mu.Lock()
		t := c.turns[id]
		if t.recovery != timer || t.route != "yandex" {
			c.mu.Unlock()
			return
		}
		t.recovery = nil
		if text != "" {
			t.finished = true
		} else if delay < 4*time.Second {
			t.recovery = c.retryMidi(id, 4*delay)
		}
		c.turns[id] = t
		c.mu.Unlock()
		if text != "" {
			c.emit(id, journal.Event{Event: "response", Kind: "DeferredAliceResponse", Text: text, Delivered: true})
		}
	})
	return timer
}

func readMidiReply(id string) string {
	const file = "/data/quasar/daemons_logs/maind.log"
	prev := midiTail(file + ".1")
	current := midiTail(file)
	return midiReply(io.MultiReader(bytes.NewReader(prev), bytes.NewReader(current)), id)
}

func midiTail(path string) []byte {
	const limit = 256 << 10
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil
	}
	off := max(opened.Size()-limit, 0)
	b, err := io.ReadAll(io.NewSectionReader(f, off, limit))
	if err != nil {
		return nil
	}
	if off > 0 {
		_, b, _ = bytes.Cut(b, []byte("\n"))
	}
	return b[:bytes.LastIndexByte(b, '\n')+1]
}

func midiReply(log io.Reader, id string) string {
	if id == "" {
		return ""
	}
	scan := bufio.NewScanner(log)
	scan.Buffer(make([]byte, 4096), 256<<10)
	var request string
	pending := 0
	for scan.Scan() {
		line := scan.Text()
		if _, pair, ok := strings.Cut(line, "] operator() Vins.VoiceInput, messageId="); ok {
			message, rid, found := strings.Cut(pair, ", requestId=")
			if request != "" && message != id {
				return ""
			}
			if found && message == id {
				request = rid
			}
			continue
		}
		if request == "" {
			continue
		}
		if _, rid, ok := strings.Cut(line, "] operator() Got DeferredAliceResponse on request: "); ok {
			if rid != request {
				return ""
			}
			pending++
			continue
		}
		if pending == 0 {
			continue
		}
		if _, body, ok := strings.Cut(line, "] Got AliceDefered Response message: Text="); ok {
			pending--
			if i := strings.LastIndex(body, ", IsLast=1, Cancel=0, ChangedCards: ["); i >= 0 && strings.HasSuffix(body, "]") {
				return body[:i]
			}
			if strings.Contains(body, ", Cancel=1,") {
				return ""
			}
		}
	}
	return ""
}
