package bridge

import (
	"bytes"
	"io"
	"os"
	"time"
)

// Only the latest firmware state matters. Never emit or persist any log text.
// Unknown states, stale transitions and unreadable files cannot enable listening.
func speakingState(data []byte, since, now time.Time) (speaking, found bool) {
	marker := []byte("onAliceStateChanged: ")
	at := bytes.LastIndex(data, marker)
	if at < 0 {
		return false, false
	}
	head := data[bytes.LastIndexByte(data[:at], '\n')+1 : at]
	pos := bytes.Index(head, []byte("] ["))
	if pos < 0 || !bytes.Contains(head, []byte("[alice_state_machine.cpp:")) {
		return false, true
	}
	head = head[pos+3:]
	end := bytes.IndexByte(head, ']')
	if end < 0 {
		return false, true
	}
	stamp, err := time.Parse("2006-01-02 15:04:05.000", string(head[:end]))
	state, _, complete := bytes.Cut(data[at+len(marker):], []byte("\n"))
	// Some firmware builds append a transcript. Only inspect the fixed state token.
	if bytes.HasPrefix(state, []byte("SPEAKING, recognizedPhrase='")) {
		state = []byte("SPEAKING")
	}
	return complete && err == nil && !since.IsZero() && !stamp.Before(since) && !stamp.After(now) &&
		bytes.Equal(bytes.TrimSpace(state), []byte("SPEAKING")), true
}

func midiSpeaking(since time.Time) bool {
	const log = "/data/quasar/daemons_logs/maind.log"
	for _, path := range []string{log, log + ".1"} {
		f, err := os.Open(path)
		if err != nil {
			return false
		}
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() {
			f.Close()
			return false
		}
		data := make([]byte, min(info.Size(), 128<<10))
		n, err := f.ReadAt(data, info.Size()-int64(len(data)))
		f.Close()
		if (err != nil && err != io.EOF) || n != len(data) {
			return false
		}
		if active, found := speakingState(data, since, time.Now()); found {
			return active
		}
		if info.Size() > int64(n) {
			return false
		}
	}
	return false
}
