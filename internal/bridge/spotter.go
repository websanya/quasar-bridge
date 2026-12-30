package bridge

import (
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"sync"

	"github.com/coder/websocket"
)

// The device closes the auxiliary Log.Spotter socket without a close frame.
// Recognize only the fully acknowledged exchange. Voice sockets, unknown
// frames and incomplete exchanges keep their original warning.
type spotterTrace struct {
	mu      sync.Mutex
	other   bool
	syncID  string
	synced  bool
	pending string // validated reference awaiting a successful downstream write
	events  map[string]bool
	stream  uint32
	chunks  int
	streams map[uint32]bool
	aapi    map[int64]*spotterStream
}

type spotterEnvelope struct {
	Header struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		ID        string `json:"messageId"`
		Ref       string `json:"refMessageId"`
		Stream    uint32 `json:"streamId"`
	} `json:"header"`
}

func (s *spotterTrace) observe(direction string, kind websocket.MessageType, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.other {
		return
	}
	s.other = !s.accept(direction, kind, data)
}

func (s *spotterTrace) accept(direction string, kind websocket.MessageType, data []byte) bool {
	if len(data) > 64<<10 {
		return false
	}
	if s.aapi != nil || (s.syncID == "" && kind == websocket.MessageBinary) {
		return kind == websocket.MessageBinary && s.acceptBinary(direction, data)
	}
	client := direction == "client"
	if kind == websocket.MessageBinary {
		// The first packet of each Log.Spotter stream can be larger (845 bytes
		// observed). Limits include the four-byte big-endian stream id.
		limit := 512
		if s.chunks == 0 {
			limit = 1024
		}
		if !client || s.stream == 0 || s.chunks >= 256 || len(data) <= 4 || len(data) > limit || binary.BigEndian.Uint32(data) != s.stream {
			return false
		}
		s.chunks++
		return true
	}
	var f struct {
		Event     *spotterEnvelope `json:"event"`
		Directive *spotterEnvelope `json:"directive"`
		Control   *struct {
			StreamID uint32 `json:"streamId"`
			Action   *int   `json:"action"`
			Reason   *int   `json:"reason"`
		} `json:"streamcontrol"`
	}
	if json.Unmarshal(data, &f) != nil {
		return false
	}
	if f.Control != nil {
		c := f.Control
		if !client || f.Event != nil || f.Directive != nil || s.chunks == 0 || c.StreamID != s.stream || c.Action == nil || *c.Action != 0 || c.Reason == nil || *c.Reason != 0 {
			return false
		}
		s.stream, s.chunks = 0, 0
		return true
	}
	if client && f.Event != nil && f.Directive == nil {
		h := f.Event.Header
		if h.ID == "" || len(h.ID) > 128 {
			return false
		}
		if h.Namespace == "System" && h.Name == "SynchronizeState" && s.syncID == "" {
			s.syncID = h.ID
			s.events = make(map[string]bool)
			s.streams = make(map[uint32]bool)
			return true
		}
		_, seen := s.events[h.ID]
		if h.Namespace == "Log" && h.Name == "Spotter" && s.syncID != "" && h.ID != s.syncID && !seen && len(s.events) < 2 {
			if s.stream != 0 || h.Stream == 0 || s.streams[h.Stream] {
				return false
			}
			s.stream = h.Stream
			s.streams[h.Stream] = true
			s.events[h.ID] = false
			return true
		}
	} else if !client && f.Directive != nil && f.Event == nil {
		h := f.Directive.Header
		switch {
		case h.Namespace == "System" && h.Name == "SynchronizeStateResponse":
			return s.credit(direction, h.Ref, true)
		case h.Namespace == "Log" && h.Name == "Ack":
			return s.credit(direction, h.Ref, false)
		}
	}
	return false
}

// A server read alone does not establish that the station got the reply.
func (s *spotterTrace) credit(direction, ref string, isSync bool) bool {
	if isSync {
		if s.synced || ref == "" || ref != s.syncID {
			return false
		}
	} else if acked, known := s.events[ref]; !known || acked {
		return false
	}
	if direction == "upstream" {
		if s.pending != "" {
			return false
		}
		s.pending = ref
		return true
	}
	if direction != "server" || s.pending != ref {
		return false
	}
	s.pending = ""
	if isSync {
		s.synced = true
	} else {
		s.events[ref] = true
	}
	return true
}

func (s *spotterTrace) complete(direction string, err error) bool {
	if direction != "client" || !(errors.Is(err, io.EOF) || websocket.CloseStatus(err) == websocket.StatusNormalClosure) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.other || s.pending != "" || s.stream != 0 || !s.synced || len(s.events) != 2 {
		return false
	}
	for _, ack := range s.events {
		if !ack {
			return false
		}
	}
	return true
}
