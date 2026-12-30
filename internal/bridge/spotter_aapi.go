package bridge

import (
	"encoding/binary"

	"github.com/skrashevich/quasar-bridge/internal/wire"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
)

// AAPI uses two overlapping streams. Keep only the counters and message
// references, never the chunk payloads. A successful close seals a stream.
type spotterStream struct {
	id     string
	chunks int
	closed bool
}

func (s *spotterTrace) acceptBinary(direction string, data []byte) bool {
	if direction == "client" && len(data) > 4 && data[0] == 0 {
		id := int64(binary.BigEndian.Uint32(data))
		st := s.aapi[id]
		if st == nil || st.closed || st.chunks >= 512 || len(data) > 4+1024 {
			return false
		}
		st.chunks++
		return true
	}
	d := wire.ClientToServer
	if direction != "client" {
		d = wire.ServerToClient
	}
	f := wire.Decode(data, d)
	if f.VinsJSON || f.Legacy != nil || string(f.Prefix) != "AAPI" {
		return false
	}
	if direction != "client" {
		e := f.Server.GetEvent()
		ref := e.GetHeader().GetRefMessageId()
		switch {
		case e.GetSynchronizeStateResponse() != nil:
			return s.credit(direction, ref, true)
		case e.GetLogAck() != nil:
			for _, st := range s.aapi {
				if st.closed && st.id == ref {
					return s.credit(direction, ref, false)
				}
			}
		}
		return false
	}
	if c := f.Client.GetStreamControl(); c != nil {
		st := s.aapi[c.GetStreamId()]
		if st == nil || st.closed || st.chunks == 0 || c.GetClose() == nil || c.GetClose().GetReason() != stream.TStreamControl_TActionClose_OK {
			return false
		}
		st.closed = true
		return true
	}
	e := f.Client.GetEvent()
	h := e.GetHeader()
	id := h.GetMessageId()
	if id == "" || len(id) > 128 {
		return false
	}
	if e.GetSynchronizeStateRequest() != nil && s.syncID == "" && h.GetStreamId() == 0 {
		s.syncID = id
		s.events = make(map[string]bool)
		s.aapi = make(map[int64]*spotterStream)
		return true
	}
	n := h.GetStreamId()
	_, seen := s.events[id]
	if s.aapi == nil || e.GetLogSpotter() == nil || id == s.syncID || seen || len(s.aapi) >= 2 || (n != 1 && n != 3) || s.aapi[n] != nil {
		return false
	}
	s.aapi[n] = &spotterStream{id: id}
	s.events[id] = false
	return true
}
