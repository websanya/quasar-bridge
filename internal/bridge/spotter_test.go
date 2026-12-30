package bridge

import (
	"encoding/binary"
	"fmt"
	"io"
	"testing"

	"github.com/coder/websocket"
)

func deliverSpotter(s *spotterTrace, data []byte) {
	s.observe("upstream", websocket.MessageText, data)
	s.observe("server", websocket.MessageText, data)
}

func TestSpotterBadTail(t *testing.T) {
	for _, bad := range []struct {
		kind websocket.MessageType
		data []byte
	}{
		{websocket.MessageBinary, []byte{0, 0, 0, 1, 1}},
		{websocket.MessageText, []byte(`{"streamcontrol":{"streamId":1,"action":0}}`)},
		{websocket.MessageText, []byte(`{"streamcontrol":{"streamId":3,"action":0}}`)},
		{websocket.MessageText, []byte(`{"streamcontrol":{"streamId":3,"action":2}}`)},
	} {
		s := spotterTrace{syncID: "s", stream: 3, chunks: 1}
		s.observe("client", bad.kind, bad.data)
		if !s.other {
			t.Fatal("accepted malformed tail")
		}
	}
}

func TestSpotterCloseNeedsConfirmedExchange(t *testing.T) {
	const syncReq = `{"event":{"header":{"namespace":"System","name":"SynchronizeState","messageId":"s"}}}`
	const syncAck = `{"directive":{"header":{"namespace":"System","name":"SynchronizeStateResponse","refMessageId":"s"}}}`
	const event = `{"event":{"header":{"namespace":"Log","name":"Spotter","messageId":"a","streamId":1}}}`
	const ack = `{"directive":{"header":{"namespace":"Log","name":"Ack","refMessageId":"a"}}}`
	for _, tc := range []struct {
		extra string
		ok    bool
	}{
		{"", true}, {event, false}, {syncReq, false}, {`{"event":{"header":{"name":"VoiceInput"}}}`, false},
		{`{"event":{"header":{"name":"Spotter","namespace":"Log","messageId":"b"}}}`, false},
		{`{"event":{"header":{"name":"Other"}}}`, false},
	} {
		var s spotterTrace
		s.observe("client", websocket.MessageText, []byte(syncReq))
		s.observe("client", websocket.MessageText, []byte(event))
		s.observe("client", websocket.MessageBinary, spotterChunk(1, 845))
		for range 100 {
			s.observe("client", websocket.MessageBinary, spotterChunk(1, 79))
		}
		s.observe("client", websocket.MessageText, []byte(`{"streamcontrol":{"streamId":1,"action":0,"reason":0}}`))
		deliverSpotter(&s, []byte(syncAck))
		if s.complete("client", io.EOF) {
			t.Fatal("missing Ack")
		}
		if tc.extra != "" {
			s.observe("client", websocket.MessageText, []byte(tc.extra))
		}
		deliverSpotter(&s, []byte(ack))
		if s.complete("client", io.EOF) {
			t.Fatal("closed after first Ack")
		}
		s.observe("client", websocket.MessageText, []byte(`{"event":{"header":{"namespace":"Log","name":"Spotter","messageId":"b","streamId":3}}}`))
		s.observe("client", websocket.MessageBinary, spotterChunk(3, 845))
		for range 100 {
			s.observe("client", websocket.MessageBinary, spotterChunk(3, 81))
		}
		s.observe("client", websocket.MessageText, []byte(`{"streamcontrol":{"streamId":3,"action":0,"reason":0}}`))
		if s.complete("client", io.EOF) {
			t.Fatal("missing second Ack")
		}
		deliverSpotter(&s, []byte(`{"directive":{"header":{"namespace":"Log","name":"Ack","refMessageId":"b"}}}`))
		if s.complete("client", fmt.Errorf("wrapped: %w", io.EOF)) != tc.ok || s.complete("server", io.EOF) || s.complete("client", io.ErrUnexpectedEOF) {
			t.Fatalf("incorrect EOF classification %q", tc.extra)
		}
		if s.complete("client", websocket.CloseError{Code: websocket.StatusNormalClosure}) != tc.ok || s.complete("client", websocket.CloseError{Code: websocket.StatusInternalError}) {
			t.Fatal("wrong close status")
		}
		s.observe("upstream", websocket.MessageText, []byte(ack))
		if s.complete("client", io.EOF) {
			t.Fatal("duplicate upstream Ack")
		}
	}
}

func TestSpotterBurstLimit(t *testing.T) {
	s := spotterTrace{syncID: "s", stream: 1}
	for range 257 {
		s.observe("client", websocket.MessageBinary, []byte{0, 0, 0, 1, 1})
	}
	if !s.other {
		t.Fatal("unbounded burst")
	}
}

func spotterChunk(id uint32, size int) []byte {
	p := make([]byte, size)
	binary.BigEndian.PutUint32(p, id)
	return p
}

func TestSpotterFrameLimits(t *testing.T) {
	for _, tt := range []struct {
		name   string
		chunks int
		id     uint32
		bytes  int
		want   bool
	}{
		{"empty payload", 0, 1, 4, false},
		{"small first", 0, 1, 5, true},
		{"first limit", 0, 1, 1024, true},
		{"first too large", 0, 1, 1025, false},
		{"wrong stream", 0, 3, 845, false},
		{"second limit", 1, 1, 512, true},
		{"second too large", 1, 1, 513, false},
		{"repeated header", 1, 1, 845, false},
		{"last chunk", 255, 1, 80, true},
		{"extra chunk", 256, 1, 80, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := spotterTrace{syncID: "s", stream: 1, chunks: tt.chunks}
			s.observe("client", websocket.MessageBinary, spotterChunk(tt.id, tt.bytes))
			if s.other == tt.want {
				t.Fatalf("accepted=%v, want %v", !s.other, tt.want)
			}
		})
	}
}

func TestSpotterUpstreamRequiresDelivery(t *testing.T) {
	const ack = `{"directive":{"header":{"namespace":"Log","name":"Ack","refMessageId":"b"}}}`
	for _, tt := range []struct {
		name, extra string
		want        bool
	}{
		{"delivered", "", true},
		{"dropped directive", `{"directive":{"header":{"namespace":"Speech","name":"Speak"}}}`, false},
		{"duplicate read", ack, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := spotterTrace{syncID: "s", synced: true, events: map[string]bool{"a": true, "b": false}}
			s.observe("upstream", websocket.MessageText, []byte(ack))
			if s.complete("client", io.EOF) {
				t.Fatal("credited before write")
			}
			s.observe("server", websocket.MessageText, []byte(ack))
			if tt.extra != "" {
				s.observe("upstream", websocket.MessageText, []byte(tt.extra))
			}
			if s.complete("client", io.EOF) != tt.want {
				t.Fatal("wrong outcome")
			}
		})
	}
}
