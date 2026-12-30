package bridge

import (
	"io"
	"testing"

	"github.com/coder/websocket"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	logack "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/log_ack"
	logspotter "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/log_spotter"
	stream "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/stream_control"
	syncreq "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/synchronize_state_request"
	syncresp "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/synchronize_state_response"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	"google.golang.org/protobuf/proto"
)

func aapiSpotterFrames(t *testing.T) (frames, replies [][]byte) {
	t.Helper()
	pack := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return append([]byte("AAPI"), b...)
	}
	req := func(event *client.TClientMessage_TEvent) []byte {
		return pack(&client.TClientMessage{Message: &client.TClientMessage_Event{Event: event}})
	}
	resp := func(event *server.TServerMessage_TEvent) []byte {
		return pack(&server.TServerMessage{Message: &server.TServerMessage_Event{Event: event}})
	}
	event := func(id string, n int64) []byte {
		return req(&client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: id, StreamId: &n}, Event: &client.TClientMessage_TEvent_LogSpotter{LogSpotter: &logspotter.TLogSpotter{}}})
	}
	end := func(id string, n int64) []byte {
		return pack(&client.TClientMessage{Message: &client.TClientMessage_StreamControl{StreamControl: &stream.TStreamControl{StreamId: n, MessageId: id, Action: &stream.TStreamControl_Close{Close: &stream.TStreamControl_TActionClose{}}}}})
	}
	ack := func(id string) []byte {
		return resp(&server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "ack" + id, RefMessageId: id}, Event: &server.TServerMessage_TEvent_LogAck{LogAck: &logack.TLogAck{}}})
	}
	frames = append(frames, req(&client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: "sync"}, Event: &client.TClientMessage_TEvent_SynchronizeStateRequest{SynchronizeStateRequest: &syncreq.TSynchronizeStateRequest{}}}), event("a", 1))
	for range 312 {
		frames = append(frames, spotterChunk(1, 1028))
	}
	frames = append(frames, event("b", 3))
	for range 12 {
		frames = append(frames, spotterChunk(3, 1028), spotterChunk(1, 1028))
	}
	for range 286 {
		frames = append(frames, spotterChunk(3, 1028))
	}
	frames = append(frames, spotterChunk(3, 120), spotterChunk(1, 90), end("close3", 3), end("close1", 1))
	replies = append(replies, resp(&server.TServerMessage_TEvent{Header: &header.TEventHeader{MessageId: "response", RefMessageId: "sync"}, Event: &server.TServerMessage_TEvent_SynchronizeStateResponse{SynchronizeStateResponse: &syncresp.TSynchronizeStateResponse{}}}), ack("b"), ack("a"))
	return
}

func TestSpotterAAPI(t *testing.T) {
	frames, replies := aapiSpotterFrames(t)
	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{"overlap", true},
		{"missing end", false},
		{"duplicate end", false},
		{"data after end", false},
		{"mixed", false},
		{"unknown stream", false},
		{"underflow", false},
		{"oversize", false},
		{"unbounded", false},
		{"duplicate ack", false},
		{"missing ack", false},
		{"wrong reference", false},
		{"early ack", false},
		{"duplicate event", false},
		{"no sync reply", false},
		{"bad close", false},
		{"voice", false},
		{"no prefix", false},
		{"other prefix", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s spotterTrace
			send := func(p []byte) { s.observe("client", websocket.MessageBinary, p) }
			reply := func(p []byte) {
				s.observe("upstream", websocket.MessageBinary, p)
				s.observe("server", websocket.MessageBinary, p)
			}
			for i, f := range frames {
				if i == 0 && tc.name == "no prefix" {
					f = f[4:]
				}
				if i == 0 && tc.name == "other prefix" {
					f = append([]byte("PTBF"), f[4:]...)
				}
				if i == 3 {
					switch tc.name {
					case "mixed":
						s.observe("client", websocket.MessageText, []byte("{}"))
					case "unknown stream":
						send(spotterChunk(3, 1028))
					case "underflow":
						send(spotterChunk(1, 4))
					case "oversize":
						send(spotterChunk(1, 1029))
					case "unbounded":
						for range 512 {
							send(spotterChunk(1, 20))
						}
					case "early ack":
						reply(replies[2])
					case "duplicate event":
						send(frames[1])
					case "voice":
						send([]byte(`{"event":{"header":{"namespace":"Speech","name":"VoiceInput"}}}`))
					}
					if tc.name != "no sync reply" {
						reply(replies[0])
					}
				}
				if i == len(frames)-1 {
					switch tc.name {
					case "missing end":
						continue
					case "duplicate end":
						send(frames[i-1])
					case "data after end":
						send(spotterChunk(3, 12))
					case "bad close":
						var msg client.TClientMessage
						if err := proto.Unmarshal(f[4:], &msg); err != nil {
							t.Fatal(err)
						}
						msg.GetStreamControl().GetClose().Reason = 1
						f, _ = proto.Marshal(&msg)
						f = append([]byte("AAPI"), f...)
					}
				}
				send(f)
			}
			if tc.name == "wrong reference" {
				var msg server.TServerMessage
				if err := proto.Unmarshal(replies[1][4:], &msg); err != nil {
					t.Fatal(err)
				}
				msg.GetEvent().GetHeader().RefMessageId = "wrong"
				raw, _ := proto.Marshal(&msg)
				reply(append([]byte("AAPI"), raw...))
			}
			reply(replies[1])
			if tc.name == "duplicate ack" {
				reply(replies[1])
			}
			s.observe("upstream", websocket.MessageBinary, replies[2])
			if s.complete("client", io.EOF) {
				t.Fatal("unwritten ack")
			}
			if tc.name != "missing ack" {
				s.observe("server", websocket.MessageBinary, replies[2])
			}
			if s.complete("client", io.EOF) != tc.ok || s.complete("server", io.EOF) || s.complete("client", io.ErrUnexpectedEOF) {
				t.Fatal("wrong classification")
			}
		})
	}
}
