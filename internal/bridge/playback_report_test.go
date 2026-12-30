package bridge

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	source "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/data/event_source"
)

func statFrame(payload string) []byte {
	return []byte(`{"event":{"header":{"namespace":"Log","name":"RequestStat","messageId":"report"},"payload":` + payload + `}}`)
}

func TestRequestStatProjection(t *testing.T) {
	for body, want := range map[string]string{
		`{"refMessageId":"one","cancelled":false,"cancelledTts":false,"timestamps":{"onVinsResponseTime":"123"}}`: "unknown",
		`{"request_message_id":"one","timestamps":{"on_player_begin":44,"onPlayerEnd":"0"}}`:                      "started",
		`{"refMessageId":"one","timestamps":{"onSoundPlayerBeginTime":"2","onSoundPlayerEndTime":"15"}}`:          "ended",
		`{"refMessageId":"one","cancelledTts":true,"timestamps":{"onPlayerEnd":"15"}}`:                            "canceled",
		`{"refMessageId":"one","error":"private error"}`:                                                          "error",
		`{"refMessageId":"one","requestMessageId":"other"}`:                                                       "",
		`{"refMessageId":"one","refMessageId":"two"}`:                                                             "",
		`{"cancelled":true}`: "",
	} {
		raw := statFrame(body)
		f := wire.Decode(raw, wire.ClientToServer)
		b, err := f.Marshal()
		if err != nil || !bytes.Equal(b, raw) {
			t.Fatal("wire changed")
		}
		s := f.Client.GetEvent().GetRequestStat()
		if want == "" {
			if s != nil {
				t.Fatal("invalid id accepted")
			}
			continue
		}
		if s.GetRequestMessageId() != "one" || playbackReport(s).Playback != want || strings.Contains(s.GetError(), "private") {
			t.Fatal(want)
		}
	}
}

func TestRequestStatJournal(t *testing.T) {
	w := new(journal.Writer)
	defer w.Close()
	cfg := journal.DefaultConfig()
	cfg.Enabled = true
	cfg.Path = filepath.Join(t.TempDir(), "history")
	if err := w.Configure(cfg); err != nil {
		t.Fatal(err)
	}
	c := newConversation(w)
	input := func(id, rid, prev string, kind source.TEventSource_EEvent) {
		req := &request.TAliceRequestProto{Header: &request.TAliceRequestProto_THeader{RequestId: new(rid), PrevReqId: new(prev)}, EventSource: &source.TEventSource{Event: kind}}
		c.client(aa(&client.TClientMessage{Message: &client.TClientMessage_Event{Event: &client.TClientMessage_TEvent{Header: &header.TEventHeader{MessageId: id}, Event: &client.TClientMessage_TEvent_VoiceInput{VoiceInput: req}}}}))
	}
	input("first", "rid1", "", source.TEventSource_Spotter)
	c.route("first", "llm")
	input("second", "rid2", "rid1", source.TEventSource_AutoListen)
	c.client(statFrame(`{"refMessageId":"not-ours","cancelled":true}`))
	for range 2 {
		c.client(statFrame(`{"refMessageId":"rid1","oauth_token":"private-marker","timestamps":{"onPlayerBegin":"7","onPlayerEnd":"10"}}`))
	}
	c.client(mustCancelVins(t, "first"))
	c.client(statFrame(`{"refMessageId":"rid1","timestamps":{"onPlayerEnd":"10"}}`))
	c.client(mustCancelVins(t, "second"))
	c.client(statFrame(`{"refMessageId":"second","timestamps":{"onPlayerEnd":"25"}}`))
	b, err := os.ReadFile(cfg.Path)
	if err != nil || bytes.Contains(b, []byte("private-marker")) || bytes.Contains(b, []byte("rid1")) {
		t.Fatal("journal")
	}
	var seen []journal.Event
	for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		var ev journal.Event
		if json.Unmarshal(line, &ev) != nil {
			t.Fatal("parse")
		}
		seen = append(seen, ev)
	}
	if len(seen) != 7 || seen[0].InputSource != "Spotter" || seen[2].InputSource != "AutoListen" || seen[2].Previous != seen[0].Request || seen[3].Route != "llm" || seen[3].Request != seen[0].Request || seen[3].Playback != "ended" || !seen[3].PlaybackStarted || seen[6].Playback != "canceled" {
		t.Fatalf("events %+v", seen)
	}
}

func TestRequestStatCollisionAtCapacity(t *testing.T) {
	c := newConversation(nil)
	c.turns["first"] = turn{start: time.Now()}
	c.turns["second"] = turn{start: time.Now()}
	for i := range 256 {
		c.bindAliasLocked(fmt.Sprint(i), "first")
	}
	c.bindAliasLocked("0", "second")
	c.bindAliasLocked("first", "second")
	if c.resolveTurnLocked("first") != "" {
		t.Fatal("direct ID collision")
	}
	if c.resolveTurnLocked("0") != "" || c.resolveTurnLocked("12") != "first" {
		t.Fatal("alias collision")
	}
	c.bindAliasLocked("future", "second")
	c.turns["future"] = turn{start: time.Now()}
	if c.resolveTurnLocked("future") != "" {
		t.Fatal("late direct ID collision")
	}
}
