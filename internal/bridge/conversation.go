package bridge

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/skrashevich/quasar-bridge/internal/journal"
	"github.com/skrashevich/quasar-bridge/internal/wire"
	asrcommon "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/asr_result/common"
)

type turn struct {
	ambiguousID           bool
	voiceInput, delivered bool
	emptyFinalAt          time.Time
	speaker               string
	playback              string
	cancelled             bool
	start                 time.Time
	route                 string
	recovery              *time.Timer
	finished              bool
}
type conversation struct {
	writer       *journal.Writer
	initialRoute string
	id           string
	mu           sync.Mutex
	turns        map[string]turn
	aliases      map[string]string
	ambiguous    map[string]time.Time
	dropped      *[256]time.Time
}

func newConversation(w *journal.Writer) *conversation {
	return &conversation{writer: w, initialRoute: "yandex", id: uuid.NewV4().String(), turns: map[string]turn{}, aliases: map[string]string{}}
}
func journalID(id string) string {
	if id == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf("%x", sum[:16])
}
func (c *conversation) emit(id string, e journal.Event) {
	if !c.writer.Enabled() {
		return
	}
	c.mu.Lock()
	if _, direct := c.turns[id]; !direct {
		id = c.resolveTurnLocked(id)
	}
	t := c.turns[id]
	if e.Delivered && !t.start.IsZero() {
		t.delivered = true
		c.turns[id] = t
	}
	c.mu.Unlock()
	e.Session = c.id
	e.Request = journalID(id)
	e.Route = t.route
	if t.route == "inbox" {
		e.Text, e.Speech = "", ""
	}
	if !t.start.IsZero() {
		e.ElapsedMS = time.Since(t.start).Milliseconds()
	}
	c.writer.Record(e)
}
func (c *conversation) progress(id, text string) {
	c.emit(id, journal.Event{Event: "progress", Kind: "SpeechCue", Speech: text, Delivered: true})
}

func (c *conversation) route(id, route string) {
	if !c.writer.Enabled() {
		return
	}
	c.mu.Lock()
	t := c.turns[id]
	t.route = route
	c.turns[id] = t
	c.mu.Unlock()
	c.emit(id, journal.Event{Event: "route"})
}
func (c *conversation) client(data []byte) {
	if !c.writer.Enabled() {
		return
	}
	f := wire.Decode(data, wire.ClientToServer)
	e := f.Client.GetEvent()
	if e == nil {
		return
	}
	if stat := e.GetRequestStat(); stat != nil {
		c.playback(stat)
		return
	}
	req := e.GetTextInput()
	if req == nil {
		req = e.GetVoiceInput()
	}
	if req == nil {
		req = e.GetSpeechInput()
	}
	if req != nil {
		id := e.GetHeader().GetMessageId()
		c.mu.Lock()
		now := time.Now()
		for k, t := range c.turns {
			if now.Sub(t.start) > playbackWindow {
				delete(c.turns, k)
			}
		}
		// Bound metadata even for endless connections. No transcript text is retained.
		if len(c.turns) >= 128 {
			clear(c.turns)
			clear(c.aliases)
			clear(c.ambiguous)
		}
		for alias, target := range c.aliases {
			if _, ok := c.turns[target]; (!ok && target != "") || (target == "" && now.Sub(c.ambiguous[alias]) > playbackWindow) {
				delete(c.ambiguous, alias)
				delete(c.aliases, alias)
			}
		}
		speaker := conversationSpeaker(req)
		var prev, source string
		if e.GetVoiceInput() != nil {
			source = voiceSource(req)
			if source == "AutoListen" || source == "LazyAutoListen" {
				parent := c.resolveTurnLocked(req.GetHeader().GetPrevReqId())
				if prior, ok := c.turns[parent]; ok && parent != "" && parent != id && now.Sub(prior.start) <= 90*time.Second && !prior.cancelled && prior.speaker == speaker {
					prev = journalID(parent)
				}
			}
		}
		c.turns[id] = turn{start: now, route: c.initialRoute, speaker: speaker, voiceInput: e.GetVoiceInput() != nil || e.GetSpeechInput() != nil}
		c.bindAliasLocked(req.GetHeader().GetRequestId(), id)
		c.mu.Unlock()
		c.emit(id, journal.Event{Event: "request", Kind: f.Kind(), InputSource: source, Previous: prev, Text: req.GetRequest().GetEvent().GetText()})
		// A later device snapshot can confirm playback of an earlier directive.
		state := nativePlaybackState(req)
		if state.StreamID != "" && state.PlayerState == "Playing" {
			c.emit(id, journal.Event{Event: "media_state", Kind: "Playing", Reason: journalID(state.StreamID)})
		}
	} else if cancel := e.GetCancelRequest(); cancel != nil {
		c.mu.Lock()
		id := c.resolveTurnLocked(cancel.GetRequestMessageId())
		if t, ok := c.turns[id]; ok {
			t.cancelled = true
			c.turns[id] = t
		}
		c.mu.Unlock()
		c.trackDeferred(cancel.GetRequestMessageId(), true, false)
		c.emit(cancel.GetRequestMessageId(), journal.Event{Event: "cancel", Kind: f.Kind()})
	}
}
func (c *conversation) server(data []byte, delivered bool) {
	if !c.writer.Enabled() {
		return
	}
	f := wire.Decode(data, wire.ServerToClient)
	e := f.Server.GetEvent()
	if e == nil {
		return
	}
	id := e.GetHeader().GetRefMessageId()
	if id == "" {
		id = e.GetHeader().GetSubRequestRef().GetMessageId()
	}
	if id == "" {
		id = e.GetHeader().GetSubRequestRef().GetRequestId()
	}
	if asr := e.GetAsrResult(); asr != nil && asr.GetEndOfUtt() && !delivered {
		text := ""
		if len(asr.GetRecognition()) > 0 {
			r := asr.GetRecognition()[0]
			text = r.GetNormalized()
			if text == "" {
				var words []string
				for _, w := range r.GetWords() {
					words = append(words, w.GetValue())
				}
				text = strings.Join(words, " ")
			}
		}
		c.mu.Lock()
		key := c.resolveTurnLocked(id)
		if t, ok := c.turns[key]; ok && key != "" && t.voiceInput {
			t.emptyFinalAt = time.Time{}
			if asr.GetResponseCode() == asrcommon.EAsrResponseCode_OK && strings.TrimSpace(text) == "" && strings.TrimSpace(asr.GetAggregatedRecognition().GetRecognizedText()) == "" {
				t.emptyFinalAt = time.Now()
			}
			c.turns[key] = t
		}
		c.mu.Unlock()
		c.emit(id, journal.Event{Event: "transcript", Kind: f.Kind(), Text: text})
	}
	if d := e.GetDeferredAliceResponse(); d != nil {
		if id == "" {
			id = d.GetRequestId()
		}
		name := "progress"
		if d.GetIsLast() {
			name = "response"
		}
		text, voice := d.GetBaseResponse().GetText(), deferredResponseSpeech(d.GetBaseResponse())
		if delivered {
			c.recordMedia(id, d.GetBaseResponse().GetDirectives())
		}
		if delivered && f.VinsJSON {
			c.trackDeferred(id, d.GetCancelResponse() != nil || (d.GetIsLast() && (text != "" || voice != "")), text == "" && voice == "")
		}
		c.emit(id, journal.Event{Event: name, Kind: f.Kind(), ListenRequested: delivered && d.GetBaseResponse().GetShouldListen(), Text: text, Speech: voice, Delivered: delivered})
	}
	if r := e.GetAliceResponse(); r != nil {
		rid := r.GetHeader().GetRequestId()
		if id == "" {
			id = rid
		} else if rid != "" && rid != id {
			c.mu.Lock()
			c.bindAliasLocked(rid, id)
			c.mu.Unlock()
		}
		var cards []string
		for _, card := range r.GetResponse().GetCards() {
			if text := card.GetText(); text != "" {
				cards = append(cards, text)
			}
		}
		name := "cloud_response"
		if delivered {
			c.recordMedia(id, r.GetResponse().GetDirectives())
			name = "response"
			if r.GetResponse().GetIsStreaming() {
				name = "progress"
			}
		}
		c.emit(id, journal.Event{Event: name, Kind: f.Kind(), ListenRequested: delivered && r.GetVoiceResponse().GetShouldListen(), Text: strings.Join(cards, "\n"), Speech: r.GetVoiceResponse().GetOutputSpeech().GetText(), Delivered: delivered})
	}
}

var unsafeMediaTitle = regexp.MustCompile(`(?i)([[:cntrl:]]|://|www\.|[=@]|\bbearer\s+|\b(token|secret|password|cookie|authorization|api[_-]?key)\s*:|[a-z0-9_-]{32,})`)

// Keep titles and one-way stream tags, never log the raw payload or URL.
func (c *conversation) recordMedia(id string, ds []*soundDirective) {
	for _, d := range ds {
		if d.GetType() != "client_action" {
			continue
		}
		switch d.GetName() {
		case "audio_play", "music_play", "radio_play", "audio_stop", "player_pause", "player_resume", "player_next", "player_previous":
			ev := journal.Event{Event: "media", Kind: d.GetName(), Delivered: true}
			fields := d.GetPayload().GetFields()
			title := strings.TrimSpace(fields["metadata"].GetStructValue().GetFields()["title"].GetStringValue())
			if len(title) <= 512 && !unsafeMediaTitle.MatchString(title) {
				ev.Text = title
			}
			ev.Reason = journalID(fields["stream"].GetStructValue().GetFields()["id"].GetStringValue())
			c.emit(id, ev)
		}
	}
}
