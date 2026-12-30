package llm

import "testing"

func TestSearchCueNeedsLiveSearch(t *testing.T) {
	v := &VoiceTurn{SearchStarted: make(chan struct{}, 4)}
	ctx := WithVoice(t.Context(), v)
	_, w := PublicWeb(ctx, true, true)
	w.observe("response.created")
	w.observe("response.output_text.delta")
	w.observe("response.web_search_call.completed")
	if len(v.SearchStarted) != 0 {
		t.Fatal("unobserved search")
	}
	w.observe("response.web_search_call.searching")
	w.observe("response.web_search_call.in_progress")
	_, retry := PublicWeb(ctx, true, false)
	retry.observe("response.web_search_call.in_progress")
	if len(v.SearchStarted) != 1 || w.Completed() {
		t.Fatal("cue count or verification")
	}
}
