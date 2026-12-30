package bridge

import (
	"context"
	"log/slog"
	"time"
)

// EnableMidiSpeech is used only by the build for this firmware, before serving.
func (n *Native) EnableMidiSpeech() {
	n.enableSpeech("/data/opt/quasar-bridge/app/bin/midi-stop-0.6.0")
}

func (n *Native) EnablePlumSpeech() {
	n.plumSpeech = true
	n.enableSpeech("/data/opt/quasar-bridge/app/bin/plum-stop-0.7.0")
}

func (n *Native) enableSpeech(program string) {
	n.AdaptiveSpeech = true
	n.stopTTS = stopAliceSpeech
	n.speaking = midiSpeaking
	n.listenStop = func(ctx context.Context) (bool, error) {
		return listenForStop(ctx, program)
	}
}

type stopWindow struct {
	ctx    context.Context
	cancel context.CancelFunc
	timer  *time.Timer
}

func (p *nativeRequest) closeSpotLocked() {
	if w := p.spot; w != nil {
		p.spot = nil
		w.timer.Stop()
		w.cancel()
	}
}

func (p *nativeRequest) hasTail() bool {
	return time.Now().Before(p.playUntil.Add(350 * time.Millisecond))
}

// Only count actual Opus samples accepted by the player. Keep-alive silence,
// headers, search cues and waiting for synthesis never open the microphone.
func (n *Native) sentSpeechLocked(p *nativeRequest, before uint64) {
	if p.audio.granule <= before || p.isText || !p.stationSpeech() || p.playbackDone || p.canceled || n.listenTurn != p {
		return
	}
	// Credit the cue once, only when its first audio samples reached the station.
	if p.audioIsProgress && p.progressLine != "" && p.ttsID == p.progressLineID && p.ttsID == p.progressTTS && n.onProgress != nil && p.ctx.Err() == nil {
		n.onProgress(p.id, p.progressLine)
		p.progressLine = ""
	}
	if !p.audioIsProgress || (p.modelTTS != "" && p.modelTTS == p.ttsID) {
		p.speechSamples += p.audio.granule - before
	}
	now := time.Now()
	if p.playUntil.Before(now) {
		p.playUntil = now
	}
	start := p.playUntil
	p.playUntil = p.playUntil.Add(time.Duration(min(p.audio.granule-before, 90*48000)) * time.Second / 48000)
	if n.listenStop == nil || n.stopTTS == nil || p.voice == nil || p.modelTTS == "" || p.modelTTS != p.ttsID || p.spotFailed || p.ctx.Err() != nil {
		return
	}
	// The timer cancels the loopback independently of socket and bridge locks.
	if w := p.spot; w != nil {
		if w.ctx.Err() == nil && w.timer.Stop() {
			w.timer.Reset(time.Until(p.playUntil))
			return
		}
		p.closeSpotLocked()
	}
	ctx, cancel := context.WithCancel(p.ctx)
	w := &stopWindow{ctx: ctx, cancel: cancel, timer: time.AfterFunc(time.Until(p.playUntil), cancel)}
	p.spot = w
	n.wg.Go(func() {
		defer cancel()
		if d := time.Until(start); d > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(d):
			}
		}
		if ctx.Err() != nil {
			return
		}
		if n.speaking != nil {
			for !n.speaking(p.received) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(75 * time.Millisecond):
				}
			}
			if ctx.Err() != nil {
				return
			}
			done := make(chan struct{})
			defer func() { cancel(); <-done }()
			go func() {
				defer close(done)
				tick := time.NewTicker(75 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-tick.C:
						if !n.speaking(p.received) {
							cancel()
							return
						}
					}
				}
			}()
		}
		hit, err := n.listenStop(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil || !hit {
			n.mu.Lock()
			if p.spot == w && ctx.Err() == nil {
				p.spotFailed = true
				p.closeSpotLocked()
				slog.Warn("native_local_stop_unavailable", "request", requestTag(p.id), "error_class", stopClass(err))
			}
			n.mu.Unlock()
			return
		}
		n.localStop(ctx, p, w)
	})
}

// STOP_TTS addresses the firmware speech player, never the media player.
// Keep ownership until this bounded local IPC write is complete.
func (n *Native) stopPlayerLocked(p *nativeRequest) bool {
	if n.stopTTS == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(n.ctx, 550*time.Millisecond)
	defer cancel()
	if n.stopTTS(ctx) != nil {
		slog.Warn("native_stop_tts_failed", "request", requestTag(p.id))
		return false
	}
	return true
}

func (n *Native) localStop(ctx context.Context, p *nativeRequest, w *stopWindow) {
	n.serverMu.Lock()
	defer n.serverMu.Unlock()
	n.mu.Lock()
	if ctx.Err() != nil || p.ctx.Err() != nil || (n.speaking != nil && !n.speaking(p.received)) || n.listenTurn != p || p.spot != w || p.playbackDone || p.canceled || !time.Now().Before(p.playUntil) {
		n.mu.Unlock()
		return
	}
	p.closeSpotLocked()
	p.canceled = true
	p.cancelledAt = time.Now()
	p.cancel()
	n.stopPlayerLocked(p)
	n.abortListenLocked(p)
	if p.audioStarted && !p.audioClosed {
		n.abortVinsAudioLocked(p)
	}
	n.takeCloudLocked(p, true)
	current, queued := p.ttsID, n.retireAheadLocked(p)
	if current == p.closedTTS {
		current = ""
	}
	n.mu.Unlock()
	send, done := context.WithTimeout(n.ctx, time.Second)
	defer done()
	for _, id := range []string{current, queued} {
		if id != "" {
			_ = n.sendCancelMode(send, id, p.legacyVins)
		}
	}
	slog.Info("native_voice_stop", "request", requestTag(p.id), "source", "local")
}
