package bridge

import (
	"context"
	_ "embed"
	"os/exec"
	"time"
)

//go:embed bt_duck.sh
var btDuckScript string

// Only local VINS TTS uses this helper. The stock player manages its own
// dialogue focus. The separate Bluetooth input has no such relationship.
func (n *Native) duckLocked(p *nativeRequest) {
	if !n.AdaptiveSpeech || !p.legacyVins || p.isText || p.duckEnd != nil || p.playbackDone {
		return
	}
	ctx, end := context.WithTimeout(p.ctx, 90*time.Second)
	p.duckEnd = end
	n.wg.Go(func() {
		defer end()
		if ctx.Err() != nil {
			return
		}
		cmd := exec.Command("/usr/bin/setsid", "/bin/sh", "-c", btDuckScript)
		pipe, err := cmd.StdinPipe()
		if err != nil {
			return
		}
		defer pipe.Close()
		if cmd.Start() != nil {
			return
		}
		stop := context.AfterFunc(ctx, func() { _ = pipe.Close() })
		defer stop()
		_ = cmd.Wait()
	})
}

func (p *nativeRequest) releaseAfterAudio() {
	if p.duckEnd == nil {
		return
	}
	tail := time.Until(p.playUntil.Add(350 * time.Millisecond))
	time.AfterFunc(max(0, tail), p.duckEnd)
}
