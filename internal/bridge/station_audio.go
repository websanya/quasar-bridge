package bridge

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Only the station's existing paired output is selectable. No addresses,
// executable names or mixer controls are accepted from the panel.
type stationAudio struct {
	mu         sync.Mutex
	run        func(context.Context, string, ...string) (string, error)
	headphones string
}

const masterControl = "name=Master Playback Volume"

var (
	mixerLimits = regexp.MustCompile(`type=INTEGER,access=[^,]+,values=2,min=(-?[0-9]+),max=(-?[0-9]+)`)
	mixerPair   = regexp.MustCompile(`(?m)^\s*: values=(-?[0-9]+),(-?[0-9]+)\s*$`)
	headsetLine = regexp.MustCompile(`(?m)^[ \t]*bt_headphones_mac[ \t]*=[ \t]*"((?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2})"[ \t]*(?:#.*)?$`)
)

func newStationAudio(model string) *stationAudio {
	a := &stationAudio{run: func(ctx context.Context, bin string, args ...string) (string, error) {
		c := exec.CommandContext(ctx, bin, args...)
		c.Env = []string{"LC_ALL=C", "PATH=/opt/bin:/usr/bin:/bin:/system/bin:/system/vendor/bin"}
		c.WaitDelay = 200 * time.Millisecond
		b, err := c.Output()
		return string(b), err
	}}
	if model == "midi" || model == "1" {
		if b, err := os.ReadFile("/data/opt/station-hw/profile.toml"); err == nil {
			if m := headsetLine.FindSubmatch(b); m != nil {
				a.headphones = string(m[1])
			}
		}
	}
	return a
}

type mixerLevel struct{ low, high, level int }

func levelFrom(text string) (m mixerLevel, ok bool) {
	lim, values := mixerLimits.FindStringSubmatch(text), mixerPair.FindStringSubmatch(text)
	if lim == nil || values == nil || values[1] != values[2] {
		return m, false
	}
	fields := [...]*int{&m.low, &m.high, &m.level}
	for i, s := range []string{lim[1], lim[2], values[1]} {
		n, err := strconv.ParseInt(s, 10, 24)
		if err != nil {
			return m, false
		}
		*fields[i] = int(n)
	}
	return m, m.high > m.low && m.level >= m.low && m.level <= m.high
}
func (a *stationAudio) readLevel(ctx context.Context) (mixerLevel, bool) {
	s, err := a.run(ctx, "amixer", "-c", "0", "cget", masterControl)
	if err != nil {
		return mixerLevel{}, false
	}
	return levelFrom(s)
}
func (a *stationAudio) output(ctx context.Context) string {
	if a.headphones == "" {
		return ""
	}
	s, err := a.run(ctx, "bluetoothctl", "info", a.headphones)
	if err != nil {
		return ""
	}
	paired, connected := false, ""
	for _, line := range strings.Split(s, "\n") {
		switch strings.TrimSpace(line) {
		case "Paired: yes":
			paired = true
		case "Connected: yes":
			connected = "bluetooth"
		case "Connected: no":
			connected = "speaker"
		}
	}
	if !paired {
		return ""
	}
	return connected
}

type audioSnapshot struct {
	Volume *int   `json:"volume"`
	Output string `json:"output"`
}

func (a *stationAudio) handle(parent context.Context, f map[string]string) (audioSnapshot, int) {
	var state audioSnapshot
	action := f["action"]
	value, err := strconv.Atoi(f["volume"])
	target := f["output"]
	if action == "audio_status" && len(f) != 1 ||
		action == "set_volume" && (len(f) != 2 || err != nil || value < 0 || value > 100 || strconv.Itoa(value) != f["volume"]) ||
		action == "set_output" && (len(f) != 2 || target != "speaker" && target != "bluetooth") {
		return state, 400
	}
	if !a.mu.TryLock() {
		return state, 409
	}
	defer a.mu.Unlock()
	ctx, cancel := context.WithTimeout(parent, 3400*time.Millisecond)
	defer cancel()
	level, ok := a.readLevel(ctx)
	if action == "set_volume" {
		if !ok {
			return state, 503
		}
		raw := level.low + ((level.high-level.low)*value+50)/100
		v := strconv.Itoa(raw)
		if _, err := a.run(ctx, "amixer", "-q", "-c", "0", "cset", masterControl, v+","+v); err != nil {
			return state, 502
		}
		level, ok = a.readLevel(ctx)
		if !ok || level.level != raw {
			return state, 502
		}
	}
	if ok {
		n := ((level.level-level.low)*100 + (level.high-level.low)/2) / (level.high - level.low)
		state.Volume = &n
	}
	state.Output = a.output(ctx)
	if action == "set_output" {
		if state.Output == "" {
			return state, 503
		}
		if target != state.Output {
			verb := "disconnect"
			if target == "bluetooth" {
				verb = "connect"
			}
			if _, err := a.run(ctx, "bluetoothctl", verb, a.headphones); err != nil {
				return state, 502
			}
			state.Output = a.output(ctx)
			if state.Output != target {
				return state, 502
			}
		}
	}
	return state, 200
}
