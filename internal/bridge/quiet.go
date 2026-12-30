package bridge

import (
	"math"
	"slices"
	"time"
)

// Use speech energy relative to the background, not the peak of a wake word.
// Return the per-stream Opus gain in Q8 dB. No global volume changes.
func quietGain(pcm []float32, now time.Time) int16 {
	const frame = 320
	if len(pcm) < 16000/2 {
		return 0
	}
	levels := make([]float64, 0, len(pcm)/frame)
	for len(pcm) >= frame {
		power := 0.0
		for _, s := range pcm[:frame] {
			v := float64(s)
			if math.IsNaN(v) || math.Abs(v) > 1 {
				return 0
			}
			power += v * v
		}
		levels = append(levels, 10*math.Log10(power/frame+1e-12))
		pcm = pcm[frame:]
	}
	sorted := slices.Clone(levels)
	slices.Sort(sorted)
	floor, loud := sorted[len(sorted)/10], sorted[len(sorted)*9/10]
	if loud < -54 || loud > -32 || floor > -48 || loud-floor < 12 {
		return 0
	}
	run := 0
	for _, v := range levels {
		if v < loud-6 {
			run = 0
			continue
		}
		run++
		if run >= 6 {
			hour := (now.UTC().Hour() + 5) % 24
			if hour >= 22 || hour < 7 {
				return -8 * 256
			}
			return -4 * 256
		}
	}
	return 0
}
