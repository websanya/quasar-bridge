// Apache-2.0. Transport adapted from skrashevich/quasar-bridge PR 120.
// Modified for bounded I/O, a fixed local helper and no persistence.
package bridge

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"os/exec"
	"path/filepath"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	quasarAudio    = "127.0.0.1:9850"
	quasarAlice    = "127.0.0.1:9875"
	ipcAudioData   = 158
	ipcAudioListen = 159
	ipcRemoting    = 210
)

func listenForStop(ctx context.Context, program string) (bool, error) {
	if !filepath.IsAbs(program) {
		return false, errors.New("local spotter path is invalid")
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(run, program)
	cmd.Env = []string{"LD_LIBRARY_PATH=/system/vendor/quasar/libs"}
	input, err := cmd.StdinPipe()
	if err != nil {
		return false, err
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return false, err
	}
	defer output.Close()
	if err := cmd.Start(); err != nil {
		return false, err
	}
	feed := make(chan error, 1)
	go func() {
		feed <- copyQuasarMic(run, input)
		_ = input.Close()
	}()
	line := bufio.NewScanner(output)
	hit := false
	for line.Scan() {
		if line.Text() == "stop" {
			hit = true
			break
		}
	}
	cancel()
	feedErr := <-feed
	waitErr := cmd.Wait()
	if hit {
		return true, nil
	}
	return false, errors.Join(line.Err(), feedErr, waitErr)
}

// A stalled subscription used to consume the first four seconds of
// an answer and disable the detector for the rest of the turn.
var (
	errStopConnect   = errors.New("connect")
	errStopSubscribe = errors.New("subscribe")
	errStopRead      = errors.New("read")
	errStopTimeout   = errors.New("timeout")
	errStopChannel   = errors.New("no_pcm")
	errStopFrame     = errors.New("bad_frame")
	errStopHelper    = errors.New("helper")
)

func stopClass(err error) string {
	for _, e := range []error{errStopConnect, errStopSubscribe, errStopRead, errStopTimeout, errStopChannel, errStopFrame, errStopHelper} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	return "helper"
}

func copyQuasarMic(ctx context.Context, dst io.Writer) error {
	dialer := net.Dialer{Timeout: 500 * time.Millisecond}
	return streamStopMic(ctx, dst, func(ctx context.Context) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", quasarAudio)
	}, 1200*time.Millisecond)
}

func streamStopMic(ctx context.Context, dst io.Writer, dial func(context.Context) (net.Conn, error), idle time.Duration) error {
	consecutive := 0
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		conn, err := dial(ctx)
		if err != nil {
			err = errStopConnect
		} else {
			first := idle
			if consecutive == 2 || attempt == 5 {
				first = 4 * idle
			}
			var healthy bool
			err = readStopMic(ctx, conn, dst, idle, first, &healthy)
			if healthy {
				consecutive = 0
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if consecutive >= 2 || attempt >= 5 || err == errStopFrame || err == errStopHelper {
			return err
		}
		consecutive++
		slog.Info("native_stop_resubscribe", "error_class", stopClass(err), "attempt", attempt+1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func readStopMic(ctx context.Context, conn net.Conn, dst io.Writer, idle, first time.Duration, healthy *bool) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	_ = conn.SetWriteDeadline(time.Now().Add(300 * time.Millisecond))
	if writeQuasarIPC(conn, ipcAudioListen, ipcBytes(nil, 3, nil)) != nil {
		return errStopSubscribe
	}
	// Ignore non-PCM traffic without indefinitely extending the deadline.
	var firstPCM time.Time
	deadline := time.Now().Add(first)
	var length [4]byte
	var packet []byte
	for ctx.Err() == nil {
		if time.Now().After(deadline) {
			return errStopChannel
		}
		_ = conn.SetReadDeadline(deadline)
		if _, err := io.ReadFull(conn, length[:]); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return errStopTimeout
			}
			return errStopRead
		}
		size := binary.LittleEndian.Uint32(length[:])
		if size == 0 || size > 1<<20 {
			return errStopFrame
		}
		if cap(packet) < int(size) {
			packet = make([]byte, size)
		}
		packet = packet[:size]
		if _, err := io.ReadFull(conn, packet); err != nil {
			return errStopRead
		}
		if pcm := quasarOmniPCM(packet); len(pcm) > 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if n, err := dst.Write(pcm); err != nil || n != len(pcm) {
				return errStopHelper
			}
			now := time.Now()
			if firstPCM.IsZero() {
				firstPCM = now
			}
			*healthy = now.Sub(firstPCM) >= time.Second
			deadline = now.Add(idle)
		}
	}
	return ctx.Err()
}

func quasarOmniPCM(packet []byte) []byte {
	kind, _ := protowire.ConsumeVarint(ipcField(packet, 253, protowire.VarintType))
	if kind != ipcAudioData {
		return nil
	}
	for body := ipcField(packet, 252, protowire.BytesType); len(body) != 0; {
		num, kind, value, rest := popIPCField(body)
		body = rest
		if num != 1 || kind != protowire.BytesType || string(ipcField(value, 2, protowire.BytesType)) != "vqe_0" {
			continue
		}
		if rate := ipcField(value, 7, protowire.VarintType); rate != nil {
			if v, _ := protowire.ConsumeVarint(rate); v != 16000 {
				return nil
			}
		}
		if format := ipcField(value, 8, protowire.VarintType); format != nil {
			if v, _ := protowire.ConsumeVarint(format); v != 1 {
				return nil
			}
		}
		pcm := ipcField(value, 3, protowire.BytesType)
		if len(pcm)%2 == 0 {
			return pcm
		}
	}
	return nil
}

func stopAliceSpeech(ctx context.Context) error {
	conn, err := (&net.Dialer{Timeout: 250 * time.Millisecond}).DialContext(ctx, "tcp", quasarAlice)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(150 * time.Millisecond))
	capability := []byte("AliceCapability")
	message := ipcBytes(nil, 7, capability)
	if err := writeQuasarIPC(conn, ipcRemoting, ipcBytes(message, 20, ipcBytes(nil, 1, capability))); err != nil {
		return err
	}
	var state [2048]byte
	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, _ = conn.Read(state[:])
	method := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 14) // STOP_TTS
	method = protowire.AppendVarint(protowire.AppendTag(method, 3, protowire.VarintType), 1)
	if err := writeQuasarIPC(conn, ipcRemoting, ipcBytes(message, 8, method)); err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, _ = conn.Read(state[:])
	return nil
}

func writeQuasarIPC(dst io.Writer, kind uint64, body []byte) error {
	packet := ipcBytes(make([]byte, 4), 252, body)
	packet = protowire.AppendVarint(protowire.AppendTag(packet, 253, protowire.VarintType), kind)
	binary.LittleEndian.PutUint32(packet, uint32(len(packet)-4))
	_, err := dst.Write(packet)
	return err
}

func ipcBytes(dst []byte, number protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, number, protowire.BytesType), value)
}

func ipcField(b []byte, number protowire.Number, want protowire.Type) []byte {
	for len(b) != 0 {
		num, kind, value, rest := popIPCField(b)
		if num == number && kind == want {
			return value
		}
		b = rest
	}
	return nil
}

func popIPCField(b []byte) (protowire.Number, protowire.Type, []byte, []byte) {
	num, kind, size := protowire.ConsumeTag(b)
	if size < 0 {
		return 0, 0, nil, nil
	}
	b = b[size:]
	if kind == protowire.BytesType {
		value, size := protowire.ConsumeBytes(b)
		if size < 0 {
			return 0, 0, nil, nil
		}
		return num, kind, value, b[size:]
	}
	size = protowire.ConsumeFieldValue(num, kind, b)
	if size < 0 {
		return 0, 0, nil, nil
	}
	return num, kind, b[:size], b[size:]
}
