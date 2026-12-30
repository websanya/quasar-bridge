package inbox

import (
	"context"
	"net"
	"syscall"
)

func listen(ctx context.Context, cfg Config) (net.Listener, error) {
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		var optErr error
		if err := c.Control(func(fd uintptr) {
			optErr = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, cfg.Interface)
		}); err != nil {
			return err
		}
		return optErr
	}}
	return lc.Listen(ctx, "tcp4", cfg.Listen)
}
