//go:build !linux

package inbox

import (
	"context"
	"net"
)

func listen(context.Context, Config) (net.Listener, error) {
	return nil, ErrInvalid
}
