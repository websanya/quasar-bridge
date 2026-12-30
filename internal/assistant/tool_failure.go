package assistant

import (
	"context"
	"errors"
	"strings"
)

// Tool responses can contain URLs, credentials or arbitrary server text.
// Only these constant classes may cross into a journal or an operational log.
type toolFailure struct {
	class string
	cause error
}

func (e *toolFailure) Error() string { return e.cause.Error() }
func (e *toolFailure) Unwrap() error { return e.cause }
func toolErrorClass(err error) string {
	var f *toolFailure
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &f):
		return f.class
	}
	return "tool_failed"
}
func rejectedClass(texts []string) string {
	if len(texts) != 1 {
		return "tool_rejected"
	}
	s := strings.ToLower(strings.TrimSpace(texts[0]))
	switch {
	case strings.HasPrefix(s, "missing field "), strings.HasPrefix(s, "unknown variant "), strings.HasPrefix(s, "invalid type:"), strings.HasPrefix(s, "unknown field "), s == "command object required":
		return "invalid_arguments"
	case strings.HasPrefix(s, "unknown station alias:"):
		return "unknown_station"
	case strings.HasPrefix(s, "колонка не подтвердила переключение ночника"):
		return "device_unconfirmed"
	case strings.HasPrefix(s, "жду, пока освободится кольцо"):
		return "ring_busy"
	case strings.HasPrefix(s, "station-hw 401"), strings.HasPrefix(s, "station-hw 403"):
		return "device_denied"
	case strings.HasPrefix(s, "station-hw "):
		return "device_failed"
	}
	return "tool_rejected"
}
