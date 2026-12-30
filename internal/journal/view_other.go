//go:build !linux

package journal

import "net/http"

func (w *Writer) LogHandler() http.Handler { return nil }
