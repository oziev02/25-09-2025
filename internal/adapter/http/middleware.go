package httpadapter

import (
	"net/http"
	"time"

	"github.com/oziev02/25-09-2025/internal/common/logging"
)

func withLogging(l *logging.Logger, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &respWriter{ResponseWriter: w, code: 200}
		h.ServeHTTP(rw, r)
		l.Info("http_request", logging.KV{
			"method": r.Method,
			"path":   r.URL.Path,
			"code":   rw.code,
			"dur_ms": time.Since(start).Milliseconds(),
		})
	})
}

type respWriter struct {
	http.ResponseWriter
	code int
}

func (w *respWriter) WriteHeader(statusCode int) {
	w.code = statusCode
	w.ResponseWriter.WriteHeader(statusCode)
}
