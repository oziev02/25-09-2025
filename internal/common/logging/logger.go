package logging

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

type KV map[string]any

type Logger struct {
	mu sync.Mutex
}

func New() *Logger { return &Logger{} }

func (l *Logger) log(level string, msg string, kv KV) {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := KV{"ts": time.Now().UTC().Format(time.RFC3339Nano), "level": level, "msg": msg}
	if kv != nil {
		for k, v := range kv {
			m[k] = v
		}
	}
	enc := json.NewEncoder(os.Stderr)
	_ = enc.Encode(m)
}

func (l *Logger) Info(msg string, kv KV)  { l.log("info", msg, kv) }
func (l *Logger) Error(msg string, kv KV) { l.log("error", msg, kv) }
