package logger

import (
	"log"
	"sync"
	"time"
)

type Logger struct {
	enabled bool
	mu      sync.Mutex
}

func New(enabled bool) *Logger { return &Logger{enabled: enabled} }

func (l *Logger) Enabled() bool { return l != nil && l.enabled }

func (l *Logger) prefix(clientID string) string {
	if clientID == "" {
		return "null"
	}
	return clientID
}

// Log — кадр протокола: "<id> < payload" или "<id> > payload".
func (l *Logger) Log(clientID, direction, payload string) {
	if !l.Enabled() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	log.Printf("%s %s %s %s",
		time.Now().UTC().Format(time.RFC3339),
		l.prefix(clientID), direction, payload)
}

// Event — системное событие: "<id> message".
func (l *Logger) Event(clientID, msg string) {
	if !l.Enabled() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	log.Printf("%s %s %s",
		time.Now().UTC().Format(time.RFC3339),
		l.prefix(clientID), msg)
}
