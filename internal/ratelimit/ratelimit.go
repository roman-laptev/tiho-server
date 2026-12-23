package ratelimit

import (
	"sync"
	"time"
)

type Config struct {
	MsgPerSec, MsgBurst           float64
	AckPerSec, AckBurst           float64
	ReadPerSec, ReadBurst         float64
	PresencePerSec, PresenceBurst float64
	ReactionPerSec, ReactionBurst float64
	// TypingPerSec — лимит кадров typing (1 кадр / 3 с, burst 2).
	TypingPerSec, TypingBurst float64
	// CallPerSec — общий лимит signaling-кадров звонков (call_offer,
	// call_answer, call_ice, call_end, call_reject): 10/сек, burst 20.
	CallPerSec, CallBurst float64
	// MediaPerMin — лимит загрузок медиа в минуту (из media.rate_per_min).
	MediaPerMin, MediaBurst float64
	// ProfilePerMin — лимит смены отображаемого имени в минуту.
	ProfilePerMin, ProfileBurst float64
	// AvatarPerMin — лимит загрузки аватарки в минуту (по умолчанию 3/мин).
	AvatarPerMin, AvatarBurst float64

	PreAuthConnsPerMin    float64
	PreAuthBurst          float64
	MaxUnauthSocketsPerIP int
	MaxTotalConns         int
	MaxFrameBytes         int
}

type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) allow(rate, burst float64, now time.Time) bool {
	b.tokens += now.Sub(b.last).Seconds() * rate
	if b.tokens > burst {
		b.tokens = burst
	}
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

type Limiter struct {
	cfg     Config
	mu      sync.Mutex
	preAuth map[string]*bucket
	post    map[string]map[string]*bucket
	unauth  map[string]int
	total   int
}

func New(cfg Config) *Limiter {
	return &Limiter{
		cfg:     cfg,
		preAuth: map[string]*bucket{},
		post:    map[string]map[string]*bucket{},
		unauth:  map[string]int{},
	}
}

func (l *Limiter) AllowPreAuthConn(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	b, ok := l.preAuth[ip]
	if !ok {
		b = &bucket{tokens: l.cfg.PreAuthBurst, last: now}
		l.preAuth[ip] = b
	}
	return b.allow(l.cfg.PreAuthConnsPerMin/60.0, l.cfg.PreAuthBurst, now)
}

func (l *Limiter) AllowUnauthSocket(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unauth[ip] >= l.cfg.MaxUnauthSocketsPerIP {
		return false
	}
	l.unauth[ip]++
	return true
}

func (l *Limiter) ReleaseUnauthSocket(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unauth[ip] > 0 {
		l.unauth[ip]--
	}
}

func (l *Limiter) Allow(clientID, action string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	var rate, burst float64
	switch action {
	case "msg":
		rate, burst = l.cfg.MsgPerSec, l.cfg.MsgBurst
	case "msg_cancel":
		// Отмена — редкая операция, но лимит нужен, чтобы не спамили.
		rate, burst = l.cfg.MsgPerSec, l.cfg.MsgBurst
	case "ack":
		rate, burst = l.cfg.AckPerSec, l.cfg.AckBurst
	case "read":
		rate, burst = l.cfg.ReadPerSec, l.cfg.ReadBurst
	case "presence_query":
		rate, burst = l.cfg.PresencePerSec, l.cfg.PresenceBurst
	case "reaction":
		rate, burst = l.cfg.ReactionPerSec, l.cfg.ReactionBurst
	case "typing":
		rate, burst = l.cfg.TypingPerSec, l.cfg.TypingBurst
	case "call":
		// Все signaling-кадры звонков делят одну корзину: 10/сек, burst 20.
		rate, burst = l.cfg.CallPerSec, l.cfg.CallBurst
	case "media_upload":
		// rate_per_min переводим в «в секунду» для token bucket.
		rate, burst = l.cfg.MediaPerMin/60.0, l.cfg.MediaBurst
	case "profile_update":
		// Смена имени — редкая операция: 5/мин, burst 5.
		rate, burst = l.cfg.ProfilePerMin/60.0, l.cfg.ProfileBurst
	case "group_update":
		// Смена названия/аватарки группы — редкая операция, тот же лимит,
		// что и у смены имени профиля (5/мин, burst 5).
		rate, burst = l.cfg.ProfilePerMin/60.0, l.cfg.ProfileBurst
	case "avatar_upload":
		// Загрузка аватарки — редкая операция: 3/мин, burst 3.
		rate, burst = l.cfg.AvatarPerMin/60.0, l.cfg.AvatarBurst
	case "keys_put":
		// Публикация pre-key bundle (E2E): 10/мин, burst 10.
		rate, burst = 10.0/60.0, 10
	default:
		return false
	}
	m, ok := l.post[clientID]
	if !ok {
		m = map[string]*bucket{}
		l.post[clientID] = m
	}
	b, ok := m[action]
	if !ok {
		b = &bucket{tokens: burst, last: time.Now()}
		m[action] = b
	}
	return b.allow(rate, burst, time.Now())
}

func (l *Limiter) AllowTotalConn() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total >= l.cfg.MaxTotalConns {
		return false
	}
	l.total++
	return true
}

func (l *Limiter) ReleaseTotalConn() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total > 0 {
		l.total--
	}
}
