package config

import (
	"encoding/json"
	"os"
	"path/filepath"

	"messenger/internal/buffer"
	"messenger/internal/ratelimit"
)

type MediaConfig struct {
	Root               string `json:"root"`
	TTLHours           int    `json:"ttl_hours"`
	MaxFileSizeMB      int    `json:"max_file_size_mb"`
	QuotaMB            int    `json:"quota_mb"`
	RatePerMin         int    `json:"rate_per_min"`
	CleanupIntervalMin int    `json:"cleanup_interval_min"`
	// AvatarsRoot — каталог аватарок (без TTL, janitor их не трогает).
	// По умолчанию — <root>/avatars.
	AvatarsRoot string `json:"avatars_root"`
}

type Config struct {
	ListenAddr string `json:"listen_addr"`
	RedisAddr  string `json:"redis_addr"`
	UsersFile  string `json:"users_file"`
	ChatsFile  string `json:"chats_file"`
	// ProfilesFile — файл профилей (display_name, avatar_version).
	ProfilesFile string `json:"profiles_file"`
	// GroupsFile — файл групп (название и аватарка групповых чатов).
	GroupsFile string `json:"groups_file"`

	Buffer         buffer.Limits         `json:"buffer"`
	ReactionBuffer buffer.ReactionLimits `json:"reaction_buffer"`
	RateLimit      ratelimit.Config      `json:"rate_limit"`
	Media          MediaConfig           `json:"media"`
	Verbose        bool                  `json:"verbose"`
}

func Load() (*Config, error) {
	path := os.Getenv("CONFIG")
	if path == "" {
		path = "config.json"
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	// дефолты Media
	if c.Media.TTLHours <= 0 {
		c.Media.TTLHours = 72
	}
	if c.Media.MaxFileSizeMB <= 0 {
		c.Media.MaxFileSizeMB = 64
	}
	if c.Media.QuotaMB <= 0 {
		c.Media.QuotaMB = 128
	}
	if c.Media.RatePerMin <= 0 {
		c.Media.RatePerMin = 8
	}
	// Интервал фоновой очистки blob'ов по TTL (по умолчанию — раз в час).
	if c.Media.CleanupIntervalMin <= 0 {
		c.Media.CleanupIntervalMin = 60
	}
	// Лимит загрузок медиа: media.rate_per_min → token bucket (burst = rate).
	if c.RateLimit.MediaPerMin <= 0 {
		c.RateLimit.MediaPerMin = float64(c.Media.RatePerMin)
	}
	if c.RateLimit.MediaBurst <= 0 {
		c.RateLimit.MediaBurst = c.RateLimit.MediaPerMin
	}
	// дефолт RateLimit: без него AllowTotalConns всегда отклонял бы соединения.
	if c.RateLimit.MaxTotalConns <= 0 {
		c.RateLimit.MaxTotalConns = 1024
	}
	// дефолт размера кадра: SetReadLimit(0) означал бы «без лимита».
	if c.RateLimit.MaxFrameBytes <= 0 {
		c.RateLimit.MaxFrameBytes = 128 * 1024
	}
	// Лимит смены отображаемого имени: 5/мин, burst 5.
	if c.RateLimit.ProfilePerMin <= 0 {
		c.RateLimit.ProfilePerMin = 5
	}
	if c.RateLimit.ProfileBurst <= 0 {
		c.RateLimit.ProfileBurst = c.RateLimit.ProfilePerMin
	}
	// Лимит загрузки аватарки: 3/мин, burst 3.
	if c.RateLimit.AvatarPerMin <= 0 {
		c.RateLimit.AvatarPerMin = 3
	}
	if c.RateLimit.AvatarBurst <= 0 {
		c.RateLimit.AvatarBurst = c.RateLimit.AvatarPerMin
	}
	// Лимит индикатора набора: 1 кадр / 3 с, burst 2 (PROTOCOL.md §4.12).
	// Burst 2 — чтобы одинаковый шаг клиента и сервера не «съедал» кадр
	// на границе из-за дребезга таймера/сети.
	if c.RateLimit.TypingPerSec <= 0 {
		c.RateLimit.TypingPerSec = 1.0 / 3.0
	}
	if c.RateLimit.TypingBurst <= 0 {
		c.RateLimit.TypingBurst = 2
	}
	// Лимит signaling-кадров звонков: 10/сек, burst 20 (PROTOCOL.md §4.13).
	// Burst 20 — запас на пачку ICE-кандидатов при trickle.
	if c.RateLimit.CallPerSec <= 0 {
		c.RateLimit.CallPerSec = 10
	}
	if c.RateLimit.CallBurst <= 0 {
		c.RateLimit.CallBurst = 20
	}
	// Каталог аватарок по умолчанию — <media.root>/avatars.
	if c.Media.AvatarsRoot == "" && c.Media.Root != "" {
		c.Media.AvatarsRoot = filepath.Join(c.Media.Root, "avatars")
	}
	// Файл профилей по умолчанию — рядом с конфигом.
	if c.ProfilesFile == "" {
		c.ProfilesFile = "profiles.json"
	}
	// Файл групп по умолчанию — рядом с конфигом.
	if c.GroupsFile == "" {
		c.GroupsFile = "groups.json"
	}
	return &c, nil
}
