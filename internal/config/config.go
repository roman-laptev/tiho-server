package config

import (
	"encoding/json"
	"os"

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
}

type Config struct {
	ListenAddr string `json:"listen_addr"`
	RedisAddr  string `json:"redis_addr"`
	UsersFile  string `json:"users_file"`
	ChatsFile  string `json:"chats_file"`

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
	return &c, nil
}
