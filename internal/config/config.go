package config

import (
	"encoding/json"
	"os"

	"messenger/internal/buffer"
	"messenger/internal/ratelimit"
)

type MediaConfig struct {
	Root         string `json:"root"`
	TTLHours     int    `json:"ttl_hours"`
	MaxFileSizeMB int   `json:"max_file_size_mb"`
	QuotaMB      int    `json:"quota_mb"`
	RatePerMin   int    `json:"rate_per_min"`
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
	return &c, nil
}
