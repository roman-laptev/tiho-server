package config

import (
	"encoding/json"
	"os"

	"messenger/internal/buffer"
	"messenger/internal/ratelimit"
)

type Config struct {
	ListenAddr string `json:"listen_addr"`
	RedisAddr  string `json:"redis_addr"`
	UsersFile  string `json:"users_file"`
	ChatsFile  string `json:"chats_file"`
	Verbose    bool   `json:"verbose"`

	Buffer    buffer.Limits    `json:"buffer"`
	RateLimit ratelimit.Config `json:"rate_limit"`
	ReactionBuffer buffer.ReactionLimits `json:"reaction_buffer"`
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
	return &c, nil
}
