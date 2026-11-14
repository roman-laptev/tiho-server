package chats

import (
	"encoding/json"
	"os"
)

type Chat struct {
	ChatID  string   `json:"chat_id"`
	Members []string `json:"members"`
}

type Repo struct {
	byID   map[string]Chat
	byUser map[string][]string
}

func Load(path string) (*Repo, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var list []Chat
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, err
	}
	r := &Repo{byID: map[string]Chat{}, byUser: map[string][]string{}}
	for _, c := range list {
		r.byID[c.ChatID] = c
		for _, m := range c.Members {
			r.byUser[m] = append(r.byUser[m], c.ChatID)
		}
	}
	return r, nil
}

func (r *Repo) Get(chatID string) (Chat, bool) {
	c, ok := r.byID[chatID]
	return c, ok
}

// All возвращает все чаты (для инициализации seq при старте сервера).
func (r *Repo) All() []Chat {
	out := make([]Chat, 0, len(r.byID))
	for _, c := range r.byID {
		out = append(out, c)
	}
	return out
}

func (r *Repo) ChatsFor(clientID string) []string {
	return r.byUser[clientID]
}

func (r *Repo) IsMember(chatID, clientID string) bool {
	c, ok := r.byID[chatID]
	if !ok {
		return false
	}
	for _, m := range c.Members {
		if m == clientID {
			return true
		}
	}
	return false
}

func (r *Repo) Recipients(chatID, except string) []string {
	c, ok := r.byID[chatID]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(c.Members))
	for _, m := range c.Members {
		if m != except {
			out = append(out, m)
		}
	}
	return out
}
