package auth

import (
	"encoding/json"
	"os"
)

type User struct {
	ClientID string `json:"client_id"`
	Secret   string `json:"secret"`
}

type Users struct {
	byToken map[string]string
	byID    map[string]User
}

func LoadUsers(path string) (*Users, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var list []User
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, err
	}
	u := &Users{byToken: map[string]string{}, byID: map[string]User{}}
	for _, user := range list {
		u.byToken[user.Secret] = user.ClientID
		u.byID[user.ClientID] = user
	}
	return u, nil
}

func (u *Users) Authenticate(token string) (string, bool) {
	id, ok := u.byToken[token]
	return id, ok
}

func (u *Users) Exists(id string) bool {
	_, ok := u.byID[id]
	return ok
}

// Secret — секрет (пароль, он же bearer-токен) пользователя по clientID.
// Нужен TURN-серверу: клиент передаёт USERNAME=clientID, PASSWORD=секрет,
// а ключ long-term credentials считается как MD5(clientID:realm:secret).
func (u *Users) Secret(id string) (string, bool) {
	user, ok := u.byID[id]
	if !ok {
		return "", false
	}
	return user.Secret, true
}
