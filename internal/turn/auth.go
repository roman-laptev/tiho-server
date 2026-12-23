package turn

import (
	pionturn "github.com/pion/turn/v5"

	"messenger/internal/auth"
)

// NewAuthHandler — аутентификация TURN по существующему токену клиента.
//
// Клиент передаёт в iceServers: USERNAME = clientID, PASSWORD = bearer-токен
// (secret из users.json). Временные credentials (TURN REST API) не нужны:
// клиент уже аутентифицирован на WebSocket тем же секретом.
//
// Проверка идёт по тем же данным, что и WebSocket-аутентификация:
// clientID должен существовать, и его секрет должен аутентифицироваться
// под этим же clientID. Ключ проверки сообщений (long-term credentials) —
// MD5(clientID:realm:secret).
//
// Возврат ok=false на пустом USERNAME — штатный первый запрос клиента:
// pion/turn отвечает 401 с realm и nonce, клиент повторяет запрос с
// USERNAME/MESSAGE-INTEGRITY.
func NewAuthHandler(users *auth.Users, realm string) pionturn.AuthHandler {
	return func(ra *pionturn.RequestAttributes) (string, []byte, bool) {
		if users == nil || ra == nil || ra.Username == "" {
			return "", nil, false
		}
		secret, ok := users.Secret(ra.Username)
		if !ok {
			return "", nil, false
		}
		// Тот же секрет должен принадлежать этому clientID (как в auth-кадре).
		id, ok := users.Authenticate(secret)
		if !ok || id != ra.Username {
			return "", nil, false
		}
		return ra.Username, pionturn.GenerateAuthKey(ra.Username, realm, secret), true
	}
}
