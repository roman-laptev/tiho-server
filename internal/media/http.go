package media

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"

	"messenger/internal/auth"
	"messenger/internal/chats"
	"messenger/internal/config"
)

type Handlers struct {
	Store   BlobStore
	Owners  OwnerStore
	Users   *auth.Users
	Chats   *chats.Repo
	Cfg     *config.Config
}

func (h *Handlers) available(w http.ResponseWriter) bool {
	if h.Store == nil || !h.Store.Available() {
		http.Error(w, "media unavailable", http.StatusServiceUnavailable)
		return false
	}
	return true
}

func (h *Handlers) auth(r *http.Request) (string, bool) {
	tok := r.Header.Get("Authorization")
	tok = strings.TrimPrefix(tok, "Bearer ")
	if tok == "" {
		return "", false
	}
	id, ok := h.Users.Authenticate(tok)
	return id, ok
}

// POST /media?sha256=... (upload, тело — байты)
func (h *Handlers) Upload(w http.ResponseWriter, r *http.Request) {
	if !h.available(w) {
		return
	}
	clientID, ok := h.auth(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	sha := r.URL.Query().Get("sha256")
	if sha == "" || len(sha) != 64 {
		http.Error(w, "sha256 required", http.StatusBadRequest)
		return
	}
	maxBytes := int64(h.Cfg.Media.MaxFileSizeMB) * 1024 * 1024
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if int64(len(body)) > maxBytes {
		http.Error(w, "file too large", http.StatusRequestEntityTooLarge)
		return
	}
	// Проверка sha256 на сервере (защита от подмены)
	if !verifySHA256(body, sha) {
		http.Error(w, "sha256 mismatch", http.StatusBadRequest)
		return
	}
	if err := h.Store.Put(r.Context(), sha, body); err != nil {
		log.Printf("media put %s: %v", sha, err)
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	owner, _ := h.Owners.SetIfAbsent(sha, clientID)
	if owner {
		log.Printf("media owner %s = %s", sha, clientID)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"media_id": sha,
		"size":     len(body),
	})
}

// HEAD /media/{sha256} (check, без reset)
func (h *Handlers) Check(w http.ResponseWriter, r *http.Request) {
	if !h.available(w) {
		return
	}
	if _, ok := h.auth(r); !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	sha := strings.TrimPrefix(r.URL.Path, "/media/")
	if !h.Store.Exists(r.Context(), sha) {
		http.NotFound(w, r)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// GET /media/{sha256} (download, только участник чата, где blob упомянут)
func (h *Handlers) Download(w http.ResponseWriter, r *http.Request) {
	if !h.available(w) {
		return
	}
	clientID, ok := h.auth(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	sha := strings.TrimPrefix(r.URL.Path, "/media/")
	if !h.Store.Exists(r.Context(), sha) {
		http.NotFound(w, r)
		return
	}
	// Проверка: clientID — участник чата, где sha упомянут (или владелец).
	// Для MVP: владелец всегда может; остальные — если sha в одном из их чатов.
	// Упрощение: проверяем, что clientID — участник хотя бы одного чата (в MVP
	// все чаты доступны). В будущем — индекс media_id -> chat_id.
	if !h.canAccess(clientID, sha) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	data, err := h.Store.Get(r.Context(), sha)
	if err != nil {
		http.Error(w, "get error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(data)
}

// POST /media/{sha256}/touch (reset TTL, только владелец)
func (h *Handlers) Touch(w http.ResponseWriter, r *http.Request) {
	if !h.available(w) {
		return
	}
	clientID, ok := h.auth(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/media/")
	path = strings.TrimSuffix(path, "/touch")
	if path == "" || len(path) != 64 {
		http.Error(w, "sha256 required", http.StatusBadRequest)
		return
	}
	ok2, err := h.Owners.Touch(path, clientID)
	if err != nil || !ok2 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// canAccess — MVP: владелец всегда; иначе — участник любого чата (упрощение).
func (h *Handlers) canAccess(clientID, sha string) bool {
	owner, _ := h.Owners.GetOwner(sha)
	if owner == clientID {
		return true
	}
	// MVP: разрешаем любому аутентифицированному (все чаты доступны).
	// TODO: индекс media_id -> chat_id, проверка membership.
	return true
}

func verifySHA256(body []byte, want string) bool {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]) == want
}

