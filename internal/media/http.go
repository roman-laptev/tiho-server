package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"messenger/internal/auth"
	"messenger/internal/chats"
	"messenger/internal/config"
	"messenger/internal/ratelimit"
)

type Handlers struct {
	Store  BlobStore
	Owners OwnerStore
	Access AccessStore
	Meta   MetaStore
	Quota  QuotaStore
	RL     *ratelimit.Limiter
	Users  *auth.Users
	Chats  *chats.Repo
	Cfg    *config.Config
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
	// Rate limit: media.rate_per_min загрузок в минуту на пользователя.
	if h.RL != nil && !h.RL.Allow(clientID, "media_upload") {
		http.Error(w, "too many uploads", http.StatusTooManyRequests)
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
	// Квота: проверяем ДО записи, но только если blob новый (дедуп не тратит место).
	// Владелец определяется по .meta на диске (источник истины).
	isNew := !h.Store.Exists(r.Context(), sha)
	if isNew && h.Quota != nil && h.Cfg.Media.QuotaMB > 0 {
		used, err := h.Quota.Get(r.Context(), clientID)
		if err != nil {
			log.Printf("media quota get %s: %v", clientID, err)
		}
		limit := int64(h.Cfg.Media.QuotaMB) * 1024 * 1024
		if used+int64(len(body)) > limit {
			http.Error(w, "quota exceeded", http.StatusInsufficientStorage)
			return
		}
	}
	if err := h.Store.Put(r.Context(), sha, body); err != nil {
		log.Printf("media put %s: %v", sha, err)
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	// Метаданные на диске — источник истины (переживают потерю Redis).
	if h.Meta != nil {
		if _, err := h.Meta.SetOwnerIfAbsent(sha, clientID, int64(len(body))); err != nil {
			log.Printf("media meta owner %s: %v", sha, err)
		}
	}
	owner, _ := h.Owners.SetIfAbsent(sha, clientID)
	if owner {
		log.Printf("media owner %s = %s", sha, clientID)
		// Учитываем занятое место только за новый blob.
		if isNew && h.Quota != nil {
			if err := h.Quota.Add(r.Context(), clientID, int64(len(body))); err != nil {
				log.Printf("media quota add %s: %v", clientID, err)
			}
		}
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
	// Проверка: clientID — владелец blob'а или участник чата, где он упомянут.
	if !h.canAccess(r.Context(), clientID, sha) {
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
	// Продлеваем жизнь файла: janitor удаляет blob'ы по mtime.
	if h.Cfg != nil && h.Cfg.Media.Root != "" {
		if err := touchFile(h.Cfg.Media.Root, path, time.Now()); err != nil {
			log.Printf("media touch %s: %v", path, err)
		}
	}
	w.WriteHeader(http.StatusOK)
}

// canAccess — владелец blob'а всегда может; остальные — если clientID
// состоит хотя бы в одном чате, где blob упомянут (индекс media_chats:{sha}).
// Blob хранится один раз по sha256, но может быть отправлен в несколько чатов.
func (h *Handlers) canAccess(ctx context.Context, clientID, sha string) bool {
	// 1. Быстрый путь — Redis-кэш.
	owner, _ := h.Owners.GetOwner(sha)
	if owner == clientID {
		return true
	}
	var chatIDs []string
	if h.Access != nil {
		chatIDs, _ = h.Access.Chats(ctx, sha)
	}
	for _, cid := range chatIDs {
		if h.Chats.IsMember(cid, clientID) {
			return true
		}
	}
	// 2. Fallback — .meta на диске (источник истины при потере Redis).
	if h.Meta != nil {
		if m, ok, err := h.Meta.Get(sha); err == nil && ok {
			if m.Owner == clientID {
				return true
			}
			for _, cid := range m.Chats {
				if h.Chats.IsMember(cid, clientID) {
					return true
				}
			}
		}
	}
	return false
}

func verifySHA256(body []byte, want string) bool {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]) == want
}
