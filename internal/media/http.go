package media

import (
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
	"messenger/internal/profile"
	"messenger/internal/ratelimit"
)

type Handlers struct {
	Store BlobStore
	Mem   *MemStore // in-memory зеркало .meta (владелец, чаты, квота)
	Meta  MetaStore
	RL    *ratelimit.Limiter
	Users *auth.Users
	Chats *chats.Repo
	Cfg   *config.Config
	// Avatars — хранилище аватарок (может быть nil — аватарки отключены).
	Avatars *AvatarStore
	// Profiles — профили (для сохранения avatar_version). Может быть nil.
	Profiles *profile.Store
	// Groups — имя/аватарка групп (groups.json). Может быть nil.
	Groups *profile.Store
	// OnAvatarChanged — колбэк после смены аватарки (рассылка кадра profile).
	OnAvatarChanged func(clientID, version string)
	// OnGroupAvatarChanged — колбэк после смены аватарки группы (кадр group).
	OnGroupAvatarChanged func(chatID, version string)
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

// POST /media?sha256=<оригинал>&blob_sha256=<хэш_тела> (upload).
//
// Гибридная схема E2E-медиа:
//   - sha256 — sha256 ОРИГИНАЛА (открытого файла). Это ключ дедупа и blob_id.
//   - blob_sha256 — sha256 ТЕЛА запроса (шифротекста). Сервер проверяет
//     целостность тела по нему: если файл исказится при передаче, сервер
//     не сохранит мусор (клиент не смог бы его расшифровать).
//
// Дедуп: если blob с таким sha256 уже есть — возвращаем существующий
// media_id, новую копию не пишем. При этом сверяем blob_sha256 с тем, что
// уже сохранён в .meta: если шифротекст другой (другой ключ/IV) — 409 Conflict.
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
	blobSHA := r.URL.Query().Get("blob_sha256")
	if blobSHA == "" || len(blobSHA) != 64 {
		http.Error(w, "blob_sha256 required", http.StatusBadRequest)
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
	// Проверка целостности ТЕЛА по blob_sha256 (защита от искажения при передаче).
	if !verifySHA256(body, blobSHA) {
		http.Error(w, "blob_sha256 mismatch", http.StatusBadRequest)
		return
	}
	// Дедуп по sha256 оригинала: если blob уже есть — сверяем шифротекст.
	if h.Store.Exists(r.Context(), sha) {
		if h.Meta != nil {
			if m, ok, err := h.Meta.Get(sha); err == nil && ok && m.BlobSHA256 != "" && m.BlobSHA256 != blobSHA {
				// Тот же оригинал, но другой шифротекст — конфликт версий.
				http.Error(w, "blob conflict", http.StatusConflict)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"media_id": sha,
			"size":     len(body),
			"dedup":    true,
		})
		return
	}
	// Квота: проверяем ДО записи (blob новый — дедуп не тратит место).
	if h.Mem != nil && h.Cfg.Media.QuotaMB > 0 {
		used := h.Mem.Quota(clientID)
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
	// Метаданные на диске — источник истины; MemStore обновляется вместе с ними.
	if h.Mem != nil {
		assigned, err := h.Mem.SetOwnerIfAbsent(sha, clientID, int64(len(body)))
		if err != nil {
			log.Printf("media meta owner %s: %v", sha, err)
		} else if assigned {
			log.Printf("media owner %s = %s", sha, clientID)
		}
	}
	// Запоминаем sha256 шифротекста — для сверки при повторной загрузке.
	if h.Meta != nil {
		if err := h.Meta.SetBlobSHA256(sha, blobSHA); err != nil {
			log.Printf("media meta blob_sha256 %s: %v", sha, err)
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
	if !h.canAccess(clientID, sha) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	data, err := h.Store.Get(r.Context(), sha)
	if err != nil {
		http.Error(w, "get error", http.StatusInternalServerError)
		return
	}
	// «Кто читает — тот и продлевает»: скачивание обновляет mtime,
	// чтобы janitor не удалил файл, который ещё нужен.
	if h.Cfg != nil && h.Cfg.Media.Root != "" {
		if err := touchFile(h.Cfg.Media.Root, sha, time.Now()); err != nil {
			log.Printf("media touch on download %s: %v", sha, err)
		}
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
	if h.Mem == nil || h.Mem.Owner(path) != clientID {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	// Продлеваем жизнь файла: janitor удаляет blob'ы по mtime.
	if h.Cfg != nil && h.Cfg.Media.Root != "" {
		if err := touchFile(h.Cfg.Media.Root, path, time.Now()); err != nil {
			log.Printf("media touch %s: %v", path, err)
			http.Error(w, "touch error", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

// canAccess — владелец blob'а всегда может; остальные — если clientID
// состоит хотя бы в одном чате, где blob упомянут. Всё берётся из MemStore,
// который построен из .meta (источник истины).
func (h *Handlers) canAccess(clientID, sha string) bool {
	if h.Mem == nil {
		return false
	}
	if h.Mem.Owner(sha) == clientID {
		return true
	}
	for _, cid := range h.Mem.Chats(sha) {
		if h.Chats.IsMember(cid, clientID) {
			return true
		}
	}
	return false
}

func verifySHA256(body []byte, want string) bool {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]) == want
}

// PUT /avatar (тело — сырые байты JPEG, квадрат, ≤ 256 KB).
// Без query — аватарка пользователя: сохраняет avatar_version в профиле и
// рассылает кадр profile участникам чатов (PROTOCOL.md §4.9.6).
// С query `?chat_id=grp:...` — аватарка группы: проверяет членство, пишет
// avatar_version в groups.json и рассылает кадр group участникам группы.
func (h *Handlers) UploadAvatar(w http.ResponseWriter, r *http.Request) {
	if h.Avatars == nil {
		http.Error(w, "avatars unavailable", http.StatusServiceUnavailable)
		return
	}
	clientID, ok := h.auth(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	// chat_id != "" — загрузка аватарки группы.
	chatID := r.URL.Query().Get("chat_id")
	if chatID != "" {
		h.uploadGroupAvatar(w, r, clientID, chatID)
		return
	}
	// Rate limit: 3/мин на пользователя.
	if h.RL != nil && !h.RL.Allow(clientID, "avatar_upload") {
		http.Error(w, "too many uploads", http.StatusTooManyRequests)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxAvatarBytes+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if err := ValidateAvatar(body); err != nil {
		switch err {
		case ErrAvatarTooLarge:
			http.Error(w, "avatar too large", http.StatusRequestEntityTooLarge)
		case ErrAvatarNotSquare:
			http.Error(w, "avatar must be square", http.StatusBadRequest)
		default:
			http.Error(w, "avatar must be jpeg", http.StatusBadRequest)
		}
		return
	}
	sum := sha256.Sum256(body)
	version := hex.EncodeToString(sum[:])
	if err := h.Avatars.Put(r.Context(), version, body); err != nil {
		log.Printf("avatar put %s: %v", version, err)
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	if h.Profiles != nil {
		if err := h.Profiles.SetAvatarVersion(clientID, version); err != nil {
			log.Printf("avatar profile save %s: %v", clientID, err)
			http.Error(w, "profile save error", http.StatusInternalServerError)
			return
		}
	}
	// Рассылка кадра profile участникам чатов (вне HTTP-ответа не блокируем).
	if h.OnAvatarChanged != nil {
		h.OnAvatarChanged(clientID, version)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"avatar_version": version,
	})
}

// uploadGroupAvatar — загрузка аватарки группы (PUT /avatar?chat_id=...).
// Менять может любой участник группы; лимит — как у group_update (5/мин).
func (h *Handlers) uploadGroupAvatar(w http.ResponseWriter, r *http.Request, clientID, chatID string) {
	if h.Groups == nil || h.Chats == nil {
		http.Error(w, "groups unavailable", http.StatusServiceUnavailable)
		return
	}
	// Чат должен существовать, быть группой и содержать запрашивающего.
	chat, ok := h.Chats.Get(chatID)
	if !ok || !h.Chats.IsMember(chatID, clientID) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if !isGroupChat(chat) {
		http.Error(w, "not a group", http.StatusBadRequest)
		return
	}
	// Лимит смены аватарки группы — тот же, что у group_update.
	if h.RL != nil && !h.RL.Allow(clientID, "group_update") {
		http.Error(w, "too many uploads", http.StatusTooManyRequests)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxAvatarBytes+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if err := ValidateAvatar(body); err != nil {
		switch err {
		case ErrAvatarTooLarge:
			http.Error(w, "avatar too large", http.StatusRequestEntityTooLarge)
		case ErrAvatarNotSquare:
			http.Error(w, "avatar must be square", http.StatusBadRequest)
		default:
			http.Error(w, "avatar must be jpeg", http.StatusBadRequest)
		}
		return
	}
	sum := sha256.Sum256(body)
	version := hex.EncodeToString(sum[:])
	if err := h.Avatars.Put(r.Context(), version, body); err != nil {
		log.Printf("group avatar put %s: %v", version, err)
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	if err := h.Groups.SetAvatarVersion(chatID, version); err != nil {
		log.Printf("group avatar save %s: %v", chatID, err)
		http.Error(w, "group save error", http.StatusInternalServerError)
		return
	}
	// Рассылка кадра group участникам группы.
	if h.OnGroupAvatarChanged != nil {
		h.OnGroupAvatarChanged(chatID, version)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"avatar_version": version,
	})
}

// isGroupChat — групповой ли чат (тот же критерий, что в hub).
func isGroupChat(chat chats.Chat) bool {
	if len(chat.Members) > 2 {
		return true
	}
	return strings.HasPrefix(chat.ChatID, "grp:")
}

// GET /avatar/{sha256} — скачивание аватарки.
// Доступ: владелец версии (свой профиль) или участник общего с ним чата.
// Аватарки не регистрируются в MemStore, поэтому проверка идёт по профилям.
func (h *Handlers) DownloadAvatar(w http.ResponseWriter, r *http.Request) {
	if h.Avatars == nil {
		http.Error(w, "avatars unavailable", http.StatusServiceUnavailable)
		return
	}
	clientID, ok := h.auth(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	sha := strings.TrimPrefix(r.URL.Path, "/avatar/")
	if len(sha) != 64 {
		http.Error(w, "sha256 required", http.StatusBadRequest)
		return
	}
	if !h.Avatars.Exists(r.Context(), sha) {
		http.NotFound(w, r)
		return
	}
	if !h.canAccessAvatar(clientID, sha) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	data, err := h.Avatars.Get(r.Context(), sha)
	if err != nil {
		http.Error(w, "get error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "image/jpeg")
	_, _ = w.Write(data)
}

// canAccessAvatar — доступ к аватарке по sha256:
//   - аватарка пользователя: владелец или участник общего с ним чата;
//   - аватарка группы: любой участник этой группы.
func (h *Handlers) canAccessAvatar(clientID, sha string) bool {
	if h.Chats == nil {
		return false
	}
	// 1. Аватарка группы: ищем группу с такой версией.
	if h.Groups != nil {
		for chatID, g := range h.Groups.All() {
			if g.AvatarVersion == sha {
				if h.Chats.IsMember(chatID, clientID) {
					return true
				}
			}
		}
	}
	// 2. Аватарка пользователя: ищем владельца версии среди профилей.
	if h.Profiles == nil {
		return false
	}
	owner := ""
	for id, p := range h.Profiles.All() {
		if p.AvatarVersion == sha {
			owner = id
			break
		}
	}
	if owner == "" {
		return false
	}
	if owner == clientID {
		return true
	}
	// Общий чат: любой чат владельца, где состоит и запрашивающий.
	for _, cid := range h.Chats.ChatsFor(owner) {
		if h.Chats.IsMember(cid, clientID) {
			return true
		}
	}
	return false
}
