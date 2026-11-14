package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"messenger/internal/auth"
	"messenger/internal/chats"
	"messenger/internal/config"

	"github.com/redis/go-redis/v9"
)

// memAccess — in-memory реализация AccessStore для тестов.
type memAccess struct {
	m map[string]map[string]bool
}

func newMemAccess() *memAccess { return &memAccess{m: map[string]map[string]bool{}} }

func (a *memAccess) AddChat(ctx context.Context, sha, chatID string) error {
	if a.m[sha] == nil {
		a.m[sha] = map[string]bool{}
	}
	a.m[sha][chatID] = true
	return nil
}

func (a *memAccess) Chats(ctx context.Context, sha string) ([]string, error) {
	out := make([]string, 0, len(a.m[sha]))
	for c := range a.m[sha] {
		out = append(out, c)
	}
	return out, nil
}

func (a *memAccess) Delete(ctx context.Context, sha string) error {
	delete(a.m, sha)
	return nil
}

// memOwners — in-memory OwnerStore.
type memOwners struct{ m map[string]string }

func (o *memOwners) SetIfAbsent(sha, clientID string) (bool, error) {
	if _, ok := o.m[sha]; ok {
		return false, nil
	}
	o.m[sha] = clientID
	return true, nil
}
func (o *memOwners) GetOwner(sha string) (string, error) { return o.m[sha], nil }
func (o *memOwners) Touch(sha, clientID string) (bool, error) {
	return o.m[sha] == clientID, nil
}
func (o *memOwners) Delete(sha string) error {
	delete(o.m, sha)
	return nil
}

// setupHandlers — готовит Handlers с временными users/chats файлами.
func setupHandlers(t *testing.T) (*Handlers, string) {
	t.Helper()
	dir := t.TempDir()

	usersPath := filepath.Join(dir, "users.json")
	usersJSON := `[{"client_id":"alice","secret":"tok-a"},{"client_id":"bob","secret":"tok-b"},{"client_id":"eve","secret":"tok-e"}]`
	if err := os.WriteFile(usersPath, []byte(usersJSON), 0644); err != nil {
		t.Fatal(err)
	}
	users, err := auth.LoadUsers(usersPath)
	if err != nil {
		t.Fatal(err)
	}

	chatsPath := filepath.Join(dir, "chats.json")
	// alice+bob в чате c1; alice+eve в чате c2.
	chatsJSON := `[{"chat_id":"c1","members":["alice","bob"]},{"chat_id":"c2","members":["alice","eve"]}]`
	if err := os.WriteFile(chatsPath, []byte(chatsJSON), 0644); err != nil {
		t.Fatal(err)
	}
	chatsRepo, err := chats.Load(chatsPath)
	if err != nil {
		t.Fatal(err)
	}

	store, err := NewLocalBlobStore(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}

	h := &Handlers{
		Store:  store,
		Owners: &memOwners{m: map[string]string{}},
		Access: newMemAccess(),
		Users:  users,
		Chats:  chatsRepo,
		Cfg:    &config.Config{Media: config.MediaConfig{MaxFileSizeMB: 1}},
	}
	return h, dir
}

// upload — кладёт blob в хранилище и возвращает его sha256.
func upload(t *testing.T, h *Handlers, data []byte) string {
	t.Helper()
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	if err := h.Store.Put(context.Background(), sha, data); err != nil {
		t.Fatal(err)
	}
	return sha
}

func download(t *testing.T, h *Handlers, token, sha string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/media/"+sha, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.Download(rec, req)
	return rec.Code
}

// TestCanAccessOwner — владелец скачивает свой blob без индекса чатов.
func TestCanAccessOwner(t *testing.T) {
	h, _ := setupHandlers(t)
	sha := upload(t, h, []byte("hello"))
	if _, err := h.Owners.SetIfAbsent(sha, "alice"); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-a", sha); code != http.StatusOK {
		t.Fatalf("owner: want 200, got %d", code)
	}
}

// TestCanAccessNoIndex — blob без индекса чатов: посторонний получает 403.
func TestCanAccessNoIndex(t *testing.T) {
	h, _ := setupHandlers(t)
	sha := upload(t, h, []byte("secret"))
	if _, err := h.Owners.SetIfAbsent(sha, "alice"); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-b", sha); code != http.StatusForbidden {
		t.Fatalf("no index: want 403, got %d", code)
	}
}

// TestCanAccessMultiChat — один blob в двух чатах: участники обоих чатов
// скачивают, посторонний — нет. Blob при этом хранится один раз.
func TestCanAccessMultiChat(t *testing.T) {
	h, _ := setupHandlers(t)
	sha := upload(t, h, []byte("shared-file"))
	if _, err := h.Owners.SetIfAbsent(sha, "alice"); err != nil {
		t.Fatal(err)
	}
	// Файл отправлен в c1 и c2.
	_ = h.Access.AddChat(context.Background(), sha, "c1")
	_ = h.Access.AddChat(context.Background(), sha, "c2")

	if code := download(t, h, "tok-b", sha); code != http.StatusOK {
		t.Fatalf("bob (c1): want 200, got %d", code)
	}
	if code := download(t, h, "tok-e", sha); code != http.StatusOK {
		t.Fatalf("eve (c2): want 200, got %d", code)
	}
	// Неизвестный токен — 401.
	if code := download(t, h, "tok-x", sha); code != http.StatusUnauthorized {
		t.Fatalf("unknown token: want 401, got %d", code)
	}
}

// TestAccessStoreRedis — проверка Redis-реализации (скипается без Redis).
func TestAccessStoreRedis(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skip("redis unavailable:", err)
	}
	defer rdb.Close()
	s := NewRedisAccessStore(rdb, 1)
	sha := "deadbeef"
	_ = rdb.Del(ctx, accessKey(sha))
	if err := s.AddChat(ctx, sha, "c1"); err != nil {
		t.Fatal(err)
	}
	if err := s.AddChat(ctx, sha, "c2"); err != nil {
		t.Fatal(err)
	}
	// Повторное добавление не дублирует.
	if err := s.AddChat(ctx, sha, "c1"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Chats(ctx, sha)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 chats, got %v", got)
	}
	_ = rdb.Del(ctx, accessKey(sha))
}
