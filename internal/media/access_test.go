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
	"time"

	"messenger/internal/auth"
	"messenger/internal/chats"
	"messenger/internal/config"
)

// setupHandlers — готовит Handlers с временными users/chats файлами
// и MemStore поверх дискового .meta.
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

	root := filepath.Join(dir, "blobs")
	store, err := NewLocalBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	meta := NewDiskMetaStore(root)
	mem, err := NewMemStore(meta)
	if err != nil {
		t.Fatal(err)
	}

	h := &Handlers{
		Store: store,
		Mem:   mem,
		Meta:  meta,
		Users: users,
		Chats: chatsRepo,
		Cfg: &config.Config{
			Media: config.MediaConfig{
				Root:          root,
				MaxFileSizeMB: 1,
			},
		},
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
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("hello"))); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-a", sha); code != http.StatusOK {
		t.Fatalf("owner: want 200, got %d", code)
	}
}

// TestCanAccessNoIndex — посторонний без упоминания в чате получает 403.
func TestCanAccessNoIndex(t *testing.T) {
	h, _ := setupHandlers(t)
	sha := upload(t, h, []byte("secret"))
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("secret"))); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-e", sha); code != http.StatusForbidden {
		t.Fatalf("stranger: want 403, got %d", code)
	}
}

// TestCanAccessMultiChat — участник любого чата, где упомянут blob, имеет доступ.
func TestCanAccessMultiChat(t *testing.T) {
	h, _ := setupHandlers(t)
	sha := upload(t, h, []byte("shared"))
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("shared"))); err != nil {
		t.Fatal(err)
	}
	// blob упомянут в c1 (alice+bob) и c2 (alice+eve).
	if err := h.Mem.AddChat(sha, "c1"); err != nil {
		t.Fatal(err)
	}
	if err := h.Mem.AddChat(sha, "c2"); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-b", sha); code != http.StatusOK {
		t.Fatalf("bob (c1): want 200, got %d", code)
	}
	if code := download(t, h, "tok-e", sha); code != http.StatusOK {
		t.Fatalf("eve (c2): want 200, got %d", code)
	}
}

// TestDownloadTouches — скачивание продлевает жизнь файла (mtime).
func TestDownloadTouches(t *testing.T) {
	h, dir := setupHandlers(t)
	sha := upload(t, h, []byte("read-me"))
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("read-me"))); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "blobs")
	// Состариваем файл на 100 часов.
	old := time.Now().Add(-100 * time.Hour)
	if err := touchFile(root, sha, old); err != nil {
		t.Fatal(err)
	}
	if code := download(t, h, "tok-a", sha); code != http.StatusOK {
		t.Fatalf("download: want 200, got %d", code)
	}
	info, err := os.Stat(blobPath(root, sha))
	if err != nil {
		t.Fatal(err)
	}
	if info.ModTime().Before(time.Now().Add(-time.Hour)) {
		t.Fatal("download should refresh mtime")
	}
}
