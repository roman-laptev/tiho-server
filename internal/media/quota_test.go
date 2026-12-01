package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"messenger/internal/ratelimit"
)

// setupFull — Handlers с дисковым .meta, MemStore и квотой.
func setupFull(t *testing.T, quotaMB int, rl *ratelimit.Limiter) (*Handlers, string) {
	t.Helper()
	h, dir := setupHandlers(t)
	h.RL = rl
	h.Cfg.Media.QuotaMB = quotaMB
	return h, dir
}

func uploadReq(t *testing.T, h *Handlers, token string, data []byte) int {
	t.Helper()
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	// В тестах квоты тело = данные, поэтому sha256 оригинала и blob_sha256
	// (хэш тела) совпадают — это допустимый частный случай гибридной схемы.
	req := httptest.NewRequest(http.MethodPost, "/media?sha256="+sha+"&blob_sha256="+sha, strings.NewReader(string(data)))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.Upload(rec, req)
	return rec.Code
}

// TestUploadQuota — при превышении квоты upload отклоняется 507.
func TestUploadQuota(t *testing.T) {
	// Квота 1 MB.
	h, _ := setupFull(t, 1, nil)
	big := make([]byte, 700*1024)
	if code := uploadReq(t, h, "tok-a", big); code != http.StatusOK {
		t.Fatalf("first upload: want 200, got %d", code)
	}
	// Второй файл (другие байты) превысит 1 MB.
	big2 := make([]byte, 700*1024)
	for i := range big2 {
		big2[i] = 1
	}
	if code := uploadReq(t, h, "tok-a", big2); code != http.StatusInsufficientStorage {
		t.Fatalf("quota exceeded: want 507, got %d", code)
	}
	// Другой пользователь не затронут.
	if code := uploadReq(t, h, "tok-b", big2); code != http.StatusOK {
		t.Fatalf("other user: want 200, got %d", code)
	}
}

// TestUploadDedupNoQuota — повторная загрузка того же blob'а не тратит квоту.
func TestUploadDedupNoQuota(t *testing.T) {
	h, _ := setupFull(t, 1, nil)
	data := make([]byte, 700*1024)
	if code := uploadReq(t, h, "tok-a", data); code != http.StatusOK {
		t.Fatalf("first: want 200, got %d", code)
	}
	// Тот же файл повторно — дедуп, квота не растёт.
	if code := uploadReq(t, h, "tok-a", data); code != http.StatusOK {
		t.Fatalf("dedup: want 200, got %d", code)
	}
	if got := h.Mem.Quota("alice"); got != int64(len(data)) {
		t.Fatalf("quota after dedup: want %d, got %d", len(data), got)
	}
}

// TestUploadRateLimit — превышение rate_per_min даёт 429.
func TestUploadRateLimit(t *testing.T) {
	rl := ratelimit.New(ratelimit.Config{MediaPerMin: 2, MediaBurst: 2})
	h, _ := setupFull(t, 128, rl)
	// Первые две загрузки проходят.
	for i := 0; i < 2; i++ {
		data := []byte{byte(i), 'x'}
		if code := uploadReq(t, h, "tok-a", data); code != http.StatusOK {
			t.Fatalf("upload %d: want 200, got %d", i, code)
		}
	}
	// Третья — 429.
	if code := uploadReq(t, h, "tok-a", []byte("third")); code != http.StatusTooManyRequests {
		t.Fatalf("rate limit: want 429, got %d", code)
	}
}

// TestRestartRebuildsFromDisk — после «рестарта» MemStore строится из .meta:
// владелец, чаты и квота восстанавливаются без Redis.
func TestRestartRebuildsFromDisk(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	sha := upload(t, h, []byte("persisted"))
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("persisted"))); err != nil {
		t.Fatal(err)
	}
	if err := h.Mem.AddChat(sha, "c1"); err != nil {
		t.Fatal(err)
	}

	// «Рестарт»: новый MemStore из того же .meta.
	root := filepath.Join(dir, "blobs")
	mem2, err := NewMemStore(NewDiskMetaStore(root))
	if err != nil {
		t.Fatal(err)
	}
	if got := mem2.Owner(sha); got != "alice" {
		t.Fatalf("owner after restart: want alice, got %q", got)
	}
	if chats := mem2.Chats(sha); len(chats) != 1 || chats[0] != "c1" {
		t.Fatalf("chats after restart: want [c1], got %v", chats)
	}
	if got := mem2.Quota("alice"); got != int64(len("persisted")) {
		t.Fatalf("quota after restart: want %d, got %d", len("persisted"), got)
	}

	// Доступ через новый MemStore работает.
	h.Mem = mem2
	if code := download(t, h, "tok-a", sha); code != http.StatusOK {
		t.Fatalf("owner via rebuilt mem: want 200, got %d", code)
	}
	if code := download(t, h, "tok-b", sha); code != http.StatusOK {
		t.Fatalf("member via rebuilt mem: want 200, got %d", code)
	}
	if code := download(t, h, "tok-e", sha); code != http.StatusForbidden {
		t.Fatalf("stranger via rebuilt mem: want 403, got %d", code)
	}
}

// TestCleanupRemovesMetaAndQuota — janitor удаляет .meta и уменьшает квоту.
func TestCleanupRemovesMetaAndQuota(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	root := filepath.Join(dir, "blobs")
	sha := upload(t, h, []byte("to-delete"))
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "alice", int64(len("to-delete"))); err != nil {
		t.Fatal(err)
	}

	// Состариваем файл.
	oldTime := time.Now().Add(-100 * time.Hour)
	if err := touchFile(root, sha, oldTime); err != nil {
		t.Fatal(err)
	}

	c := NewCleaner(h.Store, root, 72, 60, h.Mem)
	if count, _ := c.SweepOnce(time.Now()); count != 1 {
		t.Fatalf("want 1 removed, got %d", count)
	}
	// .meta удалён.
	if _, ok, _ := h.Meta.Get(sha); ok {
		t.Fatal("meta should be deleted")
	}
	// Квота уменьшена.
	if got := h.Mem.Quota("alice"); got != 0 {
		t.Fatalf("quota: want 0, got %d", got)
	}
	// Blob'а нет в памяти.
	if _, ok := h.Mem.Get(sha); ok {
		t.Fatal("blob should be removed from mem")
	}
}

// TestRepairOrphans — при старте: файл без .meta получает .meta,
// .meta без файла удаляется.
func TestRepairOrphans(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	root := filepath.Join(dir, "blobs")

	// Файл без .meta.
	orphanSha := upload(t, h, []byte("no-meta"))
	// .meta без файла.
	ghostSha := strings.Repeat("a", 64)
	if err := h.Meta.Put(ghostSha, BlobMeta{Owner: "alice", Size: 10}); err != nil {
		t.Fatal(err)
	}

	diskMeta := NewDiskMetaStore(root)
	files, metas, err := diskMeta.Repair()
	if err != nil {
		t.Fatal(err)
	}
	if files != 1 {
		t.Fatalf("orphan files: want 1, got %d", files)
	}
	if metas != 1 {
		t.Fatalf("orphan metas: want 1, got %d", metas)
	}
	// У файла появился .meta с пустым владельцем.
	m, ok, err := diskMeta.Get(orphanSha)
	if err != nil || !ok {
		t.Fatalf("orphan file should get meta: ok=%v err=%v", ok, err)
	}
	if m.Owner != "" {
		t.Fatalf("orphan owner: want empty, got %q", m.Owner)
	}
	// .meta без файла удалён.
	if _, ok, _ := diskMeta.Get(ghostSha); ok {
		t.Fatal("ghost meta should be deleted")
	}
}

// TestCleanupRemovesOrphanFile — файл с пустым владельцем удаляется по TTL.
func TestCleanupRemovesOrphanFile(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	root := filepath.Join(dir, "blobs")
	sha := upload(t, h, []byte("orphan"))
	// .meta с пустым владельцем (как после Repair).
	if _, err := h.Mem.SetOwnerIfAbsent(sha, "", int64(len("orphan"))); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-100 * time.Hour)
	if err := touchFile(root, sha, oldTime); err != nil {
		t.Fatal(err)
	}
	c := NewCleaner(h.Store, root, 72, 60, h.Mem)
	if count, _ := c.SweepOnce(time.Now()); count != 1 {
		t.Fatalf("want 1 removed, got %d", count)
	}
	if h.Store.Exists(context.Background(), sha) {
		t.Fatal("orphan file should be deleted")
	}
}
