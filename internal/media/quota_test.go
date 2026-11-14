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

// memQuota — in-memory QuotaStore.
type memQuota struct{ m map[string]int64 }

func newMemQuota() *memQuota { return &memQuota{m: map[string]int64{}} }

func (q *memQuota) Add(ctx context.Context, id string, size int64) error {
	q.m[id] += size
	return nil
}
func (q *memQuota) Sub(ctx context.Context, id string, size int64) error {
	q.m[id] -= size
	if q.m[id] < 0 {
		q.m[id] = 0
	}
	return nil
}
func (q *memQuota) Get(ctx context.Context, id string) (int64, error) { return q.m[id], nil }
func (q *memQuota) Reconcile(ctx context.Context, metas map[string]BlobMeta) error {
	q.m = map[string]int64{}
	for _, m := range metas {
		if m.Owner != "" {
			q.m[m.Owner] += m.Size
		}
	}
	return nil
}

// setupFull — Handlers с дисковым .meta и in-memory квотой.
func setupFull(t *testing.T, quotaMB int, rl *ratelimit.Limiter) (*Handlers, string) {
	t.Helper()
	h, dir := setupHandlers(t)
	h.Meta = NewDiskMetaStore(filepath.Join(dir, "blobs"))
	h.Quota = newMemQuota()
	h.RL = rl
	h.Cfg.Media.QuotaMB = quotaMB
	return h, dir
}

func uploadReq(t *testing.T, h *Handlers, token string, data []byte) int {
	t.Helper()
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	req := httptest.NewRequest(http.MethodPost, "/media?sha256="+sha, strings.NewReader(string(data)))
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

// TestMetaSurvivesRedisLoss — при пустом Redis доступ восстанавливается из .meta.
func TestMetaSurvivesRedisLoss(t *testing.T) {
	h, _ := setupFull(t, 128, nil)
	sha := upload(t, h, []byte("persisted"))
	// Владелец и чат записаны в .meta.
	if _, err := h.Meta.SetOwnerIfAbsent(sha, "alice", int64(len("persisted"))); err != nil {
		t.Fatal(err)
	}
	if err := h.Meta.AddChat(sha, "c1"); err != nil {
		t.Fatal(err)
	}
	// Имитируем потерю Redis: очищаем кэш.
	h.Owners = &memOwners{m: map[string]string{}}
	h.Access = newMemAccess()

	// Владелец всё равно получает доступ.
	if code := download(t, h, "tok-a", sha); code != http.StatusOK {
		t.Fatalf("owner via meta: want 200, got %d", code)
	}
	// Участник чата c1 — тоже.
	if code := download(t, h, "tok-b", sha); code != http.StatusOK {
		t.Fatalf("member via meta: want 200, got %d", code)
	}
	// Посторонний — нет.
	if code := download(t, h, "tok-e", sha); code != http.StatusForbidden {
		t.Fatalf("stranger via meta: want 403, got %d", code)
	}
}

// TestReconcile — квота пересчитывается по .meta.
func TestReconcile(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	root := filepath.Join(dir, "blobs")
	sha1 := upload(t, h, []byte("aaaa"))
	sha2 := upload(t, h, []byte("bbbbbb"))
	_, _ = h.Meta.SetOwnerIfAbsent(sha1, "alice", 4)
	_, _ = h.Meta.SetOwnerIfAbsent(sha2, "alice", 6)

	// Счётчик «испорчен» (как после потери Redis).
	q := h.Quota.(*memQuota)
	q.m["alice"] = 999

	c := NewCleaner(h.Store, root, 72, 60, nil, nil, h.Meta, h.Quota)
	c.Reconcile(context.Background())

	if got, _ := h.Quota.Get(context.Background(), "alice"); got != 10 {
		t.Fatalf("reconcile: want 10, got %d", got)
	}
}

// TestCleanupRemovesMetaAndQuota — janitor удаляет .meta и уменьшает квоту.
func TestCleanupRemovesMetaAndQuota(t *testing.T) {
	h, dir := setupFull(t, 128, nil)
	root := filepath.Join(dir, "blobs")
	sha := upload(t, h, []byte("to-delete"))
	_, _ = h.Meta.SetOwnerIfAbsent(sha, "alice", int64(len("to-delete")))
	_ = h.Quota.Add(context.Background(), "alice", int64(len("to-delete")))

	// Состариваем файл.
	oldTime := time.Now().Add(-100 * time.Hour)
	if err := touchFile(root, sha, oldTime); err != nil {
		t.Fatal(err)
	}

	c := NewCleaner(h.Store, root, 72, 60, h.Owners, h.Access, h.Meta, h.Quota)
	if count, _ := c.SweepOnce(time.Now()); count != 1 {
		t.Fatalf("want 1 removed, got %d", count)
	}
	// .meta удалён.
	if _, ok, _ := h.Meta.Get(sha); ok {
		t.Fatal("meta should be deleted")
	}
	// Квота уменьшена.
	if got, _ := h.Quota.Get(context.Background(), "alice"); got != 0 {
		t.Fatalf("quota: want 0, got %d", got)
	}
}
