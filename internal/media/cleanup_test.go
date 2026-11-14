package media

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestCleanerSweep — janitor удаляет только файлы старше TTL,
// свежие и .tmp не трогает, Redis-ключи чистит.
func TestCleanerSweep(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "blobs")
	store, err := NewLocalBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	owners := &memOwners{m: map[string]string{}}
	access := newMemAccess()

	// Старый blob (старше TTL).
	oldSha := upload(t, &Handlers{Store: store}, []byte("old"))
	// Свежий blob.
	newSha := upload(t, &Handlers{Store: store}, []byte("new"))

	// Владелец и индекс для старого blob'а.
	_, _ = owners.SetIfAbsent(oldSha, "alice")
	_ = access.AddChat(context.Background(), oldSha, "c1")

	// Состариваем старый файл на 100 часов.
	oldTime := time.Now().Add(-100 * time.Hour)
	if err := os.Chtimes(blobPath(root, oldSha), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	c := NewCleaner(store, root, 72, 60, owners, access, nil, nil)
	count, bytes := c.SweepOnce(time.Now())
	if count != 1 {
		t.Fatalf("want 1 removed, got %d", count)
	}
	if bytes != int64(len("old")) {
		t.Fatalf("want %d bytes, got %d", len("old"), bytes)
	}

	// Старый удалён, свежий на месте.
	if store.Exists(context.Background(), oldSha) {
		t.Fatal("old blob should be deleted")
	}
	if !store.Exists(context.Background(), newSha) {
		t.Fatal("new blob should remain")
	}
	// Redis-ключи старого blob'а очищены.
	if owner, _ := owners.GetOwner(oldSha); owner != "" {
		t.Fatalf("owner should be deleted, got %q", owner)
	}
	if chats, _ := access.Chats(context.Background(), oldSha); len(chats) != 0 {
		t.Fatalf("access index should be deleted, got %v", chats)
	}
}

// TestCleanerSkipsTmp — временные .tmp файлы не удаляются.
func TestCleanerSkipsTmp(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "blobs")
	store, err := NewLocalBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	tmpPath := filepath.Join(root, "ab", "cd", "abcdef.tmp")
	if err := os.MkdirAll(filepath.Dir(tmpPath), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmpPath, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-100 * time.Hour)
	_ = os.Chtimes(tmpPath, oldTime, oldTime)

	c := NewCleaner(store, root, 72, 60, nil, nil, nil, nil)
	if count, _ := c.SweepOnce(time.Now()); count != 0 {
		t.Fatalf("want 0 removed, got %d", count)
	}
	if _, err := os.Stat(tmpPath); err != nil {
		t.Fatal(".tmp file should remain")
	}
}

// TestTouchExtendsLife — Touch обновляет mtime, и janitor не удаляет файл.
func TestTouchExtendsLife(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "blobs")
	store, err := NewLocalBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	sha := upload(t, &Handlers{Store: store}, []byte("keep-me"))

	// Состариваем файл.
	oldTime := time.Now().Add(-100 * time.Hour)
	if err := os.Chtimes(blobPath(root, sha), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	// Touch продлевает жизнь.
	if err := touchFile(root, sha, time.Now()); err != nil {
		t.Fatal(err)
	}

	c := NewCleaner(store, root, 72, 60, nil, nil, nil, nil)
	if count, _ := c.SweepOnce(time.Now()); count != 0 {
		t.Fatalf("want 0 removed after touch, got %d", count)
	}
	if !store.Exists(context.Background(), sha) {
		t.Fatal("blob should remain after touch")
	}
}
