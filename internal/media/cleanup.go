package media

import (
	"context"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"time"
)

// Cleaner — фоновая очистка blob'ов по TTL (по mtime файла).
// Метаданные (.meta) и учёт квоты живут в MemStore; janitor удаляет
// файл и запись из MemStore (которая удаляет .meta и вычитает квоту).
type Cleaner struct {
	store    BlobStore
	root     string
	ttl      time.Duration
	interval time.Duration
	mem      *MemStore
}

func NewCleaner(store BlobStore, root string, ttlHours, intervalMin int, mem *MemStore) *Cleaner {
	return &Cleaner{
		store:    store,
		root:     root,
		ttl:      time.Duration(ttlHours) * time.Hour,
		interval: time.Duration(intervalMin) * time.Minute,
		mem:      mem,
	}
}

// Run — блокирующий цикл; останавливается по ctx.Done().
// MemStore уже построен из .meta до старта (см. main), поэтому
// отдельный Reconcile не нужен.
func (c *Cleaner) Run(ctx context.Context) {
	if c.store == nil || !c.store.Available() || c.root == "" || c.ttl <= 0 {
		return
	}
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.SweepOnce(time.Now())
		}
	}
}

// SweepOnce — один проход: удаляет файлы старше TTL.
// Возвращает количество удалённых файлов и суммарный размер в байтах.
func (c *Cleaner) SweepOnce(now time.Time) (int, int64) {
	if c.store == nil || !c.store.Available() || c.root == "" || c.ttl <= 0 {
		return 0, 0
	}
	cutoff := now.Add(-c.ttl)
	var count int
	var bytes int64

	_ = filepath.WalkDir(c.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // пропускаем недоступные элементы
		}
		if d.IsDir() {
			return nil
		}
		// Пропускаем временные файлы (пишутся в Put) и .meta.
		ext := filepath.Ext(path)
		if ext == ".tmp" || ext == ".meta" {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.ModTime().After(cutoff) {
			return nil // ещё живой
		}
		sha := filepath.Base(path)
		size := info.Size()
		// Владелец и размер берём из MemStore (зеркало .meta) до удаления.
		var owner string
		if c.mem != nil {
			if m, ok := c.mem.Get(sha); ok {
				owner = m.Owner
				if m.Size > 0 {
					size = m.Size
				}
			}
		}
		if err := c.store.Delete(context.Background(), sha); err != nil {
			log.Printf("media cleanup: delete %s: %v", sha, err)
			return nil
		}
		// Удаляем .meta и вычитаем квоту из памяти.
		if c.mem != nil {
			c.mem.Remove(sha)
		}
		if owner == "" {
			log.Printf("media cleanup: orphan file %s removed", sha)
		}
		count++
		bytes += size
		return nil
	})

	if count > 0 {
		log.Printf("media cleanup: removed %d blobs (%d bytes)", count, bytes)
	}
	return count, bytes
}

// touchFile — обновляет mtime файла blob'а (продлевает жизнь при Touch).
func touchFile(root, sha string, now time.Time) error {
	p := blobPath(root, sha)
	return os.Chtimes(p, now, now)
}
