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
// Redis-ключи (media_owner, media_chats) истекают сами, но файлы на диске
// нужно удалять отдельно — иначе диск растёт бесконечно.
type Cleaner struct {
	store    BlobStore
	root     string
	ttl      time.Duration
	interval time.Duration
	owners   OwnerStore
	access   AccessStore
	meta     MetaStore
	quota    QuotaStore
}

func NewCleaner(store BlobStore, root string, ttlHours, intervalMin int, owners OwnerStore, access AccessStore, meta MetaStore, quota QuotaStore) *Cleaner {
	return &Cleaner{
		store:    store,
		root:     root,
		ttl:      time.Duration(ttlHours) * time.Hour,
		interval: time.Duration(intervalMin) * time.Minute,
		owners:   owners,
		access:   access,
		meta:     meta,
		quota:    quota,
	}
}

// Reconcile — пересчёт квоты по .meta на диске (вызывается при старте).
// Redis-счётчики становятся производными от фактического состояния диска.
func (c *Cleaner) Reconcile(ctx context.Context) {
	if c.meta == nil || c.quota == nil {
		return
	}
	metas, err := c.meta.List()
	if err != nil {
		log.Printf("media reconcile: list meta: %v", err)
		return
	}
	if err := c.quota.Reconcile(ctx, metas); err != nil {
		log.Printf("media reconcile: %v", err)
		return
	}
	log.Printf("media reconcile: %d blobs", len(metas))
}

// Run — блокирующий цикл; останавливается по ctx.Done().
func (c *Cleaner) Run(ctx context.Context) {
	if c.store == nil || !c.store.Available() || c.root == "" || c.ttl <= 0 {
		return
	}
	// Пересчёт квоты по диску до первого прохода очистки.
	c.Reconcile(ctx)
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
		// Пропускаем временные файлы (пишутся в Put).
		if filepath.Ext(path) == ".tmp" {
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
		// Владелец и размер берём из .meta (источник истины) до удаления.
		var owner string
		if c.meta != nil {
			if m, ok, err := c.meta.Get(sha); err == nil && ok {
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
		// Удаляем метаданные вместе с blob'ом.
		if c.meta != nil {
			_ = c.meta.Delete(sha)
		}
		// Чистим Redis-ключи, чтобы не оставалось «сирот».
		if c.owners != nil {
			_ = c.owners.Delete(sha)
		}
		if c.access != nil {
			_ = c.access.Delete(context.Background(), sha)
		}
		// Освобождаем место в квоте владельца.
		if owner != "" && c.quota != nil {
			_ = c.quota.Sub(context.Background(), owner, size)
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
