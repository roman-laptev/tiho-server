package media

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// BlobMeta — метаданные blob'а, хранящиеся на диске рядом с файлом.
// Это ЕДИНСТВЕННЫЙ ИСТОЧНИК ИСТИНЫ: владелец, список чатов и размер.
// Redis в медиа-слое не участвует; при старте MemStore строится из .meta,
// поэтому доступ и учёт квоты переживают рестарт сервера.
type BlobMeta struct {
	Owner   string   `json:"owner"`
	Size    int64    `json:"size"`
	Chats   []string `json:"chats"`
	Created int64    `json:"created"` // unix ms
	// BlobSHA256 — sha256 зашифрованного тела (шифротекста), которое лежит
	// на диске. Ключ blob'а (имя файла) — sha256 ОРИГИНАЛА (для дедупа),
	// а это поле позволяет проверить, что при повторной загрузке того же
	// оригинала пришёл тот же шифротекст (иначе — 409 Conflict).
	BlobSHA256 string `json:"blob_sha256,omitempty"`
}

// MetaStore — хранилище метаданных blob'ов на диске.
type MetaStore interface {
	// Get читает метаданные; ok=false, если файла нет.
	Get(sha256 string) (BlobMeta, bool, error)
	// Put атомарно записывает метаданные (tmp + rename).
	Put(sha256 string, m BlobMeta) error
	// SetOwnerIfAbsent атомарно назначает владельца, если его ещё нет.
	// Возвращает true, если владелец назначен этим вызовом.
	SetOwnerIfAbsent(sha256, clientID string, size int64) (bool, error)
	// AddChat добавляет чат в список (идемпотентно).
	AddChat(sha256, chatID string) error
	// SetBlobSHA256 записывает sha256 зашифрованного тела (шифротекста).
	// Используется при загрузке, чтобы при повторной загрузке того же
	// оригинала проверить совпадение шифротекста (иначе — 409 Conflict).
	SetBlobSHA256(sha256, blobSHA256 string) error
	// Delete удаляет метаданные.
	Delete(sha256 string) error
	// List обходит все метаданные (для построения MemStore при старте).
	// Ошибка обхода пробрасывается: вызывающий не должен принимать
	// «пустой список» за «на диске ничего нет».
	List() (map[string]BlobMeta, error)
}

// DiskMetaStore — реализация на файловой системе: root/ab/cd/<sha>.meta.
type DiskMetaStore struct {
	root string
	mu   sync.Mutex // сериализует read-modify-write одного процесса
}

func NewDiskMetaStore(root string) *DiskMetaStore {
	return &DiskMetaStore{root: root}
}

func metaPath(root, sha string) string {
	return blobPath(root, sha) + ".meta"
}

func (s *DiskMetaStore) Get(sha256 string) (BlobMeta, bool, error) {
	b, err := os.ReadFile(metaPath(s.root, sha256))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return BlobMeta{}, false, nil
		}
		return BlobMeta{}, false, err
	}
	var m BlobMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return BlobMeta{}, false, err
	}
	return m, true, nil
}

func (s *DiskMetaStore) Put(sha256 string, m BlobMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(sha256, m)
}

func (s *DiskMetaStore) putLocked(sha256 string, m BlobMeta) error {
	p := metaPath(s.root, sha256)
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, b, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func (s *DiskMetaStore) SetOwnerIfAbsent(sha256, clientID string, size int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok, err := s.Get(sha256)
	if err != nil {
		return false, err
	}
	if ok && m.Owner != "" {
		return false, nil // владелец уже есть
	}
	m.Owner = clientID
	if m.Size == 0 {
		m.Size = size
	}
	if m.Created == 0 {
		m.Created = time.Now().UnixMilli()
	}
	if err := s.putLocked(sha256, m); err != nil {
		return false, err
	}
	return true, nil
}

func (s *DiskMetaStore) AddChat(sha256, chatID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok, err := s.Get(sha256)
	if err != nil {
		return err
	}
	if !ok {
		// .meta ещё нет (например, файл появился без метаданных) —
		// создаём запись с пустым владельцем: janitor удалит её по TTL.
		m.Created = time.Now().UnixMilli()
	}
	for _, c := range m.Chats {
		if c == chatID {
			return nil // уже есть
		}
	}
	m.Chats = append(m.Chats, chatID)
	return s.putLocked(sha256, m)
}

// SetBlobSHA256 записывает sha256 шифротекста в .meta (создаёт запись,
// если её ещё нет). Идемпотентно: повторная запись того же значения — no-op.
func (s *DiskMetaStore) SetBlobSHA256(sha256, blobSHA256 string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok, err := s.Get(sha256)
	if err != nil {
		return err
	}
	if ok && m.BlobSHA256 == blobSHA256 {
		return nil // уже записано
	}
	if !ok {
		m.Created = time.Now().UnixMilli()
	}
	m.BlobSHA256 = blobSHA256
	return s.putLocked(sha256, m)
}

func (s *DiskMetaStore) Delete(sha256 string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(metaPath(s.root, sha256))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *DiskMetaStore) List() (map[string]BlobMeta, error) {
	out := map[string]BlobMeta{}
	err := filepath.WalkDir(s.root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			// Ошибку обхода корня пробрасываем: пустой результат
			// нельзя трактовать как «на диске нет blob'ов».
			if path == s.root {
				return err
			}
			return nil // недоступный подкаталог пропускаем
		}
		if d.IsDir() {
			return nil
		}
		if filepath.Ext(path) != ".meta" {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		var m BlobMeta
		if err := json.Unmarshal(b, &m); err != nil {
			return nil
		}
		sha := filepath.Base(path)
		sha = sha[:len(sha)-len(".meta")]
		out[sha] = m
		return nil
	})
	return out, err
}

// Repair — сверка диска при старте (синхронно, до построения MemStore).
//   - файл без .meta → создаём .meta с пустым владельцем (janitor уберёт по TTL);
//   - .meta без файла → удаляем .meta (метаданные без данных бесполезны).
//
// Возвращает количество исправленных записей каждого типа.
func (s *DiskMetaStore) Repair() (orphanFiles, orphanMetas int, err error) {
	metas, err := s.List()
	if err != nil {
		return 0, 0, err
	}
	seen := make(map[string]bool, len(metas))
	walkErr := filepath.WalkDir(s.root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if path == s.root {
				return err
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		ext := filepath.Ext(path)
		if ext == ".tmp" {
			return nil // недописанные файлы не трогаем
		}
		base := filepath.Base(path)
		if ext == ".meta" {
			sha := base[:len(base)-len(".meta")]
			seen[sha] = true
			if _, statErr := os.Stat(blobPath(s.root, sha)); os.IsNotExist(statErr) {
				if delErr := s.Delete(sha); delErr == nil {
					orphanMetas++
				}
			}
			return nil
		}
		// Обычный blob: если .meta нет — создаём с пустым владельцем.
		if _, ok := metas[base]; !ok {
			info, statErr := d.Info()
			if statErr != nil {
				return nil
			}
			if _, putErr := s.SetOwnerIfAbsent(base, "", info.Size()); putErr == nil {
				orphanFiles++
			}
		}
		return nil
	})
	return orphanFiles, orphanMetas, walkErr
}

// NoopMetaStore — деградация (media.root недоступен).
type NoopMetaStore struct{}

func NewNoopMetaStore() *NoopMetaStore { return &NoopMetaStore{} }

func (n *NoopMetaStore) Get(sha256 string) (BlobMeta, bool, error) {
	return BlobMeta{}, false, nil
}
func (n *NoopMetaStore) Put(sha256 string, m BlobMeta) error { return nil }
func (n *NoopMetaStore) SetOwnerIfAbsent(sha256, clientID string, size int64) (bool, error) {
	return false, nil
}
func (n *NoopMetaStore) AddChat(sha256, chatID string) error { return nil }
func (n *NoopMetaStore) SetBlobSHA256(sha256, blobSHA256 string) error {
	return nil
}
func (n *NoopMetaStore) Delete(sha256 string) error         { return nil }
func (n *NoopMetaStore) List() (map[string]BlobMeta, error) { return map[string]BlobMeta{}, nil }
func (n *NoopMetaStore) Repair() (int, int, error)          { return 0, 0, nil }
