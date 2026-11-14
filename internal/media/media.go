package media

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var ErrUnavailable = errors.New("media unavailable")

// BlobStore — хранилище E2E-шифрованных blob'ов (локальный диск).
type BlobStore interface {
	Available() bool
	Put(ctx context.Context, sha256 string, data []byte) error
	Get(ctx context.Context, sha256 string) ([]byte, error)
	Exists(ctx context.Context, sha256 string) bool
	Delete(ctx context.Context, sha256 string) error
}

// LocalBlobStore — файловая система. Ключ — sha256 (контент-адресуемый).
// Дедуп: если файл уже есть (тот же sha256) — Put no-op.
// Иерархия: root/ab/cd/abcdef... (2+2 символа для распределения).
type LocalBlobStore struct {
	root string
}

func NewLocalBlobStore(root string) (*LocalBlobStore, error) {
	if root == "" {
		return nil, fmt.Errorf("media.root is empty")
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, fmt.Errorf("mkdir %s: %w", root, err)
	}
	return &LocalBlobStore{root: root}, nil
}

func (s *LocalBlobStore) Available() bool { return true }

func (s *LocalBlobStore) path(sha256 string) string {
	return blobPath(s.root, sha256)
}

// blobPath — путь к blob'у по sha256 (та же иерархия, что в LocalBlobStore).
func blobPath(root, sha256 string) string {
	if len(sha256) < 4 {
		return filepath.Join(root, sha256)
	}
	return filepath.Join(root, sha256[:2], sha256[2:4], sha256)
}

func (s *LocalBlobStore) Put(ctx context.Context, sha256 string, data []byte) error {
	p := s.path(sha256)
	if _, err := os.Stat(p); err == nil {
		return nil // дедуп: файл уже есть
	}
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		return fmt.Errorf("mkdir %s: %w", filepath.Dir(p), err)
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename %s: %w", p, err)
	}
	return nil
}

func (s *LocalBlobStore) Get(ctx context.Context, sha256 string) ([]byte, error) {
	data, err := os.ReadFile(s.path(sha256))
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (s *LocalBlobStore) Exists(ctx context.Context, sha256 string) bool {
	_, err := os.Stat(s.path(sha256))
	return err == nil
}

func (s *LocalBlobStore) Delete(ctx context.Context, sha256 string) error {
	err := os.Remove(s.path(sha256))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// NoopBlobStore — деградация (media.root недоступен).
type NoopBlobStore struct{}

func NewNoopBlobStore() *NoopBlobStore { return &NoopBlobStore{} }

func (n *NoopBlobStore) Available() bool { return false }

func (n *NoopBlobStore) Put(ctx context.Context, sha256 string, data []byte) error {
	return ErrUnavailable
}

func (n *NoopBlobStore) Get(ctx context.Context, sha256 string) ([]byte, error) {
	return nil, ErrUnavailable
}

func (n *NoopBlobStore) Exists(ctx context.Context, sha256 string) bool { return false }

func (n *NoopBlobStore) Delete(ctx context.Context, sha256 string) error {
	return ErrUnavailable
}
