package media

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image/jpeg"
	"os"
)

// MaxAvatarBytes — максимальный размер аватарки (512 KB).
//
// Клиент грузит квадрат 1024×1024 JPEG (нужен для полноэкранного показа);
// при q85 такой файл нередко 200–400 KB, поэтому лимит поднят с 256 KB.
const MaxAvatarBytes = 512 * 1024

// Ошибки валидации аватарки (хендлер переводит их в 400/413).
var (
	ErrAvatarTooLarge  = errors.New("avatar too large")
	ErrAvatarNotJPEG   = errors.New("avatar is not jpeg")
	ErrAvatarNotSquare = errors.New("avatar is not square")
)

// AvatarStore — хранилище аватарок. Контент-адресуемое (sha256), как и
// BlobStore, но отдельный корень: janitor по TTL аватарки НЕ удаляет.
type AvatarStore struct {
	blobs *LocalBlobStore
	root  string
}

// NewAvatarStore создаёт каталог аватарок (если его нет).
func NewAvatarStore(root string) (*AvatarStore, error) {
	if root == "" {
		return nil, fmt.Errorf("media.avatars_root is empty")
	}
	blobs, err := NewLocalBlobStore(root)
	if err != nil {
		return nil, err
	}
	return &AvatarStore{blobs: blobs, root: root}, nil
}

// Root — корневой каталог аватарок.
func (s *AvatarStore) Root() string { return s.root }

// Put сохраняет аватарку по sha256 (дедуп: повторная запись — no-op).
func (s *AvatarStore) Put(ctx context.Context, sha256 string, data []byte) error {
	return s.blobs.Put(ctx, sha256, data)
}

// Exists — есть ли файл аватарки с таким sha256.
func (s *AvatarStore) Exists(ctx context.Context, sha256 string) bool {
	return s.blobs.Exists(ctx, sha256)
}

// Get читает байты аватарки.
func (s *AvatarStore) Get(ctx context.Context, sha256 string) ([]byte, error) {
	return s.blobs.Get(ctx, sha256)
}

// ValidateAvatar проверяет, что data — JPEG-картинка не больше MaxAvatarBytes
// и квадратная (width == height). Возвращает одну из ErrAvatar*.
func ValidateAvatar(data []byte) error {
	if len(data) > MaxAvatarBytes {
		return ErrAvatarTooLarge
	}
	// Магия JPEG: FF D8 FF (SOI + начало маркера).
	if len(data) < 3 || data[0] != 0xFF || data[1] != 0xD8 || data[2] != 0xFF {
		return ErrAvatarNotJPEG
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return ErrAvatarNotJPEG
	}
	if cfg.Width != cfg.Height {
		return ErrAvatarNotSquare
	}
	return nil
}

// AvatarPath — путь к файлу аватарки по sha256 (та же иерархия, что у blob'ов).
func AvatarPath(root, sha256 string) string {
	return blobPath(root, sha256)
}

// ResetDanglingAvatars обнуляет avatar_version у профилей, для которых файла
// аватарки нет на диске (например, каталог аватарок потерян). Возвращает
// количество сброшенных версий.
func ResetDanglingAvatars(root string, profiles map[string]string, reset func(clientID string) error) int {
	n := 0
	for clientID, version := range profiles {
		if version == "" {
			continue
		}
		if _, err := os.Stat(AvatarPath(root, version)); err == nil {
			continue
		}
		if err := reset(clientID); err != nil {
			continue
		}
		n++
	}
	return n
}
