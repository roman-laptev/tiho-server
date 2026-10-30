package media

import "context"

type BlobStore interface {
	Available() bool
	Put(ctx context.Context, mediaID string, data []byte) error
	Get(ctx context.Context, mediaID string) ([]byte, error)
	Delete(ctx context.Context, mediaID string) error
}

type NoopBlobStore struct{}

func NewNoopBlobStore() *NoopBlobStore { return &NoopBlobStore{} }

func (n *NoopBlobStore) Available() bool { return false }

func (n *NoopBlobStore) Put(ctx context.Context, mediaID string, data []byte) error {
	return nil
}

func (n *NoopBlobStore) Get(ctx context.Context, mediaID string) ([]byte, error) {
	return nil, nil
}

func (n *NoopBlobStore) Delete(ctx context.Context, mediaID string) error {
	return nil
}
