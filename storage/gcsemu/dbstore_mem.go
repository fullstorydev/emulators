package gcsemu

import (
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	lstorage "github.com/syndtr/goleveldb/leveldb/storage"
)

// memBackend keeps everything in memory, using in-memory LevelDBs.
type memBackend struct {
	mu         sync.Mutex
	bucketData map[string]*memBucketData
}

type memBucketData struct {
	created time.Time
	db      *leveldb.DB
	blobs   *memBlobs
}

func newMemBackend() *memBackend {
	return &memBackend{bucketData: map[string]*memBucketData{}}
}

func (b *memBackend) open(bucket string, create bool) (*bucketStorage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	data := b.bucketData[bucket]
	if data == nil {
		if !create {
			return nil, nil
		}
		db, err := leveldb.Open(lstorage.NewMemStorage(), nil)
		if err != nil {
			return nil, err
		}
		data = &memBucketData{created: time.Now(), db: db, blobs: &memBlobs{m: map[string]memBlob{}}}
		b.bucketData[bucket] = data
	}
	// Closing the bucket's handle closes the database, which is only done when the bucket is deleted or the store is
	// closed; either way the data is gone.
	return &bucketStorage{db: data.db, blobs: data.blobs, close: data.db.Close}, nil
}

func (b *memBackend) info(bucket string) (time.Time, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data := b.bucketData[bucket]
	if data == nil {
		return time.Time{}, false, nil
	}
	return data.created, true, nil
}

func (b *memBackend) buckets() ([]dbBucketInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var ret []dbBucketInfo
	for name, data := range b.bucketData {
		ret = append(ret, dbBucketInfo{name: name, updated: data.created})
	}
	return ret, nil
}

func (b *memBackend) destroy(bucket string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.bucketData, bucket)
	return nil
}

type memBlob struct {
	data    []byte
	modTime time.Time
}

type memBlobs struct {
	mu sync.Mutex
	m  map[string]memBlob
}

func (b *memBlobs) put(hash string, contents []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	blob, ok := b.m[hash]
	if !ok {
		blob.data = append([]byte(nil), contents...)
	}
	blob.modTime = time.Now()
	b.m[hash] = blob
	return nil
}

func (b *memBlobs) get(hash string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	blob, ok := b.m[hash]
	if !ok {
		return nil, fmt.Errorf("blob %s: %w", hash, os.ErrNotExist)
	}
	return blob.data, nil
}

func (b *memBlobs) remove(hash string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, hash)
	return nil
}

func (b *memBlobs) each(cb func(hash string, modTime time.Time) error) error {
	b.mu.Lock()
	snapshot := make(map[string]time.Time, len(b.m))
	for hash, blob := range b.m {
		snapshot[hash] = blob.modTime
	}
	b.mu.Unlock()
	for hash, modTime := range snapshot {
		if err := cb(hash, modTime); err != nil {
			return err
		}
	}
	return nil
}
