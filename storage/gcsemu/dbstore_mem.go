package gcsemu

import (
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	lstorage "github.com/syndtr/goleveldb/leveldb/storage"
)

// memBucketDBs keeps each bucket's LevelDB in memory.
type memBucketDBs struct {
	mu         sync.Mutex
	bucketData map[string]*memBucketDB
}

type memBucketDB struct {
	created time.Time
	db      *leveldb.DB
}

func newMemBucketDBs() *memBucketDBs {
	return &memBucketDBs{bucketData: map[string]*memBucketDB{}}
}

func (b *memBucketDBs) open(bucket string, create bool) (*leveldb.DB, error) {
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
		data = &memBucketDB{created: time.Now(), db: db}
		b.bucketData[bucket] = data
	}
	// The handle closes the database only when the bucket is deleted or the store is closed; either way the data is
	// gone for good.
	return data.db, nil
}

func (b *memBucketDBs) info(bucket string) (time.Time, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data := b.bucketData[bucket]
	if data == nil {
		return time.Time{}, false, nil
	}
	return data.created, true, nil
}

func (b *memBucketDBs) buckets() ([]dbBucketInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var ret []dbBucketInfo
	for name, data := range b.bucketData {
		ret = append(ret, dbBucketInfo{name: name, updated: data.created})
	}
	return ret, nil
}

func (b *memBucketDBs) destroy(bucket string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.bucketData, bucket)
	return nil
}

// memBlobs keeps blobs and their backreferences in memory.
type memBlobs struct {
	mu   sync.Mutex
	data map[string][]byte
	refs map[string]map[string]struct{}
}

func newMemBlobs() *memBlobs {
	return &memBlobs{data: map[string][]byte{}, refs: map[string]map[string]struct{}{}}
}

func (b *memBlobs) stage(contents []byte) (*stagedBlob, error) {
	return &stagedBlob{hash: hashContents(contents), data: append([]byte(nil), contents...)}, nil
}

func (b *memBlobs) discard(sb *stagedBlob) {
	sb.data = nil
}

func (b *memBlobs) addRef(sb *stagedBlob, ref string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.data[sb.hash]; !ok {
		b.data[sb.hash] = sb.data
		b.refs[sb.hash] = map[string]struct{}{}
	}
	b.refs[sb.hash][ref] = struct{}{}
	sb.data = nil
	return nil
}

func (b *memBlobs) removeRef(hash string, ref string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.refs[hash], ref)
	if len(b.refs[hash]) == 0 {
		delete(b.refs, hash)
		delete(b.data, hash)
	}
	return nil
}

func (b *memBlobs) get(hash string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.data[hash]
	if !ok {
		return nil, fmt.Errorf("blob %s: %w", hash, os.ErrNotExist)
	}
	return data, nil
}

func (b *memBlobs) close() error {
	return nil
}
