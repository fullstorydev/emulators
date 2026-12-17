package gcsemu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/util"
	"google.golang.org/api/storage/v1"
)

// See LEVELDB.md for the design.

const (
	// How many times a read retries when the blob it found was garbage collected out from under it.
	maxBlobRetries = 3

	// Blobs younger than this are never garbage collected, which covers writes that are in flight.
	defaultGcGrace = 5 * time.Minute
)

// dbRecord is the value stored in a bucket's LevelDB for each object.
type dbRecord struct {
	Blob string          `json:"blob"` // sha256 hex of the contents
	Size uint64          `json:"size"`
	Meta *storage.Object `json:"meta"` // scrubbed, but includes Generation, Metageneration, Updated, TimeCreated
}

// blobStorage holds immutable, content-addressed blobs for one bucket.
type blobStorage interface {
	// put stores the blob. It's a no-op for a blob that already exists, except that it refreshes the blob's mod time.
	put(hash string, contents []byte) error
	// get returns os.ErrNotExist if the blob is missing.
	get(hash string) ([]byte, error)
	// remove deletes the blob; no error if it's already gone.
	remove(hash string) error
	// each calls cb for every blob.
	each(cb func(hash string, modTime time.Time) error) error
}

// bucketStorage is everything a backend provides for one open bucket.
type bucketStorage struct {
	db    *leveldb.DB
	blobs blobStorage
	close func() error
}

type dbBucketInfo struct {
	name    string
	updated time.Time
}

// dbBackend abstracts where a dbstore keeps its data: on disk, or in memory.
type dbBackend interface {
	// open opens a bucket's storage. If the bucket doesn't exist and create is false, it returns nil, nil.
	open(bucket string, create bool) (*bucketStorage, error)
	// info returns the bucket's last-updated time, or false if the bucket doesn't exist. It never opens the bucket.
	info(bucket string) (time.Time, bool, error)
	// buckets lists all buckets, sorted by name. It never opens a bucket.
	buckets() ([]dbBucketInfo, error)
	// destroy removes all of a bucket's data. The bucket must already be closed.
	destroy(bucket string) error
}

// dbstore is a Store2 that keeps each bucket's object metadata in its own LevelDB and the contents in immutable blobs.
// Buckets are opened lazily, the first time a request touches them.
type dbstore struct {
	be dbBackend

	mu      sync.Mutex // guards buckets; also held while opening or deleting a bucket
	buckets map[string]*bucketHandle

	gcGrace time.Duration
}

var _ Store2 = (*dbstore)(nil)

// NewDBStore returns a Store that keeps its data under the given directory. It opens nothing until it's used.
func NewDBStore(dir string) *dbstore {
	return newDBStore(&fsBackend{dir: dir})
}

// NewMemDBStore returns a Store that keeps all of its data in memory.
func NewMemDBStore() *dbstore {
	return newDBStore(newMemBackend())
}

func newDBStore(be dbBackend) *dbstore {
	return &dbstore{
		be:      be,
		buckets: map[string]*bucketHandle{},
		gcGrace: defaultGcGrace,
	}
}

type bucketHandle struct {
	name string
	*bucketStorage

	mu     sync.RWMutex // read-locked by operations, write-locked to close
	closed bool

	wmu sync.Mutex // serializes read-modify-write of a record
}

// getBucket returns the open handle for a bucket, opening it if necessary. Returns nil if the bucket doesn't exist and
// create is false. Failures to open are not remembered, so the next request retries.
func (s *dbstore) getBucket(bucket string, create bool) (*bucketHandle, error) {
	if bucket == "" || bucket == "." || bucket == ".." || strings.ContainsAny(bucket, "/\\\x00") {
		return nil, fmt.Errorf("invalid bucket name %q", bucket)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if h := s.buckets[bucket]; h != nil {
		return h, nil
	}
	st, err := s.be.open(bucket, create)
	if err != nil {
		return nil, fmt.Errorf("opening bucket %s: %w", bucket, err)
	}
	if st == nil {
		return nil, nil
	}
	h := &bucketHandle{name: bucket, bucketStorage: st}
	s.buckets[bucket] = h
	return h, nil
}

// withBucket runs fn with the bucket's handle held open. Returns os.ErrNotExist if the bucket doesn't exist and
// create is false.
func (s *dbstore) withBucket(bucket string, create bool, fn func(h *bucketHandle) error) error {
	for {
		h, err := s.getBucket(bucket, create)
		if err != nil {
			return err
		}
		if h == nil {
			return os.ErrNotExist
		}
		h.mu.RLock()
		if h.closed {
			// Lost a race with bucket deletion or Close; look again.
			h.mu.RUnlock()
			continue
		}
		err = fn(h)
		h.mu.RUnlock()
		return err
	}
}

func (h *bucketHandle) getRecord(name string) (*dbRecord, error) {
	buf, err := h.db.Get([]byte(name), nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %s/%s: %w", h.name, name, err)
	}
	rec := &dbRecord{}
	if err := json.Unmarshal(buf, rec); err != nil || rec.Meta == nil {
		return nil, fmt.Errorf("corrupt record for %s/%s: %v", h.name, name, err)
	}
	return rec, nil
}

func (h *bucketHandle) putRecord(name string, rec *dbRecord) error {
	buf, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := h.db.Put([]byte(name), buf, nil); err != nil {
		return fmt.Errorf("writing %s/%s: %w", h.name, name, err)
	}
	return nil
}

func recordObject(baseUrl HttpBaseUrl, bucket string, name string, rec *dbRecord) *storage.Object {
	meta := *rec.Meta
	InitMetaWithUrls(baseUrl, &meta, bucket, name, rec.Size)
	return &meta
}

func (s *dbstore) CreateBucket(bucket string) error {
	h, err := s.getBucket(bucket, true)
	if err != nil {
		return err
	}
	if h == nil {
		return fmt.Errorf("failed to create bucket %s", bucket)
	}
	return nil
}

func (s *dbstore) GetBucketMeta(baseUrl HttpBaseUrl, bucket string) (*storage.Bucket, error) {
	updated, ok, err := s.be.info(bucket)
	if err != nil || !ok {
		return nil, err
	}
	obj := BucketMeta(baseUrl, bucket)
	obj.Updated = updated.UTC().Format(time.RFC3339Nano)
	return obj, nil
}

// read fetches an object, and optionally its contents. It returns nil if the object or bucket doesn't exist.
func (s *dbstore) read(baseUrl HttpBaseUrl, bucket string, name string, withContents bool) (*storage.Object, []byte, error) {
	for attempt := 0; ; attempt++ {
		var obj *storage.Object
		var contents []byte
		var blobGone bool
		err := s.withBucket(bucket, false, func(h *bucketHandle) error {
			rec, err := h.getRecord(name)
			if err != nil || rec == nil {
				return err
			}
			obj = recordObject(baseUrl, bucket, name, rec)
			if withContents {
				contents, err = h.blobs.get(rec.Blob)
				if errors.Is(err, os.ErrNotExist) {
					// The object was overwritten and its old blob collected after we read the record.
					blobGone = true
					return nil
				}
				if err != nil {
					return fmt.Errorf("reading blob for %s/%s: %w", bucket, name, err)
				}
			}
			return nil
		})
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		if err != nil {
			return nil, nil, err
		}
		if blobGone {
			if attempt+1 >= maxBlobRetries {
				return nil, nil, fmt.Errorf("blob for %s/%s keeps disappearing", bucket, name)
			}
			continue
		}
		return obj, contents, nil
	}
}

func (s *dbstore) Get(baseUrl HttpBaseUrl, bucket string, filename string) (*storage.Object, []byte, error) {
	obj, contents, err := s.read(baseUrl, bucket, filename, true)
	if obj == nil {
		return nil, nil, err
	}
	return obj, contents, nil
}

func (s *dbstore) GetMeta(baseUrl HttpBaseUrl, bucket string, filename string) (*storage.Object, error) {
	obj, _, err := s.read(baseUrl, bucket, filename, false)
	return obj, err
}

func (s *dbstore) Add(bucket string, filename string, contents []byte, meta *storage.Object) error {
	hash := hashContents(contents)

	return s.withBucket(bucket, true, func(h *bucketHandle) error {
		// The blob goes in first. Nothing refers to it until the record is committed below.
		if err := h.blobs.put(hash, contents); err != nil {
			return fmt.Errorf("writing blob for %s/%s: %w", bucket, filename, err)
		}

		h.wmu.Lock()
		defer h.wmu.Unlock()

		prev, err := h.getRecord(filename)
		if err != nil {
			return err
		}

		InitScrubbedMeta(meta, filename)
		meta.Metageneration = 1

		now := time.Now().UTC()
		meta.Generation = now.UnixNano()
		if prev != nil && meta.Generation <= prev.Meta.Generation {
			meta.Generation = prev.Meta.Generation + 1
		}
		meta.Updated = now.Format(time.RFC3339Nano)
		if meta.TimeCreated == "" {
			meta.TimeCreated = meta.Updated
		}

		m := *meta
		return h.putRecord(filename, &dbRecord{Blob: hash, Size: uint64(len(contents)), Meta: &m})
	})
}

func (s *dbstore) UpdateMeta(bucket string, filename string, meta *storage.Object, metagen int64) error {
	return s.withBucket(bucket, false, func(h *bucketHandle) error {
		h.wmu.Lock()
		defer h.wmu.Unlock()

		prev, err := h.getRecord(filename)
		if err != nil {
			return err
		}
		if prev == nil {
			return os.ErrNotExist
		}

		InitScrubbedMeta(meta, filename)
		meta.Metageneration = metagen
		meta.Generation = prev.Meta.Generation
		meta.Updated = prev.Meta.Updated
		if meta.TimeCreated == "" {
			meta.TimeCreated = prev.Meta.TimeCreated
		}

		m := *meta
		return h.putRecord(filename, &dbRecord{Blob: prev.Blob, Size: prev.Size, Meta: &m})
	})
}

func (s *dbstore) Copy(srcBucket string, srcFile string, dstBucket string, dstFile string) (bool, error) {
	meta, contents, err := s.Get(dontNeedUrls, srcBucket, srcFile)
	if err != nil || meta == nil {
		return false, err
	}
	meta.TimeCreated = "" // reset creation time on the dest file
	if err := s.Add(dstBucket, dstFile, contents, meta); err != nil {
		return false, err
	}
	return true, nil
}

func (s *dbstore) Delete(bucket string, filename string) error {
	if filename == "" {
		return s.deleteBucket(bucket)
	}
	return s.withBucket(bucket, false, func(h *bucketHandle) error {
		h.wmu.Lock()
		defer h.wmu.Unlock()

		rec, err := h.getRecord(filename)
		if err != nil {
			return err
		}
		if rec == nil {
			return os.ErrNotExist
		}
		if err := h.db.Delete([]byte(filename), nil); err != nil {
			return fmt.Errorf("deleting %s/%s: %w", bucket, filename, err)
		}
		return nil
	})
}

func (s *dbstore) deleteBucket(bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok, err := s.be.info(bucket); err != nil {
		return err
	} else if !ok {
		return os.ErrNotExist
	}

	if h := s.buckets[bucket]; h != nil {
		// Waits for in-flight operations, then shuts out new ones.
		h.mu.Lock()
		h.closed = true
		err := h.close()
		h.mu.Unlock()
		delete(s.buckets, bucket)
		if err != nil {
			return fmt.Errorf("closing bucket %s: %w", bucket, err)
		}
	}
	return s.be.destroy(bucket)
}

func (s *dbstore) ReadMeta(baseUrl HttpBaseUrl, bucket string, filename string, _ os.FileInfo) (*storage.Object, error) {
	return s.GetMeta(baseUrl, bucket, filename)
}

func (s *dbstore) Walk(ctx context.Context, bucket string, cb func(ctx context.Context, filename string, fInfo os.FileInfo) error) error {
	return s.List(ctx, dontNeedUrls, bucket, "", "", func(ctx context.Context, obj *storage.Object) error {
		return cb(ctx, obj.Name, nil)
	})
}

func (s *dbstore) List(ctx context.Context, baseUrl HttpBaseUrl, bucket string, prefix string, startAfter string, cb func(ctx context.Context, obj *storage.Object) error) error {
	return s.withBucket(bucket, false, func(h *bucketHandle) error {
		rng := util.BytesPrefix([]byte(prefix))
		if startAfter != "" && startAfter >= prefix {
			rng.Start = []byte(startAfter + "\x00") // the smallest key greater than startAfter
		}
		if rng.Limit != nil && string(rng.Start) >= string(rng.Limit) {
			return nil
		}

		it := h.db.NewIterator(rng, nil)
		defer it.Release()
		for it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			rec := &dbRecord{}
			if err := json.Unmarshal(it.Value(), rec); err != nil || rec.Meta == nil {
				return fmt.Errorf("corrupt record for %s/%s: %v", bucket, string(it.Key()), err)
			}
			if err := cb(ctx, recordObject(baseUrl, bucket, string(it.Key()), rec)); err != nil {
				return err
			}
		}
		return it.Error()
	})
}

func (s *dbstore) ListBuckets(ctx context.Context, baseUrl HttpBaseUrl, cb func(ctx context.Context, bucket *storage.Bucket) error) error {
	infos, err := s.be.buckets()
	if err != nil {
		return err
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].name < infos[j].name })
	for _, info := range infos {
		bucket := BucketMeta(baseUrl, info.name)
		bucket.Updated = info.updated.UTC().Format(time.RFC3339Nano)
		if err := cb(ctx, bucket); err != nil {
			return err
		}
	}
	return nil
}

// CollectGarbage deletes blobs that no object refers to, in every bucket that's currently open. Buckets that haven't
// been opened aren't touched, since they haven't changed since they were last swept. Errors in one bucket are
// reported after all the buckets have been tried.
func (s *dbstore) CollectGarbage(ctx context.Context) error {
	s.mu.Lock()
	handles := make([]*bucketHandle, 0, len(s.buckets))
	for _, h := range s.buckets {
		handles = append(handles, h)
	}
	s.mu.Unlock()

	var errs []error
	for _, h := range handles {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := s.collectBucket(ctx, h); err != nil {
			errs = append(errs, fmt.Errorf("collecting garbage in bucket %s: %w", h.name, err))
		}
	}
	return errors.Join(errs...)
}

func (s *dbstore) collectBucket(ctx context.Context, h *bucketHandle) error {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return nil
	}

	// Blobs written after this point are younger than the cutoff, so they survive even if the snapshot misses them.
	cutoff := time.Now().Add(-s.gcGrace)

	snap, err := h.db.GetSnapshot()
	if err != nil {
		return err
	}
	defer snap.Release()

	live := map[string]bool{}
	it := snap.NewIterator(nil, nil)
	for it.Next() {
		rec := &dbRecord{}
		if err := json.Unmarshal(it.Value(), rec); err != nil {
			it.Release()
			return fmt.Errorf("corrupt record for %s/%s: %w", h.name, string(it.Key()), err)
		}
		live[rec.Blob] = true
	}
	it.Release()
	if err := it.Error(); err != nil {
		return err
	}

	var dead []string
	err = h.blobs.each(func(hash string, modTime time.Time) error {
		if !live[hash] && modTime.Before(cutoff) {
			dead = append(dead, hash)
		}
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	for _, hash := range dead {
		if err := h.blobs.remove(hash); err != nil {
			return err
		}
	}
	return nil
}

// Close closes every open bucket. The store can't be used afterward, except that buckets reopen on demand.
func (s *dbstore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	for name, h := range s.buckets {
		h.mu.Lock()
		h.closed = true
		if err := h.close(); err != nil {
			errs = append(errs, fmt.Errorf("closing bucket %s: %w", name, err))
		}
		h.mu.Unlock()
		delete(s.buckets, name)
	}
	return errors.Join(errs...)
}
