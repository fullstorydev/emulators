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

// blobStore holds immutable, content-addressed blobs, shared by every bucket in a dbstore.
type blobStore interface {
	// put stores the blob. It's a no-op for a blob that already exists, except that it refreshes the blob's mod time.
	put(hash string, contents []byte) error
	// get returns os.ErrNotExist if the blob is missing.
	get(hash string) ([]byte, error)
	// remove deletes the blob; no error if it's already gone.
	remove(hash string) error
	// each calls cb for every blob.
	each(cb func(hash string, modTime time.Time) error) error
}

type dbBucketInfo struct {
	name    string
	updated time.Time
}

// bucketDBs provides the LevelDB that holds each bucket's object metadata, on disk or in memory.
type bucketDBs interface {
	// open opens a bucket's database. If the bucket doesn't exist and create is false, it returns nil, nil.
	open(bucket string, create bool) (*leveldb.DB, error)
	// info returns the bucket's last-updated time, or false if the bucket doesn't exist. It never opens the bucket.
	info(bucket string) (time.Time, bool, error)
	// buckets lists all buckets. It never opens a bucket.
	buckets() ([]dbBucketInfo, error)
	// destroy removes all of a bucket's data. The bucket must already be closed.
	destroy(bucket string) error
}

// dbstore is a Store2 that keeps each bucket's object metadata in its own LevelDB and the contents in immutable blobs
// shared by all buckets. Bucket databases are opened lazily, the first time a request touches them.
type dbstore struct {
	dbs   bucketDBs
	blobs blobStore

	// Writes hold this for reading from the moment they store a blob until the record that refers to it is committed.
	// The garbage collector holds it for writing while it deletes blobs, so it can't remove a blob that a write has
	// just reused but not yet committed.
	gcMu sync.RWMutex

	mu      sync.Mutex // guards buckets; also held while opening or deleting a bucket
	buckets map[string]*bucketHandle

	gcGrace time.Duration
}

var _ Store2 = (*dbstore)(nil)

// NewDBStore returns a Store that keeps its data under the given directory. It opens nothing until it's used.
func NewDBStore(dir string) *dbstore {
	return newDBStore(newFsBucketDBs(dir), newFsBlobs(dir))
}

// NewMemStore returns a Store that keeps all of its data in memory.
func NewMemStore() *dbstore {
	return newDBStore(newMemBucketDBs(), newMemBlobs())
}

func newDBStore(dbs bucketDBs, blobs blobStore) *dbstore {
	return &dbstore{
		dbs:     dbs,
		blobs:   blobs,
		buckets: map[string]*bucketHandle{},
		gcGrace: defaultGcGrace,
	}
}

type bucketHandle struct {
	name string
	db   *leveldb.DB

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
	db, err := s.dbs.open(bucket, create)
	if err != nil {
		return nil, fmt.Errorf("opening bucket %s: %w", bucket, err)
	}
	if db == nil {
		return nil, nil
	}
	h := &bucketHandle{name: bucket, db: db}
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
	updated, ok, err := s.dbs.info(bucket)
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
				contents, err = s.blobs.get(rec.Blob)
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

	s.gcMu.RLock()
	defer s.gcMu.RUnlock()

	return s.withBucket(bucket, true, func(h *bucketHandle) error {
		// The blob goes in first. Nothing refers to it until the record is committed below.
		if err := s.blobs.put(hash, contents); err != nil {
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

	if _, ok, err := s.dbs.info(bucket); err != nil {
		return err
	} else if !ok {
		return os.ErrNotExist
	}

	if h := s.buckets[bucket]; h != nil {
		// Waits for in-flight operations, then shuts out new ones.
		h.mu.Lock()
		h.closed = true
		err := h.db.Close()
		h.mu.Unlock()
		delete(s.buckets, bucket)
		if err != nil {
			return fmt.Errorf("closing bucket %s: %w", bucket, err)
		}
	}
	return s.dbs.destroy(bucket)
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
	infos, err := s.dbs.buckets()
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

// CollectGarbage deletes blobs that no object in any bucket refers to. It opens every bucket to find out which blobs are
// live, so it's the one operation that defeats lazy opening. A bucket that can't be opened stops the sweep, because
// without its records every blob might be garbage.
func (s *dbstore) CollectGarbage(ctx context.Context) error {
	// Blobs written after this point are younger than the cutoff, so they survive even if the marking misses them.
	cutoff := time.Now().Add(-s.gcGrace)

	infos, err := s.dbs.buckets()
	if err != nil {
		return err
	}

	live := map[string]bool{}
	for _, info := range infos {
		if err := s.markBucket(ctx, info.name, live); err != nil {
			return fmt.Errorf("collecting garbage: bucket %s: %w", info.name, err)
		}
	}

	// No write can be between storing a blob and committing its record while we sweep.
	s.gcMu.Lock()
	defer s.gcMu.Unlock()

	var dead []string
	err = s.blobs.each(func(hash string, modTime time.Time) error {
		if !live[hash] && modTime.Before(cutoff) {
			dead = append(dead, hash)
		}
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	for _, hash := range dead {
		if err := s.blobs.remove(hash); err != nil {
			return err
		}
	}
	return nil
}

// markBucket adds every blob the bucket refers to into live.
func (s *dbstore) markBucket(ctx context.Context, bucket string, live map[string]bool) error {
	err := s.withBucket(bucket, false, func(h *bucketHandle) error {
		snap, err := h.db.GetSnapshot()
		if err != nil {
			return err
		}
		defer snap.Release()

		it := snap.NewIterator(nil, nil)
		defer it.Release()
		for it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			rec := &dbRecord{}
			if err := json.Unmarshal(it.Value(), rec); err != nil {
				return fmt.Errorf("corrupt record for %s/%s: %w", bucket, string(it.Key()), err)
			}
			live[rec.Blob] = true
		}
		return it.Error()
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil // deleted since we listed the buckets
	}
	return err
}

// Close closes every open bucket. The store can't be used afterward, except that buckets reopen on demand.
func (s *dbstore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var errs []error
	for name, h := range s.buckets {
		h.mu.Lock()
		h.closed = true
		if err := h.db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing bucket %s: %w", name, err))
		}
		h.mu.Unlock()
		delete(s.buckets, name)
	}
	return errors.Join(errs...)
}
