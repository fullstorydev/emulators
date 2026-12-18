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
	// How many times a read retries when the blob it found was removed out from under it, because the object it was
	// reading got overwritten or deleted in the meantime.
	maxBlobRetries = 10
)

// dbRecord is the value stored in a bucket's LevelDB for each object.
type dbRecord struct {
	Blob string          `json:"blob"` // sha256 hex of the contents
	Size uint64          `json:"size"`
	Meta *storage.Object `json:"meta"` // scrubbed, but includes Generation, Metageneration, Updated, TimeCreated
}

// stagedBlob is content that has been written to a temporary location but isn't part of the blob store yet.
type stagedBlob struct {
	hash string // sha256 hex of the contents
	path string // disk: the temp file
	data []byte // memory: the contents
}

// blobStore holds immutable, content-addressed blobs, shared by every bucket in a dbstore. It tracks which objects use
// each blob with backreferences, and a blob exists exactly as long as it has at least one. A reference is a string of
// the form "<bucket>/<object>".
//
// stage and get can be called at any time. addRef and removeRef must be called with the store's mutation lock held.
type blobStore interface {
	// stage writes the contents to a temporary location. It takes no lock, because it's the slow part of a write.
	stage(contents []byte) (*stagedBlob, error)
	// discard drops a staged blob that was never passed to addRef.
	discard(sb *stagedBlob)
	// addRef installs the staged blob unless it already exists, then records the reference. The staged blob is
	// consumed whether or not this succeeds.
	addRef(sb *stagedBlob, ref string) error
	// removeRef drops the reference, and the blob itself if that was its last one. Removing a reference that doesn't
	// exist is not an error.
	removeRef(hash string, ref string) error
	// get returns os.ErrNotExist if the blob is missing.
	get(hash string) ([]byte, error)
	// close releases any resources.
	close() error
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

	// mutMu serializes all mutations. It's taken after any per-object lock held by the caller, and before any bucket
	// handle lock. It is held only for LevelDB operations and renames, never for hashing or copying contents.
	mutMu sync.Mutex

	mu      sync.Mutex // guards buckets; also held while opening or deleting a bucket
	buckets map[string]*bucketHandle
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
	}
}

type bucketHandle struct {
	name string
	db   *leveldb.DB

	mu     sync.RWMutex // read-locked by operations, write-locked to close
	closed bool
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
	// The slow part, done before taking the mutation lock.
	staged, err := s.blobs.stage(contents)
	if err != nil {
		return fmt.Errorf("writing blob for %s/%s: %w", bucket, filename, err)
	}

	s.mutMu.Lock()
	defer s.mutMu.Unlock()

	return s.withBucket(bucket, true, func(h *bucketHandle) error {
		prev, err := h.getRecord(filename)
		if err != nil {
			s.blobs.discard(staged)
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

		// Order matters: the new blob and its reference exist before the record that makes them visible, and the old
		// reference goes only after. A crash can leak a blob or a reference, but never leaves a record without a blob.
		ref := blobRef(bucket, filename)
		if err := s.blobs.addRef(staged, ref); err != nil {
			return fmt.Errorf("writing blob for %s/%s: %w", bucket, filename, err)
		}
		m := *meta
		if err := h.putRecord(filename, &dbRecord{Blob: staged.hash, Size: uint64(len(contents)), Meta: &m}); err != nil {
			if prev == nil || prev.Blob != staged.hash {
				_ = s.blobs.removeRef(staged.hash, ref) // best effort; a failure only leaks
			}
			return err
		}
		if prev != nil && prev.Blob != staged.hash {
			if err := s.blobs.removeRef(prev.Blob, ref); err != nil {
				return fmt.Errorf("releasing old blob of %s/%s: %w", bucket, filename, err)
			}
		}
		return nil
	})
}

func (s *dbstore) UpdateMeta(bucket string, filename string, meta *storage.Object, metagen int64) error {
	s.mutMu.Lock()
	defer s.mutMu.Unlock()

	return s.withBucket(bucket, false, func(h *bucketHandle) error {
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

	s.mutMu.Lock()
	defer s.mutMu.Unlock()

	return s.withBucket(bucket, false, func(h *bucketHandle) error {
		rec, err := h.getRecord(filename)
		if err != nil {
			return err
		}
		if rec == nil {
			return os.ErrNotExist
		}
		// The record goes first, so no reader finds a record whose blob is already gone.
		if err := h.db.Delete([]byte(filename), nil); err != nil {
			return fmt.Errorf("deleting %s/%s: %w", bucket, filename, err)
		}
		if err := s.blobs.removeRef(rec.Blob, blobRef(bucket, filename)); err != nil {
			return fmt.Errorf("releasing blob of %s/%s: %w", bucket, filename, err)
		}
		return nil
	})
}

// deleteBucket destroys a bucket and releases every blob reference it held.
func (s *dbstore) deleteBucket(bucket string) error {
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok, err := s.dbs.info(bucket); err != nil {
		return err
	} else if !ok {
		return os.ErrNotExist
	}

	h := s.buckets[bucket]
	if h == nil {
		// Not open; open it just long enough to read its records.
		db, err := s.dbs.open(bucket, false)
		if err != nil {
			return fmt.Errorf("opening bucket %s: %w", bucket, err)
		}
		if db == nil {
			return os.ErrNotExist
		}
		h = &bucketHandle{name: bucket, db: db}
	}

	// Waits for in-flight operations, then shuts out new ones.
	h.mu.Lock()
	h.closed = true
	refs := map[string]string{} // object -> blob
	it := h.db.NewIterator(nil, nil)
	for it.Next() {
		rec := &dbRecord{}
		if err := json.Unmarshal(it.Value(), rec); err == nil {
			refs[string(it.Key())] = rec.Blob
		} // an unreadable record can't be released, so it leaks its blob
	}
	it.Release()
	err := h.db.Close()
	h.mu.Unlock()
	delete(s.buckets, bucket)
	if err != nil {
		return fmt.Errorf("closing bucket %s: %w", bucket, err)
	}

	// The bucket goes first. A crash after this leaks references and blobs, and never leaves a record without a blob.
	if err := s.dbs.destroy(bucket); err != nil {
		return err
	}
	var errs []error
	for name, blob := range refs {
		if err := s.blobs.removeRef(blob, blobRef(bucket, name)); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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

// Close closes every open bucket and the blob store. Buckets reopen on demand afterward.
func (s *dbstore) Close() error {
	s.mutMu.Lock()
	defer s.mutMu.Unlock()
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
	if err := s.blobs.close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// blobRef is the backreference an object holds on its blob. Bucket names can't contain '/', so it's unambiguous.
func blobRef(bucket string, filename string) string {
	return bucket + "/" + filename
}
