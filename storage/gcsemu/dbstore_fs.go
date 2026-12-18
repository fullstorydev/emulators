package gcsemu

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/util"
)

const dbDirName = ".gcsemu"

func hashContents(contents []byte) string {
	sum := sha256.Sum256(contents)
	return hex.EncodeToString(sum[:])
}

// fsBucketDBs keeps each bucket's LevelDB at <dir>/.gcsemu/buckets/<bucket>/db.
type fsBucketDBs struct {
	root string
}

func newFsBucketDBs(dir string) *fsBucketDBs {
	return &fsBucketDBs{root: filepath.Join(dir, dbDirName, "buckets")}
}

func (b *fsBucketDBs) bucketDir(bucket string) string {
	return filepath.Join(b.root, bucket)
}

func (b *fsBucketDBs) open(bucket string, create bool) (*leveldb.DB, error) {
	dir := b.bucketDir(bucket)
	if !create {
		if _, err := os.Stat(dir); err != nil {
			if os.IsNotExist(err) {
				return nil, nil
			}
			return nil, err
		}
	}
	// Don't let many buckets exhaust file descriptors.
	return leveldb.OpenFile(filepath.Join(dir, "db"), &opt.Options{OpenFilesCacheCapacity: 16})
}

func (b *fsBucketDBs) info(bucket string) (time.Time, bool, error) {
	fInfo, err := os.Stat(b.bucketDir(bucket))
	if err != nil {
		if os.IsNotExist(err) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, err
	}
	return fInfo.ModTime(), true, nil
}

func (b *fsBucketDBs) buckets() ([]dbBucketInfo, error) {
	entries, err := os.ReadDir(b.root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var ret []dbBucketInfo
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		fInfo, err := entry.Info()
		if err != nil {
			return nil, err
		}
		ret = append(ret, dbBucketInfo{name: entry.Name(), updated: fInfo.ModTime()})
	}
	return ret, nil
}

func (b *fsBucketDBs) destroy(bucket string) error {
	return os.RemoveAll(b.bucketDir(bucket))
}

// fsBlobs stores blobs as read-only files named by hash, fanned out by their first two characters, at
// <dir>/.gcsemu/blobs. Backreferences live in a LevelDB at <dir>/.gcsemu/refs, with keys "<sha>/<bucket>/<object>" and
// empty values. In-progress writes go in <dir>/.gcsemu/tmp and are renamed into place when complete.
type fsBlobs struct {
	root     string
	tmp      string
	refsPath string

	mu   sync.Mutex // guards the lazily opened state below
	refs *leveldb.DB
	init bool
}

func newFsBlobs(dir string) *fsBlobs {
	return &fsBlobs{
		root:     filepath.Join(dir, dbDirName, "blobs"),
		tmp:      filepath.Join(dir, dbDirName, "tmp"),
		refsPath: filepath.Join(dir, dbDirName, "refs"),
	}
}

func (b *fsBlobs) path(hash string) string {
	return filepath.Join(b.root, hash[:2], hash)
}

// open prepares the temp directory and opens the refs database, the first time it's needed. Failures are retried.
func (b *fsBlobs) open() (*leveldb.DB, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.init {
		return b.refs, nil
	}
	// Anything left in tmp is from a write that crashed.
	if err := os.RemoveAll(b.tmp); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(b.tmp, 0777); err != nil {
		return nil, err
	}
	db, err := leveldb.OpenFile(b.refsPath, &opt.Options{OpenFilesCacheCapacity: 16})
	if err != nil {
		return nil, fmt.Errorf("opening blob references: %w", err)
	}
	b.refs = db
	b.init = true
	return db, nil
}

func (b *fsBlobs) stage(contents []byte) (*stagedBlob, error) {
	if _, err := b.open(); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(b.tmp, "blob-*")
	if err != nil {
		return nil, err
	}
	_, err = f.Write(contents)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(f.Name(), 0444)
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return nil, err
	}
	return &stagedBlob{hash: hashContents(contents), path: f.Name()}, nil
}

func (b *fsBlobs) discard(sb *stagedBlob) {
	if sb.path != "" {
		_ = os.Remove(sb.path)
		sb.path = ""
	}
}

func refKey(hash string, ref string) []byte {
	return []byte(hash + "/" + ref)
}

func (b *fsBlobs) addRef(sb *stagedBlob, ref string) error {
	defer b.discard(sb) // a no-op once the file has been renamed into place

	db, err := b.open()
	if err != nil {
		return err
	}
	p := b.path(sb.hash)
	if _, err := os.Stat(p); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(p), 0777); err != nil {
			return err
		}
		if err := os.Rename(sb.path, p); err != nil {
			return err
		}
		sb.path = ""
	}
	// The blob goes in first, so a crash here leaks a blob with no references rather than a reference with no blob.
	return db.Put(refKey(sb.hash, ref), nil, nil)
}

func (b *fsBlobs) removeRef(hash string, ref string) error {
	db, err := b.open()
	if err != nil {
		return err
	}
	if err := db.Delete(refKey(hash, ref), nil); err != nil {
		return err
	}
	it := db.NewIterator(util.BytesPrefix([]byte(hash+"/")), nil)
	more := it.Next()
	it.Release()
	if err := it.Error(); err != nil {
		return err
	}
	if more {
		return nil
	}
	if err := os.Remove(b.path(hash)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (b *fsBlobs) get(hash string) ([]byte, error) {
	return os.ReadFile(b.path(hash))
}

func (b *fsBlobs) close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.init {
		return nil
	}
	b.init = false
	db := b.refs
	b.refs = nil
	return db.Close()
}
