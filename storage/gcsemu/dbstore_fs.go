package gcsemu

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
)

const dbDirName = ".gcsemu"

func hashContents(contents []byte) string {
	sum := sha256.Sum256(contents)
	return hex.EncodeToString(sum[:])
}

// fsBackend keeps each bucket's data under <dir>/.gcsemu/<bucket>/.
type fsBackend struct {
	dir string
}

func (b *fsBackend) bucketDir(bucket string) string {
	return filepath.Join(b.dir, dbDirName, bucket)
}

func (b *fsBackend) open(bucket string, create bool) (*bucketStorage, error) {
	dir := b.bucketDir(bucket)
	if !create {
		if _, err := os.Stat(dir); err != nil {
			if os.IsNotExist(err) {
				return nil, nil
			}
			return nil, err
		}
	}

	blobs := &fsBlobs{
		root: filepath.Join(dir, "blobs"),
		tmp:  filepath.Join(dir, "tmp"),
	}
	if err := os.MkdirAll(blobs.root, 0777); err != nil {
		return nil, err
	}
	// Anything left in tmp is from a crashed write.
	if err := os.RemoveAll(blobs.tmp); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(blobs.tmp, 0777); err != nil {
		return nil, err
	}

	// Don't let many buckets exhaust file descriptors.
	db, err := leveldb.OpenFile(filepath.Join(dir, "db"), &opt.Options{OpenFilesCacheCapacity: 16})
	if err != nil {
		return nil, err
	}
	return &bucketStorage{db: db, blobs: blobs, close: db.Close}, nil
}

func (b *fsBackend) info(bucket string) (time.Time, bool, error) {
	fInfo, err := os.Stat(b.bucketDir(bucket))
	if err != nil {
		if os.IsNotExist(err) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, err
	}
	return fInfo.ModTime(), true, nil
}

func (b *fsBackend) buckets() ([]dbBucketInfo, error) {
	entries, err := os.ReadDir(filepath.Join(b.dir, dbDirName))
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

func (b *fsBackend) destroy(bucket string) error {
	return os.RemoveAll(b.bucketDir(bucket))
}

// fsBlobs stores blobs as read-only files named by hash, fanned out by their first two characters.
type fsBlobs struct {
	root string // finished blobs
	tmp  string // in-progress writes, renamed into root when complete
}

func (b *fsBlobs) path(hash string) string {
	return filepath.Join(b.root, hash[:2], hash)
}

func (b *fsBlobs) put(hash string, contents []byte) error {
	p := b.path(hash)
	now := time.Now()
	if err := os.Chtimes(p, now, now); err == nil {
		return nil // already there, and now protected from a concurrent sweep
	}

	if err := os.MkdirAll(filepath.Dir(p), 0777); err != nil {
		return err
	}
	f, err := os.CreateTemp(b.tmp, "blob-*")
	if err != nil {
		return err
	}
	_, err = f.Write(contents)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(f.Name(), 0444)
	}
	if err == nil {
		err = os.Rename(f.Name(), p)
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return err
	}
	return nil
}

func (b *fsBlobs) get(hash string) ([]byte, error) {
	return os.ReadFile(b.path(hash))
}

func (b *fsBlobs) remove(hash string) error {
	if err := os.Remove(b.path(hash)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (b *fsBlobs) each(cb func(hash string, modTime time.Time) error) error {
	return filepath.WalkDir(b.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("stat %s: %w", path, err)
		}
		return cb(d.Name(), info.ModTime())
	})
}
