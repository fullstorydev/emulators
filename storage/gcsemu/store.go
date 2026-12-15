package gcsemu

import (
	"context"
	"os"

	"google.golang.org/api/storage/v1"
)

// Store is an interface to either on-disk or in-mem storage
type Store interface {
	// CreateBucket creates a bucket; no error if the bucket already exists.
	CreateBucket(bucket string) error

	// Get returns a bucket's metadata.
	GetBucketMeta(baseUrl HttpBaseUrl, bucket string) (*storage.Bucket, error)

	// Get returns a file's contents and metadata.
	Get(url HttpBaseUrl, bucket string, filename string) (*storage.Object, []byte, error)

	// GetMeta returns a file's metadata.
	GetMeta(url HttpBaseUrl, bucket string, filename string) (*storage.Object, error)

	// Add creates the specified file.
	Add(bucket string, filename string, contents []byte, meta *storage.Object) error

	// UpdateMeta updates the given file's metadata.
	UpdateMeta(bucket string, filename string, meta *storage.Object, metagen int64) error

	// Copy copies the file
	Copy(srcBucket string, srcFile string, dstBucket string, dstFile string) (bool, error)

	// Delete deletes the file.
	Delete(bucket string, filename string) error

	// ReadMeta reads the GCS metadata for a file, when you already have file info.
	ReadMeta(url HttpBaseUrl, bucket string, filename string, fInfo os.FileInfo) (*storage.Object, error)

	// Walk walks the given bucket.
	Walk(ctx context.Context, bucket string, cb func(ctx context.Context, filename string, fInfo os.FileInfo) error) error

	// ListBuckets lists all the buckets.
	ListBuckets(ctx context.Context, url HttpBaseUrl, cb func(ctx context.Context, bucket *storage.Bucket) error) error
}

// Store2 is a Store that can list a bucket's objects in lexical order without walking a file tree.
//
// If a Store also implements Store2, listing uses List; otherwise it falls back to Store.Walk.
type Store2 interface {
	Store

	// List calls cb for each object in the bucket whose name has the given prefix, in lexical order, skipping any
	// name <= startAfter. Objects are fully resolved, as if returned from GetMeta. Returns os.ErrNotExist if the
	// bucket does not exist.
	List(ctx context.Context, baseUrl HttpBaseUrl, bucket string, prefix string, startAfter string, cb func(ctx context.Context, obj *storage.Object) error) error
}
