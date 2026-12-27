package gcsemu

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
	"gotest.tools/v3/assert"
)

// walkOnlyStore hides any Store2 implementation, forcing listing to use Walk.
type walkOnlyStore struct {
	Store
}

// deletingStore deletes objects partway through its next walk, once it reaches the object named after, as a request
// racing a listing might.
type deletingStore struct {
	Store
	after   string
	deletes []string
}

func (s *deletingStore) Walk(ctx context.Context, bucket string, cb func(ctx context.Context, filename string, fInfo os.FileInfo) error) error {
	return s.Store.Walk(ctx, bucket, func(ctx context.Context, filename string, fInfo os.FileInfo) error {
		if filename == s.after {
			for _, name := range s.deletes {
				if err := s.Store.Delete(bucket, name); err != nil {
					return err
				}
			}
			s.deletes = nil
		}
		return cb(ctx, filename, fInfo)
	})
}

func newTestBucket(t *testing.T, store Store) BucketHandle {
	t.Helper()
	gcsEmu := NewGcsEmu(Options{
		Store: store,
		Log: func(err error, fmt string, args ...interface{}) {
			t.Helper()
			if err != nil {
				fmt = "ERROR: " + fmt + ": %s"
				args = append(args, err)
			}
			t.Logf(fmt, args...)
		},
	})
	mux := http.NewServeMux()
	gcsEmu.Register(mux)
	svr := httptest.NewServer(mux)
	t.Cleanup(svr.Close)

	gcsClient, err := NewTestClientWithHost(context.Background(), svr.URL)
	assert.NilError(t, err)
	t.Cleanup(func() { _ = gcsClient.Close() })

	bh := BucketHandle{Name: "list-bucket", BucketHandle: gcsClient.Bucket("list-bucket")}
	initBucket(t, bh)
	return bh
}

func TestList(t *testing.T) {
	stores := map[string]func() Store{
		"MemStoreList": func() Store { return NewMemStore() },
		"MemStoreWalk": func() Store { return walkOnlyStore{NewMemStore()} },
	}
	for name, newStore := range stores {
		t.Run(name, func(t *testing.T) {
			if name == "MemStoreList" {
				_, ok := newStore().(Store2)
				assert.Assert(t, ok, "memstore should implement Store2")
			} else {
				_, ok := newStore().(Store2)
				assert.Assert(t, !ok, "walkOnlyStore should not implement Store2")
			}
			testListObjects(t, newTestBucket(t, newStore()))
		})
	}
}

func testListObjects(t *testing.T, bh BucketHandle) {
	ctx := context.Background()
	names := []string{"a", "b/1", "b/2", "b/sub/3", "c", "d/1", "e"}
	for _, n := range names {
		assert.NilError(t, write(bh.Object(n).NewWriter(ctx), "contents of "+n))
	}

	list := func(q *storage.Query, pageSize int) (objs []string, prefixes []string) {
		it := bh.Objects(ctx, q)
		pager := iterator.NewPager(it, pageSize, "")
		for {
			var page []*storage.ObjectAttrs
			token, err := pager.NextPage(&page)
			assert.NilError(t, err)
			for _, a := range page {
				if a.Prefix != "" {
					prefixes = append(prefixes, a.Prefix)
				} else {
					assert.Equal(t, a.Size, int64(len("contents of "+a.Name)), a.Name)
					assert.Equal(t, a.Bucket, bh.Name)
					objs = append(objs, a.Name)
				}
			}
			if token == "" {
				return
			}
		}
	}

	t.Run("All", func(t *testing.T) {
		objs, prefixes := list(&storage.Query{}, 1000)
		assert.DeepEqual(t, objs, names)
		assert.Equal(t, len(prefixes), 0)
	})
	t.Run("Paged", func(t *testing.T) {
		for _, size := range []int{1, 2, 3} {
			objs, _ := list(&storage.Query{}, size)
			assert.Assert(t, slices.Equal(objs, names), "page size %d: %v", size, objs)
		}
	})
	t.Run("Prefix", func(t *testing.T) {
		objs, _ := list(&storage.Query{Prefix: "b/"}, 2)
		assert.DeepEqual(t, objs, []string{"b/1", "b/2", "b/sub/3"})
	})
	t.Run("Delimiter", func(t *testing.T) {
		objs, prefixes := list(&storage.Query{Delimiter: "/"}, 1000)
		assert.DeepEqual(t, objs, []string{"a", "c", "e"})
		assert.DeepEqual(t, prefixes, []string{"b/", "d/"})
	})
	t.Run("PrefixAndDelimiter", func(t *testing.T) {
		objs, prefixes := list(&storage.Query{Prefix: "b/", Delimiter: "/"}, 1000)
		assert.DeepEqual(t, objs, []string{"b/1", "b/2"})
		assert.DeepEqual(t, prefixes, []string{"b/sub/"})
	})
	t.Run("NoMatch", func(t *testing.T) {
		objs, prefixes := list(&storage.Query{Prefix: "zzz"}, 1000)
		assert.Equal(t, len(objs)+len(prefixes), 0)
	})
}

// Tests that listing a file store skips objects deleted while it walks the bucket, rather than failing as if the bucket
// didn't exist.
func TestFileStoreListDuringDelete(t *testing.T) {
	ctx := context.Background()
	fs := NewFileStore(t.TempDir())
	// Deleting d/1 empties directory d, which the file store removes too.
	store := &deletingStore{Store: fs, after: "a", deletes: []string{"b", "d/1"}}
	bh := newTestBucket(t, store)
	for _, n := range []string{"a", "b", "c", "d/1", "e"} {
		assert.NilError(t, write(bh.Object(n).NewWriter(ctx), "contents of "+n))
	}

	var objs []string
	it := bh.Objects(ctx, nil)
	for {
		a, err := it.Next()
		if err == iterator.Done {
			break
		}
		assert.NilError(t, err)
		objs = append(objs, a.Name)
	}
	assert.DeepEqual(t, objs, []string{"a", "c", "e"})
	assert.Equal(t, len(store.deletes), 0, "the walk never reached the object to delete after")

	// A missing bucket is still an error.
	err := fs.Walk(ctx, "missing-bucket", func(context.Context, string, os.FileInfo) error { return nil })
	assert.Assert(t, os.IsNotExist(err), "walking a missing bucket: %v", err)
}
