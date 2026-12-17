package gcsemu

import (
	"context"
	"net/http"
	"net/http/httptest"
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
