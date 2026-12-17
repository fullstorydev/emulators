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
	stores := []struct {
		name       string
		newStore   func(t *testing.T) Store
		wantStore2 bool
	}{
		{"MemStoreList", func(t *testing.T) Store { return NewMemStore() }, true},
		{"MemStoreWalk", func(t *testing.T) Store { return walkOnlyStore{NewMemStore()} }, false},
		{"DBStoreList", func(t *testing.T) Store { return newTestDBStore(t) }, true},
		{"DBStoreWalk", func(t *testing.T) Store { return walkOnlyStore{newTestDBStore(t)} }, false},
		{"MemDBStoreList", func(t *testing.T) Store { return NewMemDBStore() }, true},
	}
	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.newStore(t)
			_, ok := store.(Store2)
			assert.Equal(t, ok, tc.wantStore2)
			testListObjects(t, newTestBucket(t, store))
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
