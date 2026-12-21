package gcsemu

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"google.golang.org/api/storage/v1"
	"gotest.tools/v3/assert"
)

func newTestDBStore(t *testing.T) *dbstore {
	t.Helper()
	s := NewDBStore(t.TempDir())
	t.Cleanup(func() { assert.NilError(t, s.Close()) })
	return s
}

func TestDBStore(t *testing.T) {
	t.Run("Disk", func(t *testing.T) { testDBStoreSuite(t, newTestDBStore(t)) })
	t.Run("Mem", func(t *testing.T) { testDBStoreSuite(t, NewMemStore()) })
}

func testDBStoreSuite(t *testing.T, store Store) {
	gcsEmu := NewGcsEmu(Options{
		Store:   store,
		Verbose: true,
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

	bh := BucketHandle{Name: "db-bucket", BucketHandle: gcsClient.Bucket("db-bucket")}
	initBucket(t, bh)
	attrs, err := bh.Attrs(context.Background())
	assert.NilError(t, err)
	assert.Equal(t, bh.Name, attrs.Name)

	t.Parallel()
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.f(t, bh)
		})
	}

	t.Run("RawHttp", func(t *testing.T) {
		t.Parallel()
		testRawHttp(t, bh, http.DefaultClient, svr.URL)
	})

	t.Run("List Buckets", func(t *testing.T) {
		t.Parallel()
		testListBuckets(t, gcsClient, []string{"db-bucket"})
	})
}

// blobHashes returns the hash of every blob currently stored.
func blobHashes(t *testing.T, s *dbstore) []string {
	t.Helper()
	var ret []string
	switch b := s.blobs.(type) {
	case *fsBlobs:
		err := filepath.WalkDir(b.root, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				ret = append(ret, d.Name())
			}
			if os.IsNotExist(err) {
				return nil
			}
			return err
		})
		assert.NilError(t, err)
	case *memBlobs:
		b.mu.Lock()
		defer b.mu.Unlock()
		for hash := range b.data {
			ret = append(ret, hash)
		}
	default:
		t.Fatalf("unknown blob store %T", b)
	}
	sort.Strings(ret)
	return ret
}

func hashOf(s string) string {
	return hashContents([]byte(s))
}

func addStr(t *testing.T, s *dbstore, bucket, name, contents string) {
	t.Helper()
	assert.NilError(t, s.Add(bucket, name, []byte(contents), newMeta()))
}

func wantBlobs(t *testing.T, s *dbstore, contents ...string) {
	t.Helper()
	var want []string
	for _, c := range contents {
		want = append(want, hashOf(c))
	}
	sort.Strings(want)
	assert.DeepEqual(t, blobHashes(t, s), want)
}

func TestDBStoreBlobLifecycle(t *testing.T) {
	stores := map[string]func(t *testing.T) *dbstore{
		"Disk": func(t *testing.T) *dbstore { return newTestDBStore(t) },
		"Mem":  func(t *testing.T) *dbstore { return NewMemStore() },
	}
	for name, newStore := range stores {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			assert.NilError(t, s.CreateBucket("b1"))
			assert.NilError(t, s.CreateBucket("b2"))

			// Overwriting releases the old blob.
			addStr(t, s, "b1", "x", "one")
			wantBlobs(t, s, "one")
			addStr(t, s, "b1", "x", "two")
			wantBlobs(t, s, "two")

			// Rewriting the same bytes keeps the blob and the object's own reference.
			addStr(t, s, "b1", "x", "two")
			wantBlobs(t, s, "two")

			// A blob shared by several objects, in several buckets, stays until the last reference goes.
			addStr(t, s, "b1", "y", "two")
			copied, err := s.Copy("b1", "x", "b2", "x")
			assert.NilError(t, err)
			assert.Assert(t, copied)
			wantBlobs(t, s, "two")

			assert.NilError(t, s.Delete("b1", "x"))
			wantBlobs(t, s, "two")
			addStr(t, s, "b1", "y", "three") // y lets go of "two"
			wantBlobs(t, s, "two", "three")
			assert.NilError(t, s.Delete("b2", "x")) // the last reference to "two"
			wantBlobs(t, s, "three")

			// Metadata updates don't touch blobs.
			assert.NilError(t, s.UpdateMeta("b1", "y", newMeta(), 2))
			wantBlobs(t, s, "three")

			// Deleting a bucket releases what only it used, and keeps what others still use.
			addStr(t, s, "b2", "z", "three")
			addStr(t, s, "b2", "w", "four")
			wantBlobs(t, s, "three", "four")
			assert.NilError(t, s.Delete("b2", ""))
			wantBlobs(t, s, "three")
			assert.NilError(t, s.Delete("b1", "y"))
			wantBlobs(t, s)

			// Everything that's left behind is gone, and the store still works.
			addStr(t, s, "b1", "again", "five")
			wantBlobs(t, s, "five")
		})
	}
}

func TestDBStoreReferencesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	s := NewDBStore(dir)
	addStr(t, s, "b1", "x", "shared")
	addStr(t, s, "b2", "y", "shared")
	assert.NilError(t, s.Close())

	s2 := NewDBStore(dir)
	t.Cleanup(func() { _ = s2.Close() })
	assert.NilError(t, s2.Delete("b1", "x"))
	wantBlobs(t, s2, "shared")
	_, contents, err := s2.Get(dontNeedUrls, "b2", "y")
	assert.NilError(t, err)
	assert.Equal(t, string(contents), "shared")
	assert.NilError(t, s2.Delete("b2", "y"))
	wantBlobs(t, s2)
}

func TestDBStoreDeleteUnopenedBucket(t *testing.T) {
	dir := t.TempDir()
	s := NewDBStore(dir)
	addStr(t, s, "b1", "x", "only-here")
	addStr(t, s, "b1", "y", "shared")
	addStr(t, s, "b2", "z", "shared")
	assert.NilError(t, s.Close())

	s2 := NewDBStore(dir)
	t.Cleanup(func() { _ = s2.Close() })
	assert.Equal(t, len(s2.buckets), 0)
	assert.NilError(t, s2.Delete("b1", ""))
	assert.Equal(t, len(s2.buckets), 0)
	wantBlobs(t, s2, "shared")
}

func TestDBStoreReadRetriesWhenBlobRemoved(t *testing.T) {
	s := NewMemStore()
	assert.NilError(t, s.Add("b", "x", []byte("one"), newMeta()))

	// Remove the blob and its reference behind the record's back; the read fails after retrying rather than returning bad data.
	h, err := s.getBucket("b", false)
	assert.NilError(t, err)
	rec, err := h.getRecord("x")
	assert.NilError(t, err)
	assert.NilError(t, s.blobs.removeRef(rec.Blob, blobRef("b", "x")))
	_, _, err = s.Get(dontNeedUrls, "b", "x")
	assert.ErrorContains(t, err, "keeps disappearing")
}

func TestDBStoreLazyOpen(t *testing.T) {
	dir := t.TempDir()
	s := NewDBStore(dir)
	t.Cleanup(func() { _ = s.Close() })

	assert.NilError(t, s.Add("good", "x", []byte("one"), newMeta()))

	// A bucket whose database can't be opened fails only its own requests, and is retried later.
	badDb := filepath.Join(dir, dbDirName, "buckets", "bad", "db")
	assert.NilError(t, os.MkdirAll(filepath.Dir(badDb), 0777))
	assert.NilError(t, os.WriteFile(badDb, []byte("not a directory"), 0666))
	_, _, err := s.Get(dontNeedUrls, "bad", "x")
	assert.Assert(t, err != nil)
	_, _, err = s.Get(dontNeedUrls, "good", "x")
	assert.NilError(t, err)

	assert.NilError(t, os.Remove(badDb))
	assert.NilError(t, s.Add("bad", "x", []byte("two"), newMeta()))

	assert.NilError(t, s.Close()) // LevelDB allows one opener per directory

	// A fresh store opens buckets only when they're touched, but lists all of them.
	s2 := NewDBStore(dir)
	t.Cleanup(func() { _ = s2.Close() })
	assert.Equal(t, len(s2.buckets), 0)
	var names []string
	assert.NilError(t, s2.ListBuckets(context.Background(), dontNeedUrls, func(_ context.Context, b *storage.Bucket) error {
		names = append(names, b.Name)
		return nil
	}))
	assert.DeepEqual(t, names, []string{"bad", "good"})
	assert.Equal(t, len(s2.buckets), 0)

	meta, err := s2.GetMeta(dontNeedUrls, "good", "x")
	assert.NilError(t, err)
	assert.Equal(t, meta.Size, uint64(3))
	assert.Equal(t, len(s2.buckets), 1)
}

func TestDBStoreMissing(t *testing.T) {
	s := NewMemStore()
	meta, err := s.GetMeta(dontNeedUrls, "nope", "x")
	assert.NilError(t, err)
	assert.Assert(t, meta == nil)
	b, err := s.GetBucketMeta(dontNeedUrls, "nope")
	assert.NilError(t, err)
	assert.Assert(t, b == nil)
	assert.Assert(t, os.IsNotExist(s.Delete("nope", "x")))
	assert.Assert(t, os.IsNotExist(s.Delete("nope", "")))

	assert.NilError(t, s.CreateBucket("b"))
	assert.Assert(t, os.IsNotExist(s.Delete("b", "x")))
	assert.Assert(t, os.IsNotExist(s.UpdateMeta("b", "x", newMeta(), 2)))
	ok, err := s.Copy("b", "x", "b", "y")
	assert.NilError(t, err)
	assert.Assert(t, !ok)
}

func TestDBStoreGenerationIncreases(t *testing.T) {
	s := NewMemStore()
	var last int64
	for i := 0; i < 50; i++ {
		assert.NilError(t, s.Add("b", "x", []byte{byte(i)}, newMeta()))
		meta, err := s.GetMeta(dontNeedUrls, "b", "x")
		assert.NilError(t, err)
		assert.Assert(t, meta.Generation > last)
		last = meta.Generation
	}
}

func newMeta() *storage.Object {
	return &storage.Object{}
}

// Hammers a few objects with overwrites, deletes, copies, and bucket deletes from many goroutines, then checks that
// the blobs on hand are exactly the ones the remaining records need.
func TestDBStoreStress(t *testing.T) {
	stores := map[string]func(t *testing.T) *dbstore{
		"Disk": func(t *testing.T) *dbstore { return newTestDBStore(t) },
		"Mem":  func(t *testing.T) *dbstore { return NewMemStore() },
	}
	for name, newStore := range stores {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			buckets := []string{"b1", "b2", "b3"}
			names := []string{"a", "b", "c", "d"}
			contents := []string{"red", "green", "blue"}

			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(seed))
					for i := 0; i < 400; i++ {
						bucket := buckets[rng.Intn(len(buckets))]
						name := names[rng.Intn(len(names))]
						switch op := rng.Intn(20); {
						case op < 9:
							if err := s.Add(bucket, name, []byte(contents[rng.Intn(len(contents))]), newMeta()); err != nil {
								t.Errorf("add: %s", err)
								return
							}
						case op < 14:
							if err := s.Delete(bucket, name); err != nil && !os.IsNotExist(err) {
								t.Errorf("delete: %s", err)
								return
							}
						case op < 18:
							dst := buckets[rng.Intn(len(buckets))]
							if _, err := s.Copy(bucket, name, dst, names[rng.Intn(len(names))]); err != nil {
								t.Errorf("copy: %s", err)
								return
							}
						case op < 19:
							if err := s.Delete(bucket, ""); err != nil && !os.IsNotExist(err) {
								t.Errorf("delete bucket: %s", err)
								return
							}
						default:
							_, _, err := s.Get(dontNeedUrls, bucket, name)
							if err != nil {
								t.Errorf("get: %s", err)
								return
							}
						}
					}
				}(int64(g))
			}
			wg.Wait()

			live := map[string]bool{}
			for _, bucket := range buckets {
				err := s.List(context.Background(), dontNeedUrls, bucket, "", "", func(_ context.Context, obj *storage.Object) error {
					_, contents, err := s.Get(dontNeedUrls, bucket, obj.Name)
					if err != nil || contents == nil {
						return fmt.Errorf("get %s/%s: %v", bucket, obj.Name, err)
					}
					live[hashContents(contents)] = true
					return nil
				})
				if err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
			}
			var want []string
			for hash := range live {
				want = append(want, hash)
			}
			sort.Strings(want)
			assert.DeepEqual(t, blobHashes(t, s), want)
		})
	}
}
