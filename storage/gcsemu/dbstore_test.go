package gcsemu

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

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

func blobCount(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(filepath.Join(dir, dbDirName, "blobs"), func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			n++
		}
		return err
	})
	assert.NilError(t, err)
	return n
}

func TestDBStoreGarbageCollection(t *testing.T) {
	dir := t.TempDir()
	s := NewDBStore(dir)
	s.gcGrace = 0
	t.Cleanup(func() { _ = s.Close() })

	assert.NilError(t, s.CreateBucket("b1"))
	assert.NilError(t, s.CreateBucket("b2"))
	assert.NilError(t, s.Add("b1", "x", []byte("one"), newMeta()))
	assert.NilError(t, s.Add("b1", "x", []byte("two"), newMeta())) // orphans "one"
	assert.NilError(t, s.Add("b1", "y", []byte("two"), newMeta())) // shares a blob with x
	assert.NilError(t, s.Add("b1", "z", []byte("three"), newMeta()))
	assert.NilError(t, s.Delete("b1", "z")) // orphans "three"
	copied, err := s.Copy("b1", "x", "b2", "x")
	assert.NilError(t, err)
	assert.Assert(t, copied)
	assert.Equal(t, blobCount(t, dir), 3) // one, two, three; the copy shares "two"

	assert.NilError(t, s.CollectGarbage(context.Background()))
	assert.Equal(t, blobCount(t, dir), 1)

	for _, tc := range []struct{ bucket, name string }{{"b1", "x"}, {"b1", "y"}, {"b2", "x"}} {
		_, contents, err := s.Get(dontNeedUrls, tc.bucket, tc.name)
		assert.NilError(t, err)
		assert.Equal(t, string(contents), "two")
	}

	// A blob referenced only from a bucket that isn't open yet is still live.
	assert.NilError(t, s.Add("b2", "w", []byte("only-in-b2"), newMeta()))
	assert.NilError(t, s.Close())
	s2 := NewDBStore(dir)
	s2.gcGrace = 0
	t.Cleanup(func() { _ = s2.Close() })
	assert.NilError(t, s2.CollectGarbage(context.Background()))
	assert.Equal(t, blobCount(t, dir), 2)
	_, contents, err := s2.Get(dontNeedUrls, "b2", "w")
	assert.NilError(t, err)
	assert.Equal(t, string(contents), "only-in-b2")

	// Deleting a bucket leaves its blobs until the next collection, and shared blobs stay.
	assert.NilError(t, s2.Delete("b2", ""))
	assert.Equal(t, blobCount(t, dir), 2)
	assert.NilError(t, s2.CollectGarbage(context.Background()))
	assert.Equal(t, blobCount(t, dir), 1)
	_, contents, err = s2.Get(dontNeedUrls, "b1", "x")
	assert.NilError(t, err)
	assert.Equal(t, string(contents), "two")
}

func TestDBStoreGarbageCollectionGrace(t *testing.T) {
	dir := t.TempDir()
	s := NewDBStore(dir)
	t.Cleanup(func() { _ = s.Close() })

	assert.NilError(t, s.Add("b", "x", []byte("one"), newMeta()))
	assert.NilError(t, s.Add("b", "x", []byte("two"), newMeta()))
	assert.NilError(t, s.CollectGarbage(context.Background()))
	assert.Equal(t, blobCount(t, dir), 2, "young blobs survive the default grace period")

	s.gcGrace = time.Millisecond
	time.Sleep(5 * time.Millisecond)
	assert.NilError(t, s.CollectGarbage(context.Background()))
	assert.Equal(t, blobCount(t, dir), 1)
}

func TestDBStoreReadRetriesWhenBlobCollected(t *testing.T) {
	s := NewMemStore()
	assert.NilError(t, s.Add("b", "x", []byte("one"), newMeta()))

	// Remove the blob behind the record's back; the read fails after retrying rather than returning bad data.
	h, err := s.getBucket("b", false)
	assert.NilError(t, err)
	rec, err := h.getRecord("x")
	assert.NilError(t, err)
	assert.NilError(t, s.blobs.remove(rec.Blob))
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
