package gcsemu

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"gotest.tools/v3/assert"
)

const (
	invalidBucketName = "fullstory-non-existant-bucket"
)

var (
	testCases = []struct {
		name string
		f    func(t *testing.T, bh BucketHandle)
	}{
		{"Basics", testBasics},
		{"MultipleFiles", testMultipleFiles},
		{"HugeFile", testHugeFile},
		{"HugeFile_MultipleOfChunkSize", testHugeFileMultipleOfChunkSize},
		{"HugeFileWithConditional", testHugeFileWithConditional},
		{"ConditionalUpdates", testConditionalUpdates},
		{"GenNotMatchDoesntExist", testGenNotMatchDoesntExist},
		{"CopyBasics", testCopyBasics},
		{"Compose", testCompose},
		{"CopyMetadata", testCopyMetadata},
		{"CopyConditionals", testCopyConditionals},
		{"RangeRead", testRangeRead},
		{"Checksums", testChecksums},
	}
)

const (
	v1      = `This file is for gcsemu_intg_test.go, please ignore (v1)`
	v2      = `This file is for gcsemu_intg_test.go, please ignore (this is version 2)`
	source1 = `This is source file number 1`
	source2 = `This is source file number 2`
)

type BucketHandle struct {
	Name string
	*storage.BucketHandle
}

func initBucket(t *testing.T, bh BucketHandle) {
	ctx := context.Background()

	_ = bh.Delete(ctx)
	err := bh.Create(ctx, "dev", &storage.BucketAttrs{})
	assert.NilError(t, err, "failed")

	attrs, err := bh.Attrs(ctx)
	assert.NilError(t, err, "failed")
	assert.Equal(t, bh.Name, attrs.Name, "wrong")
}

func testBasics(t *testing.T, bh BucketHandle) {
	const name = "gscemu-test/1.txt"
	ctx := context.Background()
	oh := bh.Object(name)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	err := oh.Delete(ctx)
	if err != nil {
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
	}

	// Should not exist.
	_, err = oh.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	// Checker funcs
	checkAttrs := func(attrs *storage.ObjectAttrs, content string, metagen int64) {
		assert.Equal(t, name, attrs.Name, "wrong")
		assert.Equal(t, bh.Name, attrs.Bucket, "wrong")
		assert.Equal(t, int64(len(content)), attrs.Size, "wrong")
		assert.Equal(t, metagen, attrs.Metageneration, "wrong")
		checkSum := md5.Sum([]byte(content))
		assert.DeepEqual(t, checkSum[:], attrs.MD5)
	}

	checkObject := func(content string, metagen int64) *storage.ObjectAttrs {
		attrs, err := oh.Attrs(ctx)
		assert.NilError(t, err, "failed")
		checkAttrs(attrs, content, metagen)

		r, err := oh.NewReader(ctx)
		assert.NilError(t, err, "failed")
		data, err := io.ReadAll(r)
		assert.NilError(t, err, "failed")
		assert.NilError(t, r.Close(), "failed")
		assert.Equal(t, content, string(data), "wrong data")
		return attrs
	}

	// Create the object.
	w := oh.NewWriter(ctx)
	assert.NilError(t, write(w, v1), "failed")
	checkAttrs(w.Attrs(), v1, 1)

	// Read the object.
	attrs := checkObject(v1, 1)
	assert.Assert(t, attrs.Generation != 0, "expected non-zero")
	gen := attrs.Generation

	// Update the object to version 2.  Also test MD5 setting.
	w = oh.NewWriter(ctx)
	checkSum := md5.Sum([]byte(v2))
	w.MD5 = checkSum[:]
	assert.NilError(t, write(w, v2), "failed")
	checkAttrs(w.Attrs(), v2, 1)
	assert.Assert(t, gen != w.Attrs().Generation, "expected different gen")
	gen = w.Attrs().Generation

	// Read the object again.
	attrs = checkObject(v2, 1)
	assert.Equal(t, gen, attrs.Generation, "expected same gen")

	// Update the attrs.
	attrs, err = oh.Update(ctx, storage.ObjectAttrsToUpdate{
		ContentType: "text/plain",
	})
	assert.NilError(t, err, "failed")
	checkAttrs(attrs, v2, 2)
	assert.Equal(t, "text/plain", attrs.ContentType, "wrong")
	assert.Equal(t, gen, attrs.Generation, "expected same gen")

	// Delete the object.
	assert.NilError(t, oh.Delete(ctx), "failed")

	// Should not exist.
	_, err = oh.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	// Should not be able to update attrs.
	_, err = oh.Update(ctx, storage.ObjectAttrsToUpdate{
		ContentType: "text/plain",
	})
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
}

func testMultipleFiles(t *testing.T, bh BucketHandle) {
	dir := "multi-test/"
	ctx := context.Background()

	files := []string{"file1", "file2", "file3"}
	for _, f := range files {
		oh := bh.Object(dir + f)
		w := oh.NewWriter(ctx)
		assert.NilError(t, write(w, v1), "failed to write file %s", dir+f)
	}

	iter := bh.Objects(ctx, &storage.Query{Prefix: dir})
	for _, f := range files {
		obj, err := iter.Next()
		assert.NilError(t, err, "failed to fetch next object")
		assert.Equal(t, dir+f, obj.Name, "wrong filename")
	}

	// No more objects should exist
	_, err := iter.Next()
	assert.Equal(t, iterator.Done, err, "iteration not finished or failed after first bucket object")
}

// Tests resumable GCS uploads.
func testHugeFile(t *testing.T, bh BucketHandle) {
	doHugeFile(t, bh, "gscemu-test/huge.txt", googleapi.DefaultUploadChunkSize+4*1024*1024)
}

func testHugeFileMultipleOfChunkSize(t *testing.T, bh BucketHandle) {
	doHugeFile(t, bh, "gscemu-test/huge_multiple.txt", googleapi.DefaultUploadChunkSize*4)
}

func doHugeFile(t *testing.T, bh BucketHandle, name string, size int) {
	ctx := context.Background()
	oh := bh.Object(name)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	err := oh.Delete(ctx)
	if err != nil {
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
	}

	// Should not exist.
	_, err = oh.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	// Create the object.
	w := oh.NewWriter(ctx)
	hash, err := writeHugeObject(t, w, size)
	assert.NilError(t, err, "failed")

	attrs, err := oh.Attrs(ctx)
	assert.NilError(t, err, "failed")
	assert.Equal(t, size, int(attrs.Size), "wrong")
	assert.DeepEqual(t, hash, attrs.MD5)
}

func writeHugeObject(t *testing.T, w *storage.Writer, sz int) ([]byte, error) {
	data := []byte(`0123456789ABCDEF`)
	hash := md5.New()
	for i := 0; i < sz/len(data); i++ {
		n, err := w.Write(data)
		_, _ = hash.Write(data)
		assert.NilError(t, err, "failed")
		assert.Equal(t, n, len(data), "short write")
	}
	return hash.Sum(nil), w.Close()
}

// Tests resumable GCS uploads.
func testHugeFileWithConditional(t *testing.T, bh BucketHandle) {
	const name = "gscemu-test/huge2.txt"
	const size = googleapi.DefaultUploadChunkSize*2 + 1024

	ctx := context.Background()
	oh := bh.Object(name)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	err := oh.Delete(ctx)
	if err != nil {
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
	}

	// Should not exist.
	_, err = oh.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	// Create the object.
	w := oh.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	hash, err := writeHugeObject(t, w, size)
	assert.NilError(t, err, "failed")

	attrs, err := oh.Attrs(ctx)
	assert.NilError(t, err, "failed")
	assert.Equal(t, size, int(attrs.Size), "wrong")
	assert.DeepEqual(t, hash, attrs.MD5)

	// Should fail this time.
	w = oh.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	_, err = writeHugeObject(t, w, size)
	assert.Equal(t, http.StatusPreconditionFailed, httpStatusCodeOf(err), "wrong error %T: %s", err, err)
}

func testConditionalUpdates(t *testing.T, bh BucketHandle) {
	const name = "gscemu-test/2.txt"
	ctx := context.Background()
	oh := bh.Object(name)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	err := oh.Delete(ctx)
	if err != nil {
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
	}

	// Ensure write fails
	w := oh.If(storage.Conditions{GenerationMatch: 1}).NewWriter(ctx)
	err = write(w, "bogus")
	assert.Equal(t, http.StatusPreconditionFailed, httpStatusCodeOf(err), "wrong error %T: %s", err, err)

	// Now actually write it.
	w = oh.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	assert.NilError(t, write(w, v1), "failed")
	attrs := w.Attrs()
	t.Logf("attrs.Generation=%d attrs.Metageneration=%d", attrs.Generation, attrs.Metageneration)

	expectFailConds := func(expectCode int, conds storage.Conditions) {
		// Ensure attr update fails.
		_, err = oh.If(conds).Update(ctx, storage.ObjectAttrsToUpdate{ContentType: "text/plain"})
		assert.Equal(t, expectCode, httpStatusCodeOf(err), "wrong error %T: %s", err, err)

		// Ensure write fails
		w := oh.If(conds).NewWriter(ctx)
		err = write(w, "bogus")
		assert.Equal(t, expectCode, httpStatusCodeOf(err), "wrong error %T: %s", err, err)

		// Ensure delete fails
		err = oh.If(conds).Delete(ctx)
		assert.Equal(t, expectCode, httpStatusCodeOf(err), "wrong error %T: %s", err, err)
	}

	for i, conds := range []storage.Conditions{
		{
			DoesNotExist: true,
		},
		{
			GenerationMatch: attrs.Generation + 1,
		},
		{
			MetagenerationMatch: attrs.Metageneration + 1,
		},
		{
			GenerationMatch:     attrs.Generation,
			MetagenerationMatch: attrs.Metageneration + 1,
		},
		{
			GenerationMatch:     attrs.Generation + 1,
			MetagenerationMatch: attrs.Metageneration,
		},
		{
			GenerationNotMatch: attrs.Generation,
		},
		{
			MetagenerationNotMatch: attrs.Metageneration,
		},
		{
			GenerationNotMatch:  attrs.Generation,
			MetagenerationMatch: attrs.Metageneration,
		},
		{
			GenerationMatch:        attrs.Generation,
			MetagenerationNotMatch: attrs.Metageneration,
		},
	} {
		t.Logf("case %d", i)
		expectCode := http.StatusPreconditionFailed
		if i >= 5 {
			// For some reason, "not match" cases return 304 rather than 412.
			expectCode = http.StatusNotModified
		}
		expectFailConds(expectCode, conds)
	}

	// Actually update the attrs.
	attrs, err = oh.If(storage.Conditions{
		GenerationMatch:     attrs.Generation,
		MetagenerationMatch: attrs.Metageneration,
	}).Update(ctx, storage.ObjectAttrsToUpdate{
		ContentType: "text/plain",
	})
	assert.NilError(t, err, "failed")

	// Actually update the content.
	w = oh.If(storage.Conditions{
		GenerationMatch:     attrs.Generation,
		MetagenerationMatch: attrs.Metageneration,
	}).NewWriter(ctx)
	assert.NilError(t, write(w, v2), "failed")
	attrs = w.Attrs()

	// Actually delete.
	err = oh.If(storage.Conditions{
		GenerationMatch:     attrs.Generation,
		MetagenerationMatch: attrs.Metageneration,
	}).Delete(ctx)
	assert.NilError(t, err, "failed")

	// Should not exist.
	_, err = oh.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
}

func testGenNotMatchDoesntExist(t *testing.T, bh BucketHandle) {
	// How does generation not match interact with a non-existent file?

	const name = "gscemu-test-gen-not-match.txt"
	ctx := context.Background()
	oh := bh.Object(name)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	err := oh.Delete(ctx)
	if err != nil {
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))
	}

	// Write should fail on non-existent object, even though the generation doesn't match.
	w := oh.If(storage.Conditions{GenerationNotMatch: 1}).NewWriter(ctx)
	err = write(w, "bogus")
	assert.Equal(t, http.StatusPreconditionFailed, httpStatusCodeOf(err), "wrong error %T: %s", err, err)
}

func testCopyBasics(t *testing.T, bh BucketHandle) {
	ctx := context.Background()

	file1 := "file-1"
	file2 := "file-1-again"

	src := bh.Object(file1)
	dest := bh.Object(file2)

	// Forcibly delete the object at the start, make sure it doesn't exist.
	_ = src.Delete(ctx)
	_ = dest.Delete(ctx)

	// Should not exist.
	_, err := src.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	// Create the object.
	w := src.NewWriter(ctx)
	n, err := io.Copy(w, strings.NewReader(v1))
	assert.NilError(t, err, "failed")
	assert.Equal(t, n, int64(len(v1)), "wrong length")
	assert.NilError(t, w.Close(), "failed")

	// Wait a ms to ensure different timestamps.
	time.Sleep(time.Millisecond)

	// Copy the object
	destAttrs, err := dest.CopierFrom(src).Run(ctx)
	assert.NilError(t, err, "failed to copy")

	// Read the object.
	r, err := dest.NewReader(ctx)
	assert.NilError(t, err, "failed")
	data, err := io.ReadAll(r)
	assert.NilError(t, err, "failed")
	assert.NilError(t, r.Close(), "failed")
	assert.Equal(t, string(data), v1, "wrong data")

	// Check the metadata reread correct
	reDestAttrs, err := dest.Attrs(ctx)
	assert.NilError(t, err, "failed")
	assert.DeepEqual(t, destAttrs, reDestAttrs)

	// Check the metadata was copied and makes sense.
	srcAttrs, err := src.Attrs(ctx)
	assert.NilError(t, err, "failed")
	expectAttrs := *srcAttrs

	// Some things should be different
	assert.Assert(t, srcAttrs.Name != destAttrs.Name, "should not equal: %s", destAttrs.Name)
	expectAttrs.Name = destAttrs.Name

	assert.Assert(t, srcAttrs.MediaLink != destAttrs.MediaLink, "should not equal: %s", destAttrs.MediaLink)
	expectAttrs.MediaLink = destAttrs.MediaLink

	assert.Assert(t, srcAttrs.Generation != destAttrs.Generation, "should not equal: %d", destAttrs.Generation)
	expectAttrs.Generation = destAttrs.Generation

	assert.Assert(t, srcAttrs.Created != destAttrs.Created, "should not equal: %s", destAttrs.Created)
	expectAttrs.Created = destAttrs.Created

	assert.Assert(t, srcAttrs.Updated != destAttrs.Updated, "should not equal: %s", destAttrs.Updated)
	expectAttrs.Updated = destAttrs.Updated

	expectAttrs.Etag = destAttrs.Etag

	// Rest should be same
	assert.DeepEqual(t, expectAttrs, *destAttrs)

	// Delete the object.
	assert.NilError(t, src.Delete(ctx), "failed")
	assert.NilError(t, dest.Delete(ctx), "failed")

	// Copy an object that doesn't exist
	_, err = dest.CopierFrom(src).Run(ctx)
	assert.Equal(t, http.StatusNotFound, httpStatusCodeOf(err), "wrong error %T: %s", err, err)
}

func testCompose(t *testing.T, bh BucketHandle) {
	ctx := context.Background()

	srcFiles := []string{source1, source2}
	srcGens := []int64{0, 0}
	manualCompose := ""
	dstName := "gcs-test-data/dest.txt"
	dstNameSecondary := "gcs-test-data/dest-secondary.txt"

	srcs := make([]*storage.ObjectHandle, len(srcFiles))
	for i, src := range srcFiles {
		name := fmt.Sprintf("gcs-test-sources/src-%d.txt", i)
		srcs[i] = bh.Object(name)
		// Forcibly delete the object at the start, make sure it doesn't exist.
		_ = srcs[i].Delete(ctx)

		// Should not exist.
		_, err := srcs[i].Attrs(ctx)
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

		// Create the object.
		w := srcs[i].NewWriter(ctx)
		w.ContentType = "text/csv"
		n, err := io.Copy(w, strings.NewReader(src))
		assert.NilError(t, err, "failed")
		assert.Equal(t, n, int64(len(src)), "wrong length")
		assert.NilError(t, w.Close(), "failed")
		srcGens[i] = w.Attrs().Generation

		manualCompose += src
	}

	dest := bh.Object(dstName)

	destSecondary := bh.Object(dstNameSecondary)
	err := destSecondary.Delete(ctx) // this one needs to be deleted to start
	assert.Assert(t, err == nil || errors.Is(err, storage.ErrObjectNotExist), "failed to delete secondary")

	composer := dest.ComposerFrom(srcs...)
	composer.ContentType = "text/plain"
	attrs, err := composer.Run(ctx)
	assert.NilError(t, err, "failed to run compose")

	assert.Equal(t, dest.BucketName(), attrs.Bucket, "bucket doesn't match")
	assert.Equal(t, dest.ObjectName(), attrs.Name, "object name doesn't match")
	assert.Equal(t, "text/plain", attrs.ContentType, "content type doesn't match")
	r, err := dest.NewReader(ctx)
	assert.NilError(t, err, "failed to create reader for composed file")
	data, err := io.ReadAll(r)
	assert.NilError(t, err, "failed to read from composed file")
	assert.NilError(t, r.Close(), "failed to close composed file reader")
	assert.Equal(t, manualCompose, string(data), "content doesn't match")

	// Issue the same request with incorrect generation on a source.
	composer = dest.If(storage.Conditions{GenerationMatch: attrs.Generation}).ComposerFrom(
		srcs[0].If(storage.Conditions{GenerationMatch: srcGens[0]}),     // correct
		srcs[1].If(storage.Conditions{GenerationMatch: srcGens[1] + 1})) // incorrect
	composer.ContentType = "text/plain"
	_, err = composer.Run(ctx)
	assert.ErrorContains(t, err, "googleapi: Error 412")
	assert.Equal(t, http.StatusPreconditionFailed, httpStatusCodeOf(err), "expected precondition failed")

	// Issue the same request with incorrect generation on the destination.
	composer = dest.If(storage.Conditions{DoesNotExist: true}).ComposerFrom(
		srcs[0].If(storage.Conditions{GenerationMatch: srcGens[0]}),
		srcs[1].If(storage.Conditions{GenerationMatch: srcGens[1]}))
	composer.ContentType = "text/plain"
	_, err = composer.Run(ctx)
	assert.ErrorContains(t, err, "googleapi: Error 412")
	assert.Equal(t, http.StatusPreconditionFailed, httpStatusCodeOf(err), "expected precondition failed")

	// Issue the a request does not exist destination.
	composer = destSecondary.If(storage.Conditions{DoesNotExist: true}).ComposerFrom(
		srcs[0].If(storage.Conditions{GenerationMatch: srcGens[0]}),
		srcs[1].If(storage.Conditions{GenerationMatch: srcGens[1]}))
	composer.ContentType = "text/plain"
	_, err = composer.Run(ctx)
	assert.NilError(t, err, "failed to run compose")
	// The resulting data should be correct (like in the original test).
	r, err = destSecondary.NewReader(ctx)
	assert.NilError(t, err, "failed to create reader for composed file")
	data, err = io.ReadAll(r)
	assert.NilError(t, err, "failed to read from composed file")
	assert.NilError(t, r.Close(), "failed to close composed file reader")
	assert.Equal(t, manualCompose, string(data), "content doesn't match")

	// Use the new destination as the source for another compose. This is how we append
	// Additionally, use generation conditions for all of the source objects.
	composer = dest.ComposerFrom(
		dest.If(storage.Conditions{GenerationMatch: attrs.Generation}),
		srcs[0].If(storage.Conditions{GenerationMatch: srcGens[0]}))
	newAttrs, err := composer.Run(ctx)
	assert.NilError(t, err, "failed to run compose")
	assert.Equal(t, "", newAttrs.ContentType, "content type doesn't match")

	r, err = dest.NewReader(ctx)
	assert.NilError(t, err, "failed to create reader for composed file")
	data, err = io.ReadAll(r)
	assert.NilError(t, err, "failed to read from composed file")
	assert.NilError(t, r.Close(), "failed to close composed file reader")
	assert.Equal(t, manualCompose+source1, string(data), "content doesn't match")

	// Make sure we get a 404 if the source doesn't exist
	dneObj := bh.Object("dneObject")
	_ = dneObj.Delete(ctx)
	// Should not exist.
	_, err = dneObj.Attrs(ctx)
	assert.Check(t, errors.Is(err, storage.ErrObjectNotExist))

	composer = dest.ComposerFrom(dneObj)
	_, err = composer.Run(ctx)
	assert.Equal(t, http.StatusNotFound, httpStatusCodeOf(err), "wrong error returned")
}

func testCopyMetadata(t *testing.T, bh BucketHandle) {
	// TODO(dk): Metadata-rewriting on copy is not currently implemented.
	t.Skip()
}

func testCopyConditionals(t *testing.T, bh BucketHandle) {
	// TODO(dk): Conditional support for copy is not currently implemented.
	t.Skip()
}

func testListBuckets(t *testing.T, gcsClient *storage.Client, expect []string) {
	it := gcsClient.Buckets(context.Background(), "")
	var results []string
	for {
		bucket, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		assert.NilError(t, err)
		t.Log(bucket.Name)
		results = append(results, bucket.Name)
	}
	assert.DeepEqual(t, expect, results)
}

func testRangeRead(t *testing.T, bh BucketHandle) {
	ctx := context.Background()

	// --- Setup: plain object ---
	const plainName = "gcsemu-test/range-plain.bin"
	const plainContent = "AAABBBCCC"
	err := write(bh.Object(plainName).NewWriter(ctx), plainContent)
	assert.NilError(t, err, "write plain object failed")

	// --- Setup: gzip object ---
	const gzipName = "gcsemu-test/range-gzip.bin"
	const gzipPlaintext = "AAABBBCCCDDDEEEFFFGGGHHHIIIJJJKKKLLLMMMNNNOOOPPP"
	var compressed bytes.Buffer
	gw := gzip.NewWriter(&compressed)
	_, err = gw.Write([]byte(gzipPlaintext))
	assert.NilError(t, err)
	assert.NilError(t, gw.Close())
	compressedBytes := compressed.Bytes()

	w := bh.Object(gzipName).NewWriter(ctx)
	w.ContentEncoding = "gzip"
	w.ContentType = "application/octet-stream"
	_, err = io.Copy(w, bytes.NewReader(compressedBytes))
	assert.NilError(t, err)
	assert.NilError(t, w.Close())

	//
	// CE=none, AE=none (default, no ReadCompressed): range reads work normally.
	//

	t.Run("plain/full_read", func(t *testing.T) {
		r, err := bh.Object(plainName).NewReader(ctx)
		assert.NilError(t, err)
		data, err := io.ReadAll(r)
		assert.NilError(t, err)
		assert.NilError(t, r.Close())
		assert.Equal(t, plainContent, string(data))
	})

	for _, tc := range []struct {
		name   string
		offset int64
		length int64
		expect string
	}{
		{"first", 0, 3, "AAA"},
		{"middle", 3, 3, "BBB"},
		{"last", 6, 3, "CCC"},
		{"open_ended", 3, -1, "BBBCCC"},
	} {
		t.Run("plain/range_"+tc.name, func(t *testing.T) {
			r, err := bh.Object(plainName).NewRangeReader(ctx, tc.offset, tc.length)
			assert.NilError(t, err)
			data, err := io.ReadAll(r)
			assert.NilError(t, err)
			assert.NilError(t, r.Close())
			assert.Equal(t, tc.expect, string(data))
		})
	}

	t.Run("plain/range_invalid", func(t *testing.T) {
		_, err := bh.Object(plainName).NewRangeReader(ctx, 100, 3)
		assert.Check(t, err != nil, "expected error for invalid range")
		var gerr *googleapi.Error
		assert.Check(t, errors.As(err, &gerr))
		assert.Equal(t, http.StatusRequestedRangeNotSatisfiable, gerr.Code)
	})

	//
	// CE=none, AE=gzip (ReadCompressed): should be identical to above since
	// there's nothing to transcode on a non-gzip object.
	//

	t.Run("plain_compressed/full_read", func(t *testing.T) {
		r, err := bh.Object(plainName).ReadCompressed(true).NewReader(ctx)
		assert.NilError(t, err)
		data, err := io.ReadAll(r)
		assert.NilError(t, err)
		assert.NilError(t, r.Close())
		assert.Equal(t, plainContent, string(data))
	})

	for _, tc := range []struct {
		name   string
		offset int64
		length int64
		expect string
	}{
		{"first", 0, 3, "AAA"},
		{"middle", 3, 3, "BBB"},
		{"open_ended", 3, -1, "BBBCCC"},
	} {
		t.Run("plain_compressed/range_"+tc.name, func(t *testing.T) {
			r, err := bh.Object(plainName).ReadCompressed(true).NewRangeReader(ctx, tc.offset, tc.length)
			assert.NilError(t, err)
			data, err := io.ReadAll(r)
			assert.NilError(t, err)
			assert.NilError(t, r.Close())
			assert.Equal(t, tc.expect, string(data))
		})
	}

	//
	// CE=gzip, AE=none (default, no ReadCompressed): server transcodes
	// (decompresses). GCS silently ignores Range headers when transcoding
	// and returns the full decompressed content. Verified against real GCS.
	//

	t.Run("gzip/full_read", func(t *testing.T) {
		r, err := bh.Object(gzipName).NewReader(ctx)
		assert.NilError(t, err)
		data, err := io.ReadAll(r)
		assert.NilError(t, err)
		assert.NilError(t, r.Close())
		assert.Equal(t, gzipPlaintext, string(data))
	})

	for _, tc := range []struct {
		name   string
		offset int64
		length int64
	}{
		{"from_start", 0, 3},
		{"from_middle", 3, 3},
		{"open_ended", 3, -1},
	} {
		t.Run("gzip/range_"+tc.name, func(t *testing.T) {
			r, err := bh.Object(gzipName).NewRangeReader(ctx, tc.offset, tc.length)
			assert.NilError(t, err)
			data, err := io.ReadAll(r)
			assert.NilError(t, err)
			assert.NilError(t, r.Close())
			assert.Equal(t, gzipPlaintext, string(data))
		})
	}

	//
	// CE=gzip, AE=gzip (ReadCompressed): no server transcoding, client
	// receives raw compressed bytes. Range behavior in this mode is unclear
	// -- log results to verify against real GCS.
	//

	t.Run("gzip_compressed/full_read", func(t *testing.T) {
		r, err := bh.Object(gzipName).ReadCompressed(true).NewReader(ctx)
		assert.NilError(t, err)
		data, err := io.ReadAll(r)
		assert.NilError(t, err)
		assert.NilError(t, r.Close())
		t.Logf("got %d bytes (compressed=%d, plaintext=%d)", len(data), len(compressedBytes), len(gzipPlaintext))
		assert.DeepEqual(t, compressedBytes, data)
	})

	for _, tc := range []struct {
		name   string
		offset int64
		length int64
	}{
		{"from_start", 0, 3},
		{"from_middle", 3, 3},
		{"open_ended", 3, -1},
	} {
		t.Run("gzip_compressed/range_"+tc.name, func(t *testing.T) {
			r, err := bh.Object(gzipName).ReadCompressed(true).NewRangeReader(ctx, tc.offset, tc.length)
			assert.NilError(t, err)
			data, err := io.ReadAll(r)
			assert.NilError(t, err)
			assert.NilError(t, r.Close())

			var expect []byte
			if tc.length == -1 {
				expect = compressedBytes[tc.offset:]
			} else {
				expect = compressedBytes[tc.offset : tc.offset+tc.length]
			}
			assert.DeepEqual(t, expect, data)
		})
	}
}

// Tests that every object carries the CRC32C GCS calculates, however it was
// written; that a write whose supplied CRC32C doesn't match is rejected; and
// that reads carry the CRC32C the client verifies.
func testChecksums(t *testing.T, bh BucketHandle) {
	const prefix = "gcsemu-checksums/"
	ctx := context.Background()
	crcOf := func(s string) uint32 {
		return crc32.Checksum([]byte(s), crc32.MakeTable(crc32.Castagnoli))
	}
	// put writes content to oh in chunks of chunkSize (0 for one request),
	// sending crc as its CRC32C unless it is nil.
	put := func(oh *storage.ObjectHandle, content string, chunkSize int, crc *uint32) (*storage.ObjectAttrs, error) {
		w := oh.NewWriter(ctx)
		w.ChunkSize = chunkSize
		if crc != nil {
			w.CRC32C, w.SendCRC32C = *crc, true
		}
		_, err := io.Copy(w, strings.NewReader(content))
		if cerr := w.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return nil, err
		}
		return w.Attrs(), nil
	}
	// mustNotExist deletes oh, if it's there, before a write that should fail.
	mustNotExist := func(t *testing.T, oh *storage.ObjectHandle) {
		err := oh.Delete(ctx)
		assert.Assert(t, err == nil || errors.Is(err, storage.ErrObjectNotExist), "failed to delete %s", oh.ObjectName())
	}
	large := strings.Repeat(v2, googleapi.MinUploadChunkSize/len(v2)+100) // more than one chunk

	for _, tc := range []struct {
		name      string
		content   string
		chunkSize int
		sendCRC   bool
	}{
		// One request without a checksum; the client checks the one returned.
		{"SingleRequest", v1, 0, false},
		// One request with the client's checksum in the object's metadata.
		{"SingleRequestInChunk", v1, googleapi.MinUploadChunkSize, false},
		{"SingleRequestSendCRC32C", v1, 0, true},
		// Resumable, with the client's checksum in the last request's X-Goog-Hash.
		{"Resumable", large, googleapi.MinUploadChunkSize, false},
		// Resumable, with the user's checksum in the object's metadata.
		{"ResumableSendCRC32C", large, googleapi.MinUploadChunkSize, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := crcOf(tc.content)
			var send *uint32
			if tc.sendCRC {
				send = &want
			}
			oh := bh.Object(prefix + tc.name)
			attrs, err := put(oh, tc.content, tc.chunkSize, send)
			assert.NilError(t, err, "failed to write")
			assert.Equal(t, want, attrs.CRC32C, "wrong CRC32C written")

			attrs, err = oh.Attrs(ctx)
			assert.NilError(t, err, "failed to get attrs")
			assert.Equal(t, want, attrs.CRC32C, "wrong CRC32C in attrs")

			// The reader verifies the object's CRC32C as it reads it.
			r, err := oh.NewReader(ctx)
			assert.NilError(t, err, "failed to create reader")
			data, err := io.ReadAll(r)
			assert.NilError(t, err, "failed to read")
			assert.NilError(t, r.Close())
			assert.Equal(t, tc.content, string(data), "content doesn't match")
			assert.Equal(t, want, r.Attrs.CRC32C, "wrong CRC32C read")

			if !tc.sendCRC {
				return
			}
			// A write whose CRC32C doesn't match is rejected, and leaves no object.
			bad := bh.Object(prefix + tc.name + "-mismatch")
			mustNotExist(t, bad)
			wrong := want + 1
			_, err = put(bad, tc.content, tc.chunkSize, &wrong)
			assert.Equal(t, http.StatusBadRequest, httpStatusCodeOf(err), "expected bad request: %v", err)
			_, err = bad.Attrs(ctx)
			assert.Check(t, errors.Is(err, storage.ErrObjectNotExist), "mismatched write left an object: %v", err)
		})
	}

	t.Run("Compose", func(t *testing.T) {
		srcs := []*storage.ObjectHandle{bh.Object(prefix + "src-0"), bh.Object(prefix + "src-1")}
		for i, content := range []string{source1, source2} {
			_, err := put(srcs[i], content, 0, nil)
			assert.NilError(t, err, "failed to write source")
		}
		want := crcOf(source1 + source2)

		attrs, err := bh.Object(prefix + "joined").ComposerFrom(srcs...).Run(ctx)
		assert.NilError(t, err, "failed to compose")
		assert.Equal(t, want, attrs.CRC32C, "wrong composed CRC32C")

		// A compose whose CRC32C doesn't match is rejected, and leaves no object.
		dst := bh.Object(prefix + "joined-checked")
		mustNotExist(t, dst)
		c := dst.ComposerFrom(srcs...)
		c.CRC32C, c.SendCRC32C = want+1, true
		_, err = c.Run(ctx)
		assert.Equal(t, http.StatusBadRequest, httpStatusCodeOf(err), "expected bad request: %v", err)
		_, err = dst.Attrs(ctx)
		assert.Check(t, errors.Is(err, storage.ErrObjectNotExist), "mismatched compose left an object: %v", err)

		c = dst.ComposerFrom(srcs...)
		c.CRC32C, c.SendCRC32C = want, true
		attrs, err = c.Run(ctx)
		assert.NilError(t, err, "failed to compose with matching CRC32C")
		assert.Equal(t, want, attrs.CRC32C, "wrong composed CRC32C")
	})

	t.Run("Copy", func(t *testing.T) {
		src := bh.Object(prefix + "copy-src")
		_, err := put(src, v2, 0, nil)
		assert.NilError(t, err, "failed to write source")

		attrs, err := bh.Object(prefix + "copy-dst").CopierFrom(src).Run(ctx)
		assert.NilError(t, err, "failed to copy")
		assert.Equal(t, crcOf(v2), attrs.CRC32C, "wrong copied CRC32C")
	})
}

func write(w *storage.Writer, content string) error {
	n, err := io.Copy(w, strings.NewReader(content))
	if err != nil {
		return err
	}
	if n != int64(len(content)) {
		panic("not all content sent")
	}
	return w.Close()
}
