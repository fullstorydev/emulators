package gcsemu

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httputil"
	"net/textproto"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	api "google.golang.org/api/storage/v1"
	"gotest.tools/v3/assert"
)

func testRawHttp(t *testing.T, bh BucketHandle, httpClient *http.Client, url string) {
	const name = "gscemu-test3.txt"
	const name2 = "gscemu-test4.txt"
	const delName = "gscemu-test-deletion.txt"     // used for successful deletion
	const delName2 = "gscemu-test-deletion-2.txt"  // used for not found deletion
	const missingName = "gscemu-test-missing.txt"  // used for not found HEAD
	const hashedName = "gscemu-test-hashed.txt"    // used for a resumable upload with X-Goog-Hash
	const badHashName = "gscemu-test-bad-hash.txt" // used for a resumable upload with a mismatched X-Goog-Hash

	expectMetaGen := int64(1)
	tcs := []struct {
		name          string
		makeRequest   func(*testing.T) *http.Request
		checkResponse func(*testing.T, *http.Response)
	}{
		{
			name: "rawGetObject",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/download/storage/v1/b/%s/o/%s?alt=media", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("GET", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)
				assert.Equal(t, v1, string(body))
				assert.DeepEqual(t, contentHashes(v1), googHashes(rsp))
			},
		},
		{
			name: "rawGetMeta",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("GET", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)

				var attrs api.Object
				err = json.NewDecoder(bytes.NewReader(body)).Decode(&attrs)
				assert.NilError(t, err)
				assert.Equal(t, name, attrs.Name)
				assert.Equal(t, bh.Name, attrs.Bucket)
				assert.Equal(t, uint64(len(v1)), attrs.Size)
				assert.Equal(t, expectMetaGen, attrs.Metageneration)
				assert.Equal(t, contentHashes(v1)["crc32c"], attrs.Crc32c)
			},
		},
		{
			name: "rawPatchMeta",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("PATCH", u, strings.NewReader(`{"metadata": {"type": "tabby"}}`))
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "application/json")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)

				expectMetaGen++

				var attrs api.Object
				err = json.NewDecoder(bytes.NewReader(body)).Decode(&attrs)
				assert.NilError(t, err)
				assert.Equal(t, name, attrs.Name)
				assert.Equal(t, bh.Name, attrs.Bucket)
				assert.Equal(t, uint64(len(v1)), attrs.Size)
				assert.Equal(t, expectMetaGen, attrs.Metageneration)
				assert.Equal(t, "tabby", attrs.Metadata["type"])
			},
		},
		{
			name: "rawDeleteObject-Success",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, delName)
				t.Log(u)
				req, err := http.NewRequest("DELETE", u, nil)
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "text/plain")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNoContent, rsp.StatusCode)
			},
		},
		{
			name: "rawDeleteObject-ObjectNotFound",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, delName2)
				t.Log(u)
				req, err := http.NewRequest("DELETE", u, nil)
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "text/plain")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNotFound, rsp.StatusCode)
			},
		},
		{
			name: "rawDeleteObject-BucketNotFound",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, invalidBucketName, delName)
				t.Log(u)
				req, err := http.NewRequest("DELETE", u, nil)
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "text/plain")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNotFound, rsp.StatusCode)
			},
		},
		{
			name: "rawDeleteBucket-BucketNotFound",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s", url, invalidBucketName)
				t.Log(u)
				req, err := http.NewRequest("DELETE", u, nil)
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "text/plain")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNotFound, rsp.StatusCode)
			},
		},
		{
			name: "rawUpload",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s", url, bh.Name, name2)
				t.Log(u)
				req, err := http.NewRequest("POST", u, strings.NewReader(v2))
				assert.NilError(t, err)
				req.Header.Set("Content-Type", "text/plain")
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)

				var attrs api.Object
				err = json.NewDecoder(bytes.NewReader(body)).Decode(&attrs)
				assert.NilError(t, err)
				assert.Equal(t, name2, attrs.Name)
				assert.Equal(t, bh.Name, attrs.Bucket)
				assert.Equal(t, uint64(len(v2)), attrs.Size)
				assert.Equal(t, int64(1), attrs.Metageneration)
				assert.Equal(t, contentHashes(v2)["crc32c"], attrs.Crc32c)
			},
		},
		{
			name: "rawResumableUpload-XGoogHash",
			makeRequest: func(t *testing.T) *http.Request {
				return resumableUploadRequest(t, httpClient, url, bh.Name, hashedName, v2, "crc32c="+contentHashes(v2)["crc32c"])
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Assert(t, rsp.StatusCode == http.StatusOK || rsp.StatusCode == http.StatusCreated, rsp.Status)

				var attrs api.Object
				err = json.NewDecoder(bytes.NewReader(body)).Decode(&attrs)
				assert.NilError(t, err)
				assert.Equal(t, hashedName, attrs.Name)
				assert.Equal(t, contentHashes(v2)["crc32c"], attrs.Crc32c)
			},
		},
		{
			name: "rawResumableUpload-XGoogHashMismatch",
			makeRequest: func(t *testing.T) *http.Request {
				return resumableUploadRequest(t, httpClient, url, bh.Name, badHashName, v2, "crc32c="+contentHashes(v1)["crc32c"])
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusBadRequest, rsp.StatusCode)
				_, err := bh.Object(badHashName).Attrs(context.Background())
				assert.Check(t, errors.Is(err, storage.ErrObjectNotExist), "mismatched upload left an object: %v", err)
			},
		},
		{
			name: "publicUrl",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/%s/%s?alt=media", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("GET", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)
				assert.Equal(t, v1, string(body))
				assert.DeepEqual(t, contentHashes(v1), googHashes(rsp))
			},
		},
		{
			name: "rawHeadMeta",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("HEAD", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)
				assert.Equal(t, 0, len(body), "HEAD response must not have a body")
			},
		},
		{
			name: "rawHeadMeta-ObjectNotFound",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, bh.Name, missingName)
				t.Log(u)
				req, err := http.NewRequest("HEAD", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNotFound, rsp.StatusCode)
			},
		},
		{
			name: "rawHeadMeta-BucketNotFound",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", url, invalidBucketName, name)
				t.Log(u)
				req, err := http.NewRequest("HEAD", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				assert.Equal(t, http.StatusNotFound, rsp.StatusCode)
			},
		},
		{
			name: "rawHeadObject",
			makeRequest: func(t *testing.T) *http.Request {
				u := fmt.Sprintf("%s/download/storage/v1/b/%s/o/%s?alt=media", url, bh.Name, name)
				t.Log(u)
				req, err := http.NewRequest("HEAD", u, nil)
				assert.NilError(t, err)
				return req
			},
			checkResponse: func(t *testing.T, rsp *http.Response) {
				body, err := io.ReadAll(rsp.Body)
				assert.NilError(t, err)
				assert.Equal(t, http.StatusOK, rsp.StatusCode)
				assert.Equal(t, 0, len(body), "HEAD response must not have a body")
				assert.Equal(t, int64(len(v1)), rsp.ContentLength)
				assert.DeepEqual(t, contentHashes(v1), googHashes(rsp))
			},
		},
	}

	ctx := context.Background()
	oh := bh.Object(name)

	// Create the object 1.
	w := oh.NewWriter(ctx)
	assert.NilError(t, write(w, v1))

	// Make sure object 2 is not there.
	_ = bh.Object(name2).Delete(ctx)

	// Make sure the object used for not found HEAD is not there.
	_ = bh.Object(missingName).Delete(ctx)

	// Make sure the objects for resumable uploads are not there.
	_ = bh.Object(hashedName).Delete(ctx)
	_ = bh.Object(badHashName).Delete(ctx)

	// batch setup
	// Create the object for successful deletion.
	w = bh.Object(delName).NewWriter(ctx)
	assert.NilError(t, write(w, v1))
	// Make sure object for not found deletion is not there.
	_ = bh.Object(delName2).Delete(ctx)

	// Run each test individually.
	for _, tc := range tcs {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			req := tc.makeRequest(t)
			rsp, err := httpClient.Do(req)
			assert.NilError(t, err)
			body, err := httputil.DumpResponse(rsp, true)
			assert.NilError(t, err)
			t.Log(string(body))
			tc.checkResponse(t, rsp)
		})
	}

	// Test X-Goog-Stored-Content-Encoding header on gzip objects.
	const gzipObjName = "gcsemu-raw-gzip.bin"
	var compressed bytes.Buffer
	{
		gw := gzip.NewWriter(&compressed)
		_, err := gw.Write([]byte("hello world"))
		assert.NilError(t, err)
		assert.NilError(t, gw.Close())

		ow := bh.Object(gzipObjName).NewWriter(ctx)
		ow.ContentEncoding = "gzip"
		ow.ContentType = "text/plain"
		_, err = io.Copy(ow, bytes.NewReader(compressed.Bytes()))
		assert.NilError(t, err)
		assert.NilError(t, ow.Close())
	}

	gzipHeaderTests := []struct {
		name           string
		acceptEncoding string
		rangeHeader    string
		wantStoredCE   string
	}{
		{
			name:           "gzip_transcoding",
			acceptEncoding: "",
			wantStoredCE:   "gzip",
		},
		{
			name:           "gzip_no_transcode",
			acceptEncoding: "gzip",
			wantStoredCE:   "gzip",
		},
		{
			name:           "gzip_transcoding_with_range",
			acceptEncoding: "",
			rangeHeader:    "bytes=0-2",
			wantStoredCE:   "gzip",
		},
		{
			name:           "gzip_no_transcode_with_range",
			acceptEncoding: "gzip",
			rangeHeader:    "bytes=0-2",
			wantStoredCE:   "gzip",
		},
	}

	for _, tc := range gzipHeaderTests {
		tc := tc
		t.Run("gzipHeaders/"+tc.name, func(t *testing.T) {
			u := fmt.Sprintf("%s/download/storage/v1/b/%s/o/%s?alt=media", url, bh.Name, gzipObjName)
			req, err := http.NewRequest("GET", u, nil)
			assert.NilError(t, err)
			if tc.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", tc.acceptEncoding)
			}
			if tc.rangeHeader != "" {
				req.Header.Set("Range", tc.rangeHeader)
			}

			rsp, err := httpClient.Do(req)
			assert.NilError(t, err)
			body, err := httputil.DumpResponse(rsp, true)
			assert.NilError(t, err)
			t.Log(string(body))

			assert.Equal(t, tc.wantStoredCE, rsp.Header.Get("X-Goog-Stored-Content-Encoding"),
				"X-Goog-Stored-Content-Encoding mismatch")
			if tc.rangeHeader == "" {
				// The hashes are of what's stored, even when the content is transcoded.
				assert.DeepEqual(t, contentHashes(compressed.String()), googHashes(rsp))
			}
		})
	}

	// batch setup again for batch deletion step
	// Create the object for successful deletion.
	w = bh.Object(delName).NewWriter(ctx)
	assert.NilError(t, write(w, v1))
	// Make sure object for not found deletion is not there.
	_ = bh.Object(delName2).Delete(ctx)

	// Batch requests don't support upload and download, only metadata stuff.
	t.Run("batch", func(t *testing.T) {
		var buf bytes.Buffer
		w := multipart.NewWriter(&buf)

		// Only use the [second, fifth] requests.
		batchTcs := tcs[1:6]
		for i, tc := range batchTcs {
			req := tc.makeRequest(t)
			req.Host = ""
			req.URL.Host = ""

			p, _ := w.CreatePart(textproto.MIMEHeader{
				"Content-Type":              []string{"application/http"},
				"Content-Transfer-Encoding": []string{"binary"},
				"Content-ID":                []string{fmt.Sprintf("<id+%d>", i)},
			})
			buf, err := httputil.DumpRequest(req, true)
			assert.NilError(t, err)
			_, _ = p.Write(buf)
		}
		_ = w.Close()

		// Compile the request
		req, err := http.NewRequest("POST", fmt.Sprintf("%s/batch/storage/v1", url), &buf)
		assert.NilError(t, err)
		req.Header.Set("Content-Type", "multipart/mixed; boundary="+w.Boundary())

		body, err := httputil.DumpRequest(req, true)
		assert.NilError(t, err)
		t.Log(string(body))

		rsp, err := httpClient.Do(req)
		assert.NilError(t, err)
		assert.Equal(t, http.StatusOK, rsp.StatusCode)

		body, err = httputil.DumpResponse(rsp, true)
		assert.NilError(t, err)
		t.Log(string(body))

		// decode the multipart response
		v := rsp.Header.Get("Content-type")
		assert.Check(t, v != "")
		d, params, err := mime.ParseMediaType(v)
		assert.NilError(t, err)
		assert.Equal(t, "multipart/mixed", d)
		boundary, ok := params["boundary"]
		assert.Check(t, ok)

		r := multipart.NewReader(rsp.Body, boundary)
		for i, tc := range batchTcs {
			part, err := r.NextPart()
			assert.NilError(t, err)
			assert.Equal(t, "application/http", part.Header.Get("Content-Type"))
			assert.Equal(t, fmt.Sprintf("<response-id+%d>", i), part.Header.Get("Content-ID"))
			b, err := io.ReadAll(part)
			assert.NilError(t, err)

			// Decode the buffer into an http.Response
			rsp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(b)), nil)
			assert.NilError(t, err)
			tc.checkResponse(t, rsp)
		}
	})
}

// contentHashes returns the hashes GCS reports for content, by type, base64-encoded.
func contentHashes(content string) map[string]string {
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], crc32.Checksum([]byte(content), crc32.MakeTable(crc32.Castagnoli)))
	sum := md5.Sum([]byte(content))
	return map[string]string{
		"crc32c": base64.StdEncoding.EncodeToString(crc[:]),
		"md5":    base64.StdEncoding.EncodeToString(sum[:]),
	}
}

// googHashes returns the hashes in a response's X-Goog-Hash header, by type. GCS's JSON API sends them in one header,
// like "crc32c=n03x6A==,md5=Ojk9c3dhfxgoKVVHYwFbHQ==", and its XML API in one header each.
func googHashes(rsp *http.Response) map[string]string {
	ret := map[string]string{}
	for _, v := range rsp.Header.Values("X-Goog-Hash") {
		for _, spec := range strings.Split(v, ",") {
			if typ, hash, ok := strings.Cut(strings.TrimSpace(spec), "="); ok {
				ret[typ] = hash
			}
		}
	}
	return ret
}

// resumableUploadRequest starts a resumable upload of name, and returns the request that completes it by sending all
// of content with the given X-Goog-Hash header.
func resumableUploadRequest(t *testing.T, httpClient *http.Client, url, bucket, name, content, googHash string) *http.Request {
	meta, err := json.Marshal(api.Object{Name: name})
	assert.NilError(t, err)
	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=resumable", url, bucket)
	t.Log(u)
	req, err := http.NewRequest("POST", u, bytes.NewReader(meta))
	assert.NilError(t, err)
	req.Header.Set("Content-Type", "application/json")
	rsp, err := httpClient.Do(req)
	assert.NilError(t, err)
	_ = rsp.Body.Close()
	assert.Equal(t, http.StatusOK, rsp.StatusCode)
	session := rsp.Header.Get("Location")
	assert.Assert(t, session != "", "no resumable upload session")

	req, err = http.NewRequest("PUT", session, strings.NewReader(content))
	assert.NilError(t, err)
	req.Header.Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(content)-1, len(content)))
	req.Header.Set("X-Goog-Hash", googHash)
	return req
}
