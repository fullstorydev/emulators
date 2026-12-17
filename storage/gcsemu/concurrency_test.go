package gcsemu

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"gotest.tools/v3/assert"
)

// Readers polling an object while a writer repeatedly overwrites it must only ever see a complete version of it
// (https://github.com/fullstorydev/emulators/pull/84). Each version's body is a single repeated byte, and its length
// is derived from that byte, so a torn or truncated body is detectable.
func TestConcurrentReadWrite(t *testing.T) {
	t.Run("MemStore", func(t *testing.T) {
		testConcurrentReadWrite(t, newTestBucket(t, NewMemStore()))
	})
	t.Run("DBStore", func(t *testing.T) {
		testConcurrentReadWrite(t, newTestBucket(t, newTestDBStore(t)))
	})
	t.Run("MemDBStore", func(t *testing.T) {
		testConcurrentReadWrite(t, newTestBucket(t, NewMemDBStore()))
	})
	t.Run("FileStore", func(t *testing.T) {
		t.Skip("filestore writes files in place; readers can observe partial writes")
		testConcurrentReadWrite(t, newTestBucket(t, NewFileStore(t.TempDir())))
	})
}

func versionBody(v int) []byte {
	return bytes.Repeat([]byte{byte('A' + v%26)}, 256*1024+v*997)
}

func testConcurrentReadWrite(t *testing.T, bh BucketHandle) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const name = "concurrent/object"
	const versions = 60
	const readers = 4

	assert.NilError(t, write(bh.Object(name).NewWriter(ctx), string(versionBody(0))))

	var wg sync.WaitGroup
	errs := make(chan error, readers+1)

	done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for v := 1; v <= versions; v++ {
			if err := write(bh.Object(name).NewWriter(ctx), string(versionBody(v))); err != nil {
				errs <- fmt.Errorf("write v%d: %w", v, err)
				return
			}
		}
	}()

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				r, err := bh.Object(name).NewReader(ctx)
				if err != nil {
					errs <- fmt.Errorf("open reader: %w", err)
					return
				}
				body, err := io.ReadAll(r)
				_ = r.Close()
				if err != nil {
					errs <- fmt.Errorf("read: %w", err)
					return
				}
				if err := checkVersionBody(body); err != nil {
					errs <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func checkVersionBody(body []byte) error {
	if len(body) == 0 {
		return fmt.Errorf("empty body")
	}
	b := body[0]
	if bytes.Count(body, []byte{b}) != len(body) {
		return fmt.Errorf("mixed body of length %d", len(body))
	}
	v := int(b - 'A')
	for ; v <= 60; v += 26 {
		if len(versionBody(v)) == len(body) {
			return nil
		}
	}
	return fmt.Errorf("body of unexpected length %d for byte %q", len(body), b)
}
