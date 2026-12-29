package gcsemu

import (
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"net/http"
	"strings"

	"google.golang.org/api/storage/v1"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// crc32cOf returns the CRC32C of contents encoded as GCS reports it: base64 of its big-endian bytes.
func crc32cOf(contents []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], crc32.Checksum(contents, crc32cTable))
	return base64.StdEncoding.EncodeToString(b[:])
}

// checkCRC32C rejects a write unless each CRC32C its client supplied matches the calculated one, as GCS does. Empty
// values are ones the client didn't supply.
func checkCRC32C(calculated string, supplied ...string) error {
	for _, s := range supplied {
		if s == "" {
			continue
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil || len(b) != 4 {
			return fmtErrorfCode(http.StatusBadRequest, "invalid crc32c %q", s)
		}
		if base64.StdEncoding.EncodeToString(b) != calculated {
			return fmtErrorfCode(http.StatusBadRequest, "Provided CRC32C %q doesn't match calculated CRC32C %q.", s, calculated)
		}
	}
	return nil
}

// headerCRC32Cs returns the CRC32Cs in an upload request's X-Goog-Hash header, which holds hashes like
// "crc32c=n03x6A==,md5=Ojk9c3dhfxgoKVVHYwFbHQ==", or one per header.
func headerCRC32Cs(h http.Header) []string {
	var ret []string
	for _, v := range h.Values("X-Goog-Hash") {
		for _, spec := range strings.Split(v, ",") {
			if c, ok := strings.CutPrefix(strings.TrimSpace(spec), "crc32c="); ok {
				ret = append(ret, c)
			}
		}
	}
	return ret
}

// googHash returns the X-Goog-Hash header GCS serves an object's content with: its CRC32C and, unless the object is
// composite, its MD5. Empty if the object has neither, as one stored before the emulator calculated CRC32Cs may not.
func googHash(obj *storage.Object) string {
	var specs []string
	if obj.Crc32c != "" {
		specs = append(specs, "crc32c="+obj.Crc32c)
	}
	if obj.Md5Hash != "" {
		specs = append(specs, "md5="+obj.Md5Hash)
	}
	return strings.Join(specs, ",")
}
