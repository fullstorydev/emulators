# gcsemu: LevelDB metadata + blob store + working copy mirror (design)

Status: `Store2`/`List` and `dbstore` (per-bucket LevelDB, one shared reference-counted blob store, lazy open, disk and in-memory constructors) are implemented, and `memstore` is gone. The mirror, migration, and `main` wiring are not. Follow-up to the discussion on [fullstorydev/emulators#84](https://github.com/fullstorydev/emulators/pull/84).

## Problem

The file store keeps each object as two files, `<dir>/<bucket>/<name>` and `<name>.emumeta`. Readers take no lock, and `Add` writes both files in place with `os.WriteFile`. Under load, a reader can see a half-written body, or a body that doesn't match its metadata. #84 fixes the body with temp files and a rename. But no rename can move two files at once, so metadata and content can still disagree.

Other limits of the current format:

- Generation is the file's mtime. It changes if anything touches the file, and two writes in the same mtime tick get the same generation.
- `a` and `a/b` can't both exist, because a path can't be both a file and a directory. Real GCS allows both. The same goes for names with a trailing `/` (folder placeholders), `.`, or `..`.
- Listing walks the directory tree, with filesystem-specific `SkipDir` logic in `walk.go`, instead of reading a sorted index.

## Design summary

`dbstore` is built from two parts: a provider of per-bucket LevelDBs, and one blob store shared by all buckets. State lives under `<dir>/.gcsemu/`:

1. **Metadata in a LevelDB per bucket** (`.gcsemu/buckets/<bucket>/`) is the source of truth. It records which objects exist, the metadata for each object, its generation, and its blob hash.
2. **One blob store for the whole `dbstore`** (`.gcsemu/blobs/`) holds object content, stored under its sha256, plus its own LevelDB of backreferences (`.gcsemu/refs/`) that says which objects use each blob. A blob is written to a temp file, renamed into place, and never changed again.
3. **Mirror** is the working copy at the familiar `<dir>/<bucket>/<name>` paths. Each path is a symlink to the object's blob, derived from LevelDB and never read by the emulator.

The existing `filestore` and `NewFileStore` are left alone. The new store is a separate implementation, `dbstore`, created with `NewDBStore(dir)`. It opens nothing at construction. A bucket's database is opened, and if needed imported from the legacy format, the first time a request touches that bucket. Open or import errors are logged and returned over HTTP as a 500. A bad bucket affects only requests to that bucket.

A write stores the blob first, then commits one LevelDB put. Once that put commits, readers see the new object. A reader reads one LevelDB record and opens an immutable blob, so it can't see a partial write or a mismatched body and metadata.

## On-disk layout

```
<dir>/
  .gcsemu/
    buckets/<bucket>/
      db/                 LevelDB: objects only (metadata, source of truth)
      migrated            marker file: legacy import finished
      cleaned             marker file: legacy .emumeta files removed
    blobs/ab/abcdef...    object content, sha256 hex, mode 0444, shared by all buckets
    refs/                 LevelDB of backreferences: key <sha>/<bucket>/<object>, empty value
    tmp/                  in-progress blob writes; wiped before the first write after startup
  <bucket>/               mirror: one dir per bucket (exists even when empty)
    path/to/object  ->  ../.gcsemu/blobs/ab/abcdef...   (relative symlink; depth varies with the object path)
```

The internal directory can't collide with a bucket, because GCS bucket names must start with a letter or digit. Internal state can't live inside `<dir>/<bucket>/`, because any object name, including `.gcsemu/...`, is valid there. The mirror stays at the paths the old format used. Migration is then an in-place conversion, and existing scripts that `cat` or `ls` the store keep working (`grep -R` follows symlinks; `grep -r` does not).

Blobs are shared across buckets, so identical contents are stored once and a copy between buckets costs nothing. Which blobs are still in use is tracked by backreferences, not by scanning buckets (see Blob lifecycle).

## LevelDB schema (per bucket)

The database holds objects and nothing else. Everything about the bucket itself (its existence, creation time, migration state) lives on the filesystem. Bucket names can't contain `/`, and with one database per bucket, keys don't need a bucket prefix: the key is the object name.

| Key | Value |
|---|---|
| `<name>` | JSON: scrubbed `storage.Object` (as `.emumeta` today), plus `blob` (sha256 hex), `size`, `generation`, `metageneration` |

Values are JSON, so `ScrubMeta` / `InitScrubbedMeta` and the existing `.emumeta` encoding carry over unchanged. Listing a bucket is a LevelDB iterator over the prefix, starting after the page cursor. The byte order matches GCS's lexical order exactly. A format change would use a new database directory name (`db` becomes `db2`), so no version key is needed.

The bucket's creation time is the mtime of `.gcsemu/buckets/<bucket>/`, and `updated` is the mtime of the mirror directory, as today.

Generation is stored. It comes from `max(now.UnixNano(), prev.generation+1)`, so it stays strictly increasing per object and stays close to the mtime-based values clients have seen.

The dependency is `github.com/syndtr/goleveldb`, which the bigtable module already uses. By default goleveldb keeps 500 files open per database, so the store sets `OpenFilesCacheCapacity` low (for example, 16). Otherwise a store with many buckets could run out of file descriptors.

## Bucket handles and lazy open

`dbstore` holds `map[string]*bucketHandle` behind a mutex. A `bucketHandle` wraps the bucket's `*leveldb.DB` and a `sync.RWMutex`:

- **Open** (first access): if `.gcsemu/buckets/<bucket>/` doesn't exist and `<dir>/<bucket>/` doesn't either, the bucket doesn't exist and the request gets a 404. Otherwise open the database, creating it if needed, then run any outstanding migration steps (see Migration) before returning. Failures aren't cached, so the next request retries. Each failure is logged.
- **Object operations** hold the handle's read lock for their duration.
- **Bucket delete and `Close`** take the write lock, close the DB, and drop the handle from the map. In-flight operations finish first, and none run against a closed DB.

`ListBuckets` and `GetBucketMeta` don't need to open databases. A bucket exists if `.gcsemu/buckets/<bucket>/` or a top-level `<dir>/<bucket>/` (a legacy bucket not yet imported) exists. `updated` comes from that directory's mtime, as it does today.

`dbstore` gets a public `Close() error` that closes every open handle. `Server.Close` calls it when the store implements `io.Closer`. LevelDB holds a lock on its directory, so tests that reopen a directory need this. 

## Operations

See [ConcurrencyDesign.md](ConcurrencyDesign.md) for the concurrency model, which outlives this plan. In short: all mutations (object writes, metadata updates, deletes, bucket deletes) run under one in-process mutex, the **mutation lock**. `GcsEmu` already holds the per-object lock when it calls the store, so the order is always per-object lock, then mutation lock, then bucket handle. The mutation lock is held only for LevelDB operations and a rename, never for hashing or copying content. gcsemu doesn't support other programs modifying its directory while it runs, so the lock is all the coordination this needs, and nothing relies on LevelDB transactions or atomic batches.

**Write** (`Add`):
1. *Outside the lock:* hash the content and write it to `.gcsemu/tmp/<random>` (mode 0444). This is the slow part.
2. *Under the mutation lock:*
   1. Read the object's current record, if any. Call its blob `oldSha`, and the new one `newSha`.
   2. If `blobs/<hh>/<newSha>` doesn't exist, rename the temp file into place. Otherwise delete the temp file.
   3. Put the backreference `<newSha>/<bucket>/<object>` in `refs/`.
   4. Put the new object record in the bucket's DB. This is the commit point: readers see the new object from here on.
   5. Update the mirror symlink, so it never points at a blob that's about to go away. Errors here are logged and never returned.
   6. If there was an `oldSha` and it differs from `newSha`, delete the backreference `<oldSha>/<bucket>/<object>`. If a prefix scan of `refs/` for `<oldSha>/` finds no keys, unlink the blob.

If `oldSha == newSha` (rewriting the same bytes), step 6 is skipped, so the object never removes its own reference.

**Read** (`Get`, media, range): read the record and open the blob, with no locks other than the bucket handle's read lock. A blob can be unlinked between the two when the object was overwritten or deleted in between. On ENOENT, read the record again, a bounded number of times: that returns the newer object (valid GCS behavior), or 404 if the object was deleted. On Unix, a reader that already has the file open finishes reading it.

**UpdateMeta**: under the mutation lock, read the record, replace its metadata, and put it back with the same blob and a bumped metageneration. No blob or reference changes.

**Delete**: under the mutation lock, delete the record from the bucket's DB, remove the mirror symlink (and prune empty mirror directories as `filestore.Delete` does today), delete the backreference, and unlink the blob if no references remain. The record goes first, so a reader never finds a record whose blob is already gone.

**Copy**: `GcsEmu` reads the source and `Add`s the destination, so a copy is an `Add` that finds its blob already present and only adds a backreference. Reading the contents just to rehash them is wasteful; a store-level shortcut that adds a backreference without any I/O can come later.

**Create bucket**: create `.gcsemu/buckets/<bucket>/`, open the DB, write both marker files (a new bucket has nothing to migrate), then create the mirror directory.

**Delete bucket**: under the mutation lock and the handle's write lock, scan the bucket's DB and note every `(object, sha)`. Close the DB and destroy the bucket's directory and mirror. Then, for each noted pair, delete its backreference and unlink any blob left with none. The bucket goes first: a crash partway leaves leaked backreferences, never a bucket whose blobs are missing. This is proportional to the bucket's size, which is fine: deleting a bucket is expensive on real GCS too.

## Blob lifecycle

The refs DB is the only source of truth about whether a blob is in use. Its keys are `<sha>/<bucket>/<object>` with empty values. SHA-256 hex is always 64 characters and bucket names can't contain `/`, so keys need no escaping and are unambiguous. A blob is live if a prefix scan of `<sha>/` finds any key, which is a single seek.

Mutations add a backreference before committing the new record, and remove the old one only after the commit. Every crash point therefore leaves one of two states: exactly as if the operation hadn't happened, or the operation done plus a *leaked* blob file or backreference. Nothing in the sequence can leave a record pointing at a missing blob. Process crashes (`kill -9`) keep the order across the two LevelDBs, because both writes reach the OS before the process dies. Only a power loss can reorder the writes between the two databases. A leak costs disk space and nothing else.

Why not counters: a reference is a set member, so adding or removing one twice is harmless, and there is no count to get wrong after a crash or a retry. A counter in a LevelDB value would need the read-modify-write to be atomic with the commit.

There is no background garbage collection. Blobs are deleted as soon as the last reference goes. The only thing that could ever accumulate is the leak above, and a startup consistency check (see Rollout, step 7) cleans it up.

## Public methods for main

One new method on `dbstore`, wired from `cmd/gcsemulator`:

```go
// Migrate opens every bucket, imports any still in the legacy format, strips
// leftover .emumeta files, and repairs the mirror. Safe to run concurrently with
// requests; errors for one bucket are logged and don't stop the others.
func (fs *dbstore) Migrate(ctx context.Context) error
```

In `main`: construct the store, start the server, then run `Migrate` once. The server serves during `Migrate`, and a request that reaches a bucket first imports it. Library users who never call it still get correct behavior, because lazy open imports buckets. They miss only the mirror repair.


## Mirror

The mirror is derived and best-effort. Rules:

- **Update**: create the symlink at a temp name in the target directory, then rename it over the target. The rename is atomic, and the per-object lock orders concurrent updates to the same path.
- **Paths that can't be mirrored** are skipped and logged once, and the object still exists in LevelDB. This covers `a` vs `a/b` conflicts, trailing `/`, `.` or `..` segments, and names the OS rejects. Today these fail on write. With this design they work, and the only thing missing is the mirror entry.
- **Blobs are 0444**, so a write through a symlink fails instead of corrupting content-addressed data.
- **Repair** (part of `Migrate`): walk each bucket's mirror against its LevelDB. Fix missing, stale, or extra symlinks. Regular files in the mirror that aren't in LevelDB are ignored: only objects written through the emulator, or by a previous version, exist. Deleting a symlink by hand doesn't delete the object, since a missing symlink looks the same as a crash. Repair just recreates it.

## Migration from the legacy format

Only real objects written by a previous version are migrated: a regular file with a `<file>.emumeta` beside it. Regular files without one, stray files, and symlinks are left alone and don't become objects.

Migration is per bucket and happens when the bucket opens, whether that's from `Migrate` or from a request. Its state is two marker files in `.gcsemu/buckets/<bucket>/`, not database keys:

| State | Action |
|---|---|
| No `migrated` marker | Run the import. If `<dir>/<bucket>/` doesn't exist there is nothing to import. |
| `migrated`, no `cleaned` | Strip the `.emumeta` files. |
| Both present | Open normally, with no walk. |

**Import** walks `<dir>/<bucket>/`. For each `*.emumeta` file whose companion is a regular file:
1. Read the metadata from the `.emumeta`.
2. Hash and copy the companion file into a blob, and add its backreference (the same steps as a write; an interrupted import's leaked blobs and references are harmless, and a rerun reuses them).
3. `Put` the object record with `generation = mtime.UnixNano()` and `updated = mtime`. Clients holding generations from the old format can still use them in `ifGenerationMatch`.
4. Atomically replace the file with its mirror symlink. Leave the `.emumeta` in place.

If the companion is already a symlink into the bucket's blobs, a previous run got that far, and the object is skipped. A `.emumeta` with no companion file is orphaned and left for the strip step. Every step is idempotent, so a crashed import resumes on the next open. When the walk finishes, fsync, then create `migrated`.

**Stripping** deletes every `*.emumeta` under the mirror, then creates `cleaned`. It only starts after `migrated` exists, so a crash never loses metadata that hasn't been imported. Strip is idempotent, and a crash partway through just reruns it on the next open.

A request that triggers an import waits for it. Other buckets aren't affected. Running `Migrate` at startup means requests rarely land on a bucket that's still being imported.

**Downgrade is not supported.** An old binary would treat `.gcsemu` as a bucket. It would still read content through the symlinks, but it would lose metadata once stripping has run. The README and release notes should say so.

## Store interface

`Store` doesn't change. `dbstore` implements it as it stands, including the `baseUrl` parameters and `os.FileInfo`, and `filestore` is untouched.

A new optional interface adds ordered listing:

```go
// Store2 is a Store that can list objects in order without walking.
type Store2 interface {
	Store

	// List calls cb for each object in bucket with the given prefix, in lexical order, starting after startAfter.
	// If the bucket doesn't exist, it returns os.ErrNotExist.
	List(ctx context.Context, baseUrl HttpBaseUrl, bucket, prefix, startAfter string, cb func(ctx context.Context, obj *storage.Object) error) error
}
```

`makeBucketListResults` checks `g.store.(Store2)`. If the store has `List`, listing uses it. `List` yields complete objects, so the page needs no `SkipDir` handling and no separate `ReadMeta` pass, and `cursor` and `prefix` become the `startAfter` and `prefix` arguments. Otherwise it falls back to the existing `Walk` path unchanged.

- **`NewMemStore()`** is `dbstore` on in-memory LevelDBs and an in-memory blob store, so there's no separate `memstore` implementation.
- **`dbstore`** implements `List` with a LevelDB iterator. Its `Walk` is a thin wrapper that calls `List` and passes a nil `FileInfo`, the same convention the old in-memory store used, and its `ReadMeta` ignores `fInfo` and calls `GetMeta`.
- **`filestore`** doesn't implement `List` and keeps using `Walk`.

Preconditions and per-object locking stay in `GcsEmu`. The lock serializes writers, and readers no longer need it.

## Testing

- The `gcsemu_test.go` suite already runs against the in-memory store, `dbstore` on disk, and `filestore` (`TestMemStore`, `TestDBStore`, `TestFileStore`). The listing tests run both the `List` and `Walk` paths for the in-memory and disk `dbstore`.
- **Concurrency**: reproduce #84. One writer repeatedly overwrites a large object with distinct contents while several readers poll it. Assert that every read's body matches its returned md5 and size. This test should fail on master.
- **Migration**: checked-in legacy fixtures cover objects with `.emumeta`, nested paths, an empty bucket, and files without `.emumeta` (which must not be imported). Cover both paths: an import triggered by a request, and one triggered by `Migrate`. Assert the round trip of metadata and generation, symlinks in place, and `.emumeta` files gone. Inject a failure partway through to test resume. Assert that `.emumeta` files survive until the `migrated` marker exists.
- **Lazy open**: a corrupt DB in one bucket returns 500 for that bucket's requests and is logged, while other buckets keep working. Bucket delete races with in-flight reads without hitting a closed-DB error.
- **Mirror**: `a` and `a/b` both exist, a trailing-slash object, repair after manual symlink deletion, and a dropped-in regular file being ignored.
- **Blob lifecycle**: an overwrite removes the old blob. A blob shared by two objects (including across buckets) stays until the last reference goes, whether the references are dropped by delete, overwrite, or bucket delete. Rewriting an object with the same bytes keeps its blob. References survive closing and reopening the store. A reader retries after its blob is unlinked and sees the newer object or a 404.
- **Stress**: concurrent overwrites, deletes, copies, and bucket deletes over a few keys and a few distinct contents. At the end, the set of blobs on disk equals the set of blobs the records refer to, and every record's blob is readable.

## Constructors

`dbstore` is written against two small interfaces, so the same code runs on disk and in memory:

- `bucketDBs` opens a bucket's LevelDB and lists, stats, and destroys buckets. The disk version uses `leveldb.OpenFile` under `.gcsemu/buckets`; the in-memory version uses `storage.NewMemStorage()`, as the bigtable emulator's in-memory store does.
- `blobStore` is `stage`/`addRef`/`removeRef`/`get` over content-addressed, reference-tracked blobs. `stage` writes content to a temp location and needs no lock; the other mutators run under the mutation lock. The disk version is the temp-file-and-rename layout above with a LevelDB of backreferences; the in-memory version is a pair of maps.

`NewDBStore(dir)` pairs the disk implementations. `NewMemStore()` pairs the in-memory ones and replaces the old `memstore`, so there is one implementation of the object semantics (generations, metagenerations, listing order).

## Rollout as PRs

1. **`Store2` and `List`** (done): add the interface, make `makeBucketListResults` use it when available, and implement `List` on `memstore`. No behavior change for any existing store.
2. **Add the concurrency test** (done), run against `memstore` and the existing `filestore` (where it's skipped).
3. **`dbstore`** (done): bucket handles with lazy open, LevelDB, blobs, reads with ENOENT retry, `List`, backreference-counted blobs, `Close`, and disk and in-memory constructors, with its own tests. `memstore` is replaced by the in-memory constructor. Not wired into `main` yet.
4. **Mirror and repair.**
5. **Migration**: the import, strip, marker files, and `Migrate`.
6. **Wiring**: a `-store` flag in `cmd/gcsemulator` (`file`, the default for now, or `db`), with `Migrate` for `db`. Enable the concurrency test for `dbstore`. Making `db` the default and deprecating `filestore` is a later change.
7. **Startup consistency check** (follow-up): an explicit method, run from `main` before serving (and after `Migrate`), that repairs what a crash can leave behind. With no requests running it needs no locking. It walks the refs DB and deletes every backreference whose object record doesn't exist or no longer points at that blob. It walks each bucket's DB and deletes any record whose blob file is missing, which can't happen from this code's crash orderings but can from outside damage. It deletes blob files that have no backreferences. Cost is proportional to the store's size, so it's throttled: a marker file `.gcsemu/checked` records the last completed run in its mtime (touched only when a run finishes cleanly), and `main` skips the check if the mtime is younger than a minimum interval (a `-check-interval` flag, default one week, 0 to always run). This opens every bucket, so it defeats lazy open for that run.
8. Close #84 with a link to the new work and credit to dkourilov for the generation-file and symlink idea.

## Open questions

1. **Hold bodies in memory or stream them?** The handlers use `[]byte` everywhere today. Blob files make streaming reads (`http.ServeContent` on the blob) easy later. This design keeps `[]byte` to limit scope.
