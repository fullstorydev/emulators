# gcsemu `dbstore`: concurrency design

How `dbstore` (`gcsemu/dbstore*.go`) stays correct under concurrent requests, and what it leaves out on purpose.

## Assumptions

- **One process owns the data.** Nothing outside the running emulator modifies its directory. All coordination is in-process mutexes. This is stated, not checked.
- **No reliance on LevelDB transactions.** Each bucket's LevelDB and the blob store's reference LevelDB are separate databases. Nothing needs an atomic write across them, or a multi-key atomic batch. Correctness comes from the order of single-key writes.

## State

- **Bucket DB** (one per bucket): object name -> record `{blob sha256, size, metadata}`. The source of truth for what exists.
- **Blob store** (shared by all buckets): immutable files named by sha256, written once and never changed.
- **Reference DB** (in the blob store): keys `<sha>/<bucket>/<object>`, empty values. A blob is live if any key has its `<sha>/` prefix. Both the in-memory and on-disk stores implement this as a set of references per blob.

A reference is a set member, not a counter, so adding or removing one twice is harmless. SHA-256 hex is always 64 characters and bucket names can't contain `/`, so keys need no escaping.

## Locks

| Lock | Held by | Purpose |
|---|---|---|
| Per-object lock (`GcsEmu.locks`) | `GcsEmu`, around each object mutation | Serializes writers of the same object, and evaluates preconditions (`ifGenerationMatch` etc.) against a stable record. |
| Mutation lock (`dbstore.mutMu`) | Every store mutation: `Add`, `UpdateMeta`, `Delete`, bucket delete, `Close` | Makes record and reference changes appear one at a time. |
| Store map lock (`dbstore.mu`) | Opening, closing, and deleting bucket handles | Guards the map of open buckets. |
| Bucket handle lock | Operations read-lock; closing write-locks | A bucket's DB is never closed under an in-flight operation. |

**Order:** per-object lock, then mutation lock, then store map lock, then bucket handle lock. Reads take only the last two, briefly, and never the first two.

The mutation lock is held for LevelDB operations and a rename only. Hashing and writing content happen before it is taken.

## Writes

`Add(bucket, object, contents)`:

1. **Outside any lock:** hash the contents and write them to a temp file (0444). On the in-memory store, copy them into a staged buffer.
2. **Take the mutation lock.** Read the object's current record. Call its blob `oldSha` and the new one `newSha`.
3. If `blobs/<newSha>` doesn't exist, rename the temp file into place. If it does, delete the temp file.
4. Put the reference `<newSha>/<bucket>/<object>`.
5. Put the new record in the bucket DB. This is the **commit point**: readers see the new object from here on.
6. If `oldSha` exists and differs from `newSha`, delete `<oldSha>/<bucket>/<object>`. If no reference with that sha prefix remains, unlink the old blob.

If `oldSha == newSha` (same bytes rewritten), step 6 is skipped, so an object never removes its own reference.

Checking whether the blob exists and installing it (step 3) must be inside the mutation lock. Otherwise a concurrent delete could unlink an existing blob after a writer saw it exists but before the writer's reference was in.

`Delete(bucket, object)`, under the mutation lock: delete the record first, then the reference, then unlink the blob if it has no references left. The record goes first so no reader finds a record whose blob is already gone.

`UpdateMeta` rewrites the record with the same blob and a bumped metageneration, under the mutation lock. Blobs and references don't change.

`Copy` reads the source and `Add`s the destination. If the destination's contents match an existing blob, step 3 finds it and only adds a reference.

**Deleting a bucket**, under the mutation lock and the bucket's handle write lock (cost proportional to the bucket's size, which is acceptable; it is expensive on real GCS too): read every `(object, sha)` pair from the bucket's DB, close and destroy the bucket, then delete each pair's reference and unlink any blob left without references. A bucket that was never opened is opened just long enough to read its records.

## Crash safety

Every mutation adds before it commits, and removes after:

- a blob and its reference exist before the record that makes them visible;
- the old reference goes only after the new record is committed;
- a deleted record goes before its reference, and a deleted bucket before its references.

So a crash at any step leaves either the state before the operation, or the state after plus a **leaked** blob file or reference. A leak costs disk space only. No order of these steps can leave a record whose blob is missing.

Two separate LevelDBs are involved, so this relies on write order across them. A process crash (`kill -9`) preserves that order, because earlier writes have already reached the OS. Only a power loss can reorder the two databases' writes. LevelDB writes here are not synced.

## Reads

Reads (`Get`, `GetMeta`, `List`, range requests) take no mutation lock and no per-object lock. A read gets the record from the bucket DB and then opens the blob, so the object can be overwritten or deleted in between, which unlinks the blob. The read then sees ENOENT, re-reads the record, and retries (up to 10 times). The retry returns the newer object, or 404 if the object was deleted. That is valid GCS behavior: the read was concurrent with the write.

On Unix, a reader that already opened the blob keeps reading the old bytes after the unlink. A read never sees a torn object, because a blob is immutable and a record points at a whole one.

Listing iterates one LevelDB iterator, which sees a consistent snapshot of the bucket's keys.

## What's left out

- **No background garbage collection.** Blobs are unlinked when their last reference goes. Only crash leaks can accumulate.
- **Startup consistency check (planned, not built).** An explicit pass run before serving, so it needs no locking. It walks the reference DB and deletes references whose record doesn't exist or no longer points at that blob. It walks each bucket and deletes records whose blob file is missing. It deletes blobs that have no references. This is what reclaims crash leaks. It opens every bucket and is proportional to store size, so it's throttled by a marker file, `.gcsemu/checked`, whose mtime is the time of the last run that finished cleanly. Startup skips the check if that is younger than a configured minimum interval (a day or a week).
- **No cross-process safety.** A second emulator on the same directory, or any other program editing it, can corrupt the store. LevelDB's own directory lock catches some second openers, but that is a side effect.
- **No write parallelism.** All mutations are serialized by the mutation lock. They're short (LevelDB writes and a rename), and slow content writes stay outside it. If it becomes a bottleneck, the lock can be sharded by sha prefix for blob changes plus a per-bucket lock for records, at the cost of a more complicated order.
