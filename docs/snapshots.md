# Snapshots

```
/var/lib/alluvium/snapshots/
  current -> 51655620          the snapshot being served
  51655620/                    named by its cursor
    manifest.json              format, cursor, time, excludes, and per collection its file and counts
    data/<base>.idx            a collection's frames: length, record count, first record
    data/<base>-<n>.zst        frame n of its export lines, one zstd frame per file
    hidden/                    records of hidden accounts, same format, not served
    accounts.zst               hidden accounts, and each account's collections
  build.json                   report of the last build
```

Collections matching the build's excludes (`ALLUVIUM_DENY_COLLECTIONS`)
are left out: their events are ignored, and a collection newly excluded is
dropped at the next build, with its entries in `accounts.zst`, exactly as a
build from scratch would leave it. The opposite, carrying a collection that
the current snapshot excludes, needs a build from scratch; a build refuses
until the snapshots are removed (see [Deploy](deploy.md)). Malformed
patterns are refused too.

`cat data/<base>-*.zst | zstd -dc` prints a collection; `manifest.json`
maps NSIDs to file names (`file` is `<base>.zst`), which are hashes because
NSIDs differ by case and can exceed a file name. The previous snapshot is
kept until the next build. An export holds a shared `flock` on its
snapshot's directory while it streams, because frame files are opened as
they are sent; a build leaves a held snapshot for the next build to remove.

**A snapshot is a pure function of the events it covers, its excludes and
its format.** A build from scratch and any chain of incremental builds
write byte-identical files (`manifest.json` differs in `built_at`).

## Formats

| `version` | Collection files |
|---|---|
| 1 | `<base>.zst`, all frames of the collection; the index holds offsets |
| 2 | `<base>-<n>.zst`, one file per frame; offsets in the index are 0 |

Both store the same frames, so an export sends the same bytes from either.
Format 2 exists for the disk: a build hard-links every frame it keeps from
the previous snapshot and writes only the frames it encodes. In format 1 a
collection with one change was copied whole, so an hourly build wrote about
8 GB; in format 2 it writes about 0.7 GB. The cost is files: about 100,000
frame files per snapshot instead of 36,000 collection files, and each file
wastes part of a block (about 0.25 GB per snapshot).

`alluvium build` writes format 2 unless told otherwise (`-format 1`, or
`ALLUVIUM_SNAPSHOT_FORMAT=1`), and reads both. A build that changes the
format rewrites every collection, about the size of a snapshot, without
downtime: the current snapshot is served until the new one publishes. It
first checks for free space of the current snapshot's size on disk (`du`,
hidden records and `accounts.zst` included) plus 3 percent and 3 GB; with
less, it writes the current format again, logs a warning, and tries at the
next build. A conversion that runs out of space leaves
`.conversion-no-space` in the snapshots directory and is not tried again
for six hours. Any other version is rebuilt from scratch. See
[Deploy](deploy.md) for running a conversion by hand and for going back
to a binary that only reads format 1.

How events fold into records:

| Event | Effect |
|---|---|
| commit create or update | the record is this version |
| commit delete | the record is removed |
| `#sync` | every record of the account is removed; the resync's creates follow |
| `#account` deleted | every record of the account is removed; it is no longer hidden |
| `#account` active | the account is no longer hidden |
| `#account` deactivated, suspended, taken down, other | the account is hidden: records kept in `hidden/`, not served |

Hidden records are carried from snapshot to snapshot so that a reactivation
needs no refetch. An account's hidden state is remembered in `accounts.zst`
even while it has no records, so records that arrive later are hidden too.

Records are ordered by collection, DID and record key, each compared on its
own. Never order by AT URI: `did:web:a.example` sorts after `did:web:a` as a
DID but before it inside a URI, where `/` follows.

## Frames

Each collection file is a run of independent zstd frames of whole lines,
about 1 MiB of JSON each (256 KiB to 4 MiB). Frame boundaries are
content-defined: a frame ends after a record picked by a hash of its key.
Boundaries therefore depend on the records around them and not on how the
file came to be, so an incremental build re-encodes only the frames near a
change, copies every other frame's bytes, and still writes what a build from
scratch would. A collection without changes is hard-linked whole.

Measured on real collections, with klauspost/compress at its default level:

| Frame size | `site.standard.document` | `fm.teal.feed.play` | `so.sprk.feed.post` |
|---|---|---|---|
| 256 KiB | 425 B/record | 91.7 | 292.6 |
| 1 MiB | 409 | 85.3 | 284.6 |
| 4 MiB | 403 | 81.6 | 282.9 |
| 16 MiB | 401 | 80.3 | 282.2 |

Frames four times larger would save 1 to 4 percent and make every change
re-encode four times as much. The next compression level saves about 3
percent for 40 percent more CPU. No dictionaries: a client could not decode
the stored frames without them.

Frames are always written by the same pure-Go encoder, one frame per call,
so identical lines give identical bytes on every platform.
