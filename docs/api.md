# API

`https://backfill.atmo.tools`

| Route | |
|---|---|
| `GET /export?collection=A&collection=B[&after=<uri>]` | Current records of up to 100 collections |
| `GET /collections` | The snapshot's head and every collection with its record count |
| `GET /alluvium/head` | The snapshot being served: cursor, its time, excluded collections |
| `GET /alluvium/health` | 200 while the snapshot's last event is under three hours old and the disk has room; otherwise 503 with `problems`: `stale`, `low_disk` or `disk_unknown` |
| `GET /alluvium/status` | Snapshot totals, the last build's report, export usage |
| `GET /`, `GET /robots.txt` | A short landing page; crawlers are kept off `/export` and `/collections` |

Nothing else is public: the Jetstream the snapshots are built from is not.

Every route sends `Access-Control-Allow-Origin: *` and exposes the
`Alluvium-*`, `Retry-After`, `Content-Length` and `Content-Encoding`
headers, so pages on any origin can `fetch` exports directly. No
credentials; a preflight is answered 204.

## Export

The response is newline-delimited JSON, one record per line, collections in
order and records ordered by DID and record key within each:

```json
{"uri":"at://did:plc:…/community.lexicon.calendar.event/3m…","cid":"bafy…","rev":"3m…","time_us":1794705518038027,"record":{…}}
```

`time_us` is when this version of the record was witnessed. The last line
ends the export:

```json
{"end":true,"cursor":51655620,"time_us":1794851843515262,"records":152700}
```

`time_us` is when the snapshot's last event was witnessed. To stay
current, follow any public Jetstream, such as the official
`wss://jetstream.us-east.bsky.network/subscribe`, with `time_us` minus a
few minutes as its cursor; replaying events you already have is harmless.
The snapshot must be younger than that instance's replay window (36 hours
on the official ones); `/alluvium/head` tells its time before you start.

`cursor` is the snapshot's position in this host's own archive, which is
not public: it names the snapshot, nothing to subscribe with. Both are
also sent up front as `Alluvium-Time-Us` and `Alluvium-Cursor`, with
`Alluvium-Snapshot`.

A response without the end line was cut short. Repeat the request with
`after=<uri of the last record received>` and keep the first response's
`time_us`. Resuming works across snapshots: records keep their order, and
replaying from the first `time_us` reconciles whatever changed in between.

Between snapshots, an export still contains records that were deleted in the
meantime, including those of deleted accounts. The replay removes them.

Moderation labels are not applied. Accounts that are deactivated, suspended
or taken down at their PDS are left out.

`GET /collections` lists every collection with records, largest first,
with the fields of `/alluvium/head`. It is built once per snapshot, so
it changes at most hourly: it comes zstd-compressed to a request with
`zstd` in `Accept-Encoding` (about 0.3 MB instead of 2.6 MB) and
uncompressed otherwise, with `Cache-Control: public, max-age=60` and an
`ETag` per snapshot and encoding; send it back as `If-None-Match` to get
304 until the next build.

`GET /collections` and `/alluvium/head` report `excludes`, the collections
this host does not carry, so an absent collection is not mistaken for an
empty one. An export that asks for an excluded collection is answered with
400 `CollectionExcluded`.

A `collection` that is not an NSID is answered with 400. One that is an
NSID but holds no records gives an export of no records.

If `ALLUVIUM_TOKENS_FILE` is set, `/export` and `/alluvium/status` need
`Authorization: Bearer <token>`.

## Compression

Snapshots store each collection as a run of independent zstd frames. A
request with `zstd` in `Accept-Encoding` gets those bytes as they are; any
other gets uncompressed JSON lines. There is no gzip: compressing on the
fly cost a core per export.

```sh
curl -H 'Accept-Encoding: zstd' 'https://backfill.atmo.tools/export?collection=community.lexicon.calendar.event' | zstd -dc > events.ndjson
curl 'https://backfill.atmo.tools/export?collection=community.lexicon.calendar.event' > events.ndjson
```

Uncompressed is about six times the bytes (275 MB against 33 MB for
`community.lexicon.calendar.event`). Ask for zstd if your client decodes
a stream of many frames: `zstd -d`, Go's `klauspost/compress`, Chrome,
Firefox and Safari do. **Node's and Cloudflare Workers' `fetch` do not
reliably**: depending on the version they pass the stream through
undecoded, or stop after the first frame or partway without an error,
which looks like an export cut short. There, send
`Accept: application/zstd` instead: the response is the same frames as
the body (`Content-Type: application/zstd`, no `Content-Encoding`), which
no client decodes on its own. Split it into frames (each is complete:
header, blocks with their sizes, optional checksum) and decode each with
`zlib.zstdDecompressSync`, as Contrail's alluvium adapter does. Either
way, check the record count against the end line.
Python's `requests` and urllib3 2.0–2.5 offer zstd when `zstandard` is
installed but fail to decode it; upgrade urllib3 to 2.6 or later, or send
`Accept-Encoding: gzip` to get plain lines.

At most 32 large uncompressed exports (over 10,000 records) stream at once,
for memory; another waits up to 20 seconds and is then answered 503 `Busy`
with `Retry-After`. zstd exports, small ones and HEAD requests are not
limited.
