# API

`https://backfill.atmo.tools`

| Route | |
|---|---|
| `GET /export?collection=A&collection=B[&after=<uri>]` | Current records of up to 100 collections |
| `GET /collections` | The snapshot's head and every collection with its record count |
| `GET /alluvium/head` | The snapshot being served: cursor, its time, excluded collections |
| `GET /alluvium/health` | 200 while the snapshot's last event is under three hours old and the disk has room; otherwise 503 with `problems`: `stale`, `low_disk` or `disk_unknown` |
| `GET /alluvium/status` | Snapshot totals, the last build's report, export usage |
| `/subscribe`, `/xrpc/network.bsky.jetstream.*`, `/status` | Stock Jetstream v2 |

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

Then subscribe to Jetstream on the same host with that cursor (also sent up
front as `Alluvium-Cursor`, with `Alluvium-Time-Us` and `Alluvium-Snapshot`).
The live stream replays from the cursor inclusively.

To follow a different Jetstream instance, such as the official one, use
`time_us` as a timestamp cursor, minus a few minutes of margin: sequence
numbers are per instance, time is not. The snapshot must then be younger
than that instance's replay window (36 hours on the official ones);
`/alluvium/head` tells its time before you start.

A response without the end line was cut short. Repeat the request with
`after=<uri of the last record received>` and keep the first response's
cursor. Resuming works across snapshots: records keep their order, and
replaying from the first cursor reconciles whatever changed in between.

Between snapshots, an export still contains records that were deleted in the
meantime, including those of deleted accounts. The replay removes them.

Moderation labels are not applied. Accounts that are deactivated, suspended
or taken down at their PDS are left out.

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
a stream of many frames: `zstd -d`, Go's `klauspost/compress`, Chrome and
Firefox do. **Node's `fetch` and `node:zlib` (as of 24.15) do not**: they
stop after the first frame without an error, which looks like an export
cut short. Decode frame by frame there (Contrail's alluvium adapter does),
or leave zstd out. Either way, check the record count against the end
line.

At most 32 large uncompressed exports (over 10,000 records) stream at once,
for memory; another waits up to 20 seconds and is then answered 503 `Busy`
with `Retry-After`. zstd exports, small ones and HEAD requests are not
limited.
