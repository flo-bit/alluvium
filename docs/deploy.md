# Deploy

`deploy/` holds systemd units, environment files, a Caddyfile and
`install.sh` for a Debian or Ubuntu host. Cross-compile both binaries with
`CGO_ENABLED=0 GOOS=linux GOARCH=amd64`, copy them and `deploy/` to the host,
and run `deploy/install.sh ./jetstream ./alluvium` as root.

Before you start the services, set your own values:

- `deploy/Caddyfile`: the host name
- `/etc/alluvium/alluvium.env`: `ALLUVIUM_CONTACT`
- `/etc/alluvium/jetstream.env`: `JETSTREAM_USER_AGENT`

The contact is sent to the relay, the collection directories and every PDS
a repo is downloaded from.

The Caddyfile sends everything to `alluvium serve`, which answers its own
routes and 404 to anything else. Jetstream listens on `127.0.0.1:8080`
for the hourly build only: its public API (`/subscribe`, `/status`) cost
memory and CPU the box needs for exports, and its account status page ran
it out of memory three times when crawlers found it. Caddy must not
`encode`: alluvium chooses each export's encoding. The memory limits in
the units and environment files are sized for a 4 GB host.

| Path | |
|---|---|
| `/etc/alluvium/*.env` | Settings; never overwritten by the installer |
| `/var/lib/alluvium/jetstream` | Jetstream archive and metadata |
| `/var/lib/alluvium/snapshots` | Snapshots; safe to delete, the next build starts from scratch |
| `/var/lib/alluvium/repos.txt` | Repo list written by discovery |

`alluvium-build.timer` starts a build every hour; one that is still running
is not started again. To rebuild from scratch, delete
`/var/lib/alluvium/snapshots/*` and `systemctl start --no-block alluvium-build`.
Exports answer 503 until it publishes.

Watch `/alluvium/health`. It measures the age of the snapshot's last event,
so it fails when builds fail and also when Jetstream stops receiving events.
It also fails when the disk has less than 3 GiB free
(`ALLUVIUM_MIN_FREE_MB`), with `"problems": ["low_disk"]` instead of
`"stale"`: exports still work then, but hourly builds (each under 1 GB)
and the archive's growth are running out of room. The floor does not
cover a build from scratch or a format change, which need about twice or
once the snapshot respectively; check `df` against `du` of the snapshot
before either.

`/alluvium/status` shows free space and the uncompressed exports
streaming, waiting and refused (`decoded_exports`; the cap is
`ALLUVIUM_MAX_DECODED_EXPORTS`, 32).

## Snapshot format

Builds write format 2 (see [Snapshots](snapshots.md)) and convert a
format 1 snapshot in one hourly build, once there is room. To run that
conversion by hand while watching the disk:

```sh
systemctl stop alluvium-build.timer
df -h /                                 # needs the snapshot's du plus 3 % and 3 GB
systemctl start alluvium-build          # logs "changing the snapshot format"
systemctl start alluvium-build.timer
```

To go back to a binary that only reads format 1, convert first, with the
new binary still installed:

1. Set `ALLUVIUM_SNAPSHOT_FORMAT=1` in `/etc/alluvium/alluvium.env`.
2. Wait for a build that reports `"format": 1` in `build.json`, and for
   the build after it, which removes the last format 2 snapshot.
3. Then install the old binary and restart `alluvium`.

An old binary that finds a format 2 snapshot serves nothing (503) and
builds from scratch.

The ingest filter is permanent for what it drops: widening it later means a
new backfill.

`ALLUVIUM_DENY_COLLECTIONS` leaves collections out of snapshots and out of
discovery. The public instance excludes, besides the Bluesky collections,
`ban.jesse.singal` (random-byte spam), `dev.sensorthings.observationBatch`
(a sensor-reading firehose) and `com.mapdok.location` (one account's bulk
import), to fit its disk. It also lists them in Jetstream's
`JETSTREAM_INGEST_DENY_COLLECTIONS`, so a burst in one of them is not archived
only for every build to read and drop it. Adding a pattern takes effect at the next build; the snapshot
before it, which still holds the collection, is removed by the build after.
Removing a pattern, so the collection is served again, needs a build from
scratch (an hourly build refuses until then):

```sh
systemctl stop alluvium-build.timer
systemctl stop alluvium-build          # if one is running
rm -rf /var/lib/alluvium/snapshots/*
systemctl start --no-block alluvium-build
# exports answer 503 until it publishes; then
systemctl start alluvium-build.timer
```

That build needs about twice the new snapshot in free space (sorted runs
plus output), plus the memory noted under Sizing. Jetstream keeps
archiving a denied collection from the firehose and from repos it already
backfills, but discovery no longer finds repos that hold only that
collection, so those need a discovery run and their backfill first.

## Sizing

On the production box (Hetzner CX23: 2 shared vCPUs, 4 GB, 2026-11-17,
46.5M events, 45.6M records in 33,100 collections):

| | |
|---|---|
| Build from scratch | 48 min (38 reading the local archive), 65 CPU-minutes |
| Its memory | 1.3 GB peak, and 630 MB of swap; Jetstream at `GOMEMLIMIT=1650MiB` meanwhile |
| Its disk | 11 GB before, 24 GB at peak |
| Catch-up build after 15 hours (1.56M events) | 7 min, 1.3 GB peak |
| Disk with two snapshots | 26 GB of 38 (format 1) |

The rest is from an M-series Mac building from the same archive the day
before:

| | |
|---|---|
| Snapshot | 7.8 GB |
| Build from scratch | 39 min, of which 34 downloading the archive; 12 CPU-minutes |
| Its scratch space | 8.5 GB of sorted runs, next to the snapshot: 17 GB at peak |
| Its memory | 1.5 GB resident with `GOMEMLIMIT=1200MiB` |
| Hourly build (66,000 events) | 2 min, 34 CPU-seconds, 0.5 GB resident |
| What it rewrites (format 1) | 5.2 GB in 575 collections; 2.6 GB in 32,400 hard-linked |
| Frames it re-encodes | 28% of the changed collections' frames; the rest are copied |
| Export, zstd | 1 GB/s of stored bytes (1.7M `fm.teal.feed.play` records in 0.15 s) |
| Export, uncompressed | 1.1 GB/s of JSON, one core (5.2 GB of `fm.teal.feed.play` in 4.6 s, 3.7 CPU-seconds) |

The 18:07 build of 2026-11-30 (215,000 events, 443 collections changed),
replayed on the Mac from the same snapshot: before this change (format 1,
the production build), and with it (format 2):

| | Before | Format 2 |
|---|---|---|
| Written | 8.4 GB | 0.72 GB |
| Hard-linked | 1.8 GB | 9.5 GB |
| Frames encoded, copied or linked | 25,749 and 17,792 | 2,855 and 40,686 |
| Time | 3 min 16 s | 1 min 23 s |

- **Disk**: a build hard-links every frame it keeps from the current
  snapshot (format 2, see [Snapshots](snapshots.md)), so two snapshots
  take one snapshot plus the frames that changed: on 2026-11-30, about
  0.7 GB per hourly build on a 10.3 GB snapshot. A build from scratch, or
  one that changes the format, writes a whole snapshot beside the current
  one; the build checks for that space before it changes the format. The
  snapshot before the current one is removed when a build starts, unless
  an export is still reading it; then the next build removes it. An export
  whose client accepts nothing for two minutes (`ALLUVIUM_WRITE_TIMEOUT`)
  is ended, so that a stalled client cannot keep a snapshot on disk.
- **Memory**: a build from scratch is the expensive one. The Jetstream
  client holds the archive segment it is decoding and the next one (about
  270 MB each), and the sorter 128 MiB. Hourly builds read the live tail and
  hold neither. On a 4 GB host, lower Jetstream's `GOMEMLIMIT` to about
  1.65 GiB for the first build.
- **CPU**: `alluvium-build.service` runs at low CPU and I/O priority so
  Jetstream keeps up with the firehose; expect builds on 2 shared vCPUs to
  take several times the figures above.
- The bootstrap of 300,000 repos took about 22 hours.
