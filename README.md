# Live subtitle origin

Publish already segmented WebVTT through `Feed.publish(payload, discontinuity=...)` and serve `handler(feed)` with a Python HTTP server. Readers fetch a rolling HLS media playlist from `/live.m3u8` and individual segments from `/segments/<sequence>.vtt`. The media sequence advances as the playlist slides. A configurable grace count keeps recently delisted segments available to readers who already fetched a playlist.

The byte limit covers both listed and grace segments. Admission accounts for pending eviction. A rejected publish changes neither the playlist nor the next sequence. Expired segment URLs return HTTP 404. Discontinuity counts carry forward as segments expire.

The feed holds one fixed-duration track in process memory. The producer supplies complete WebVTT files with appropriate cue timing. The origin checks the header and manages publication state. Restarting the process resets the feed. Integrate this playlist into a master presentation separately when using a player.

## Multilingual live feed

`MultilingualFeed` keeps one source-language track and up to seven translation tracks on the same video timeline. Translation teams stage complete WebVTT drafts before the broadcaster seals a slot; the seal publishes the source and every matching translation together.

```python
from http.server import ThreadingHTTPServer
from subtitle_origin import MultilingualFeed, CapacityExceeded, multilingual_handler

feed = MultilingualFeed(
    'en', ['fr', 'de'],
    window=4, grace=2, duration=4,
    byte_limit=65536, max_segment_bytes=4096, lookahead=8,
)
http = ThreadingHTTPServer(('127.0.0.1', 8080), multilingual_handler(feed))
http.serve_forever()
```

### Producer workflow

`stage(track, sequence, epoch, payload)` only accepts translation drafts for the next slot to seal and the following `lookahead - 1` slots. The result tells the translation team what happened:

- `('accepted', recalled)` — the draft is held. `recalled` lists future drafts, as `(track, sequence, epoch)` tuples, that were released to make room for a current delivery. A recalled identity can simply be submitted again.
- `('deferred', ())` — the draft fits today but would spend byte credit reserved for filling the current slot. Nothing was stored; retry the same submission later (typically after the current slot seals).
- `('capacity', ())` — the draft genuinely does not fit and nothing can be recalled for it. State is unchanged; shrink the payload or retry after older slots expire.
- `('stale', ())` — the sequence was already published, the epoch is behind the feed, or a newer-epoch draft already occupies the same slot.
- A same-epoch, byte-identical resubmission is an idempotent success and is not charged twice. A same-epoch payload with different bytes raises `ValueError`; submit a higher epoch to supersede a held draft.

`seal(sequence, epoch, source_payload)` publishes the next slot. Drafts whose epoch matches the seal enter that slot; every other track is simply missing there. When sealing fails with `CapacityExceeded`, all published slots, staged drafts and the sequence counter are preserved — shrink the source payload and retry the same sequence. On success the returned `recalled` lists future drafts released to fit the seal.

### Player URLs

Each track exposes a rolling HLS media playlist and fixed segment URLs:

- Source: `GET /tracks/en/native/live.m3u8`
- Translations: `GET /tracks/fr/native/live.m3u8` and `GET /tracks/fr/fallback/live.m3u8`
- Segments: `/tracks/<track>/<mode>/segments/<sequence>.vtt`

Hang these URLs off an HLS master playlist yourself. All playlists share the same media sequence, target duration and discontinuity markers so the subtitle renderers stay aligned with the video splice points.

`native` plays only the translation: a slot without a matching draft keeps its sequence with `#EXT-X-GAP`, and that segment URL returns 404. `fallback` never marks a gap — it plays the translation when present and otherwise returns that slot's exact source bytes. URLs already seen in a playlist never change content; after a slot leaves `window + grace`, its URLs return 404 in both modes. Staged drafts cannot be fetched until the slot is sealed.

## Archived clip playback

A finished broadcast can be pinned as a VOD clip without touching the live
feed. `Feed.freeze_clip(clip_id, first, stop)` captures `[first, stop)` —
including segments still readable through their grace slots — into a plain
JSON-safe directory. It refuses the range if any requested segment is already
expired or not yet published, and it does not change the live sequence,
playlist or retention. The directory carries each segment's original
sequence, byte length, SHA-256 and discontinuity flag, plus the running
`discontinuity_sequence` counted before `first`.

A trusted directory can be hung off a small edge HTTP process with
`clip_handler(manifest, replicas, open_segment)`. `replicas` maps each manifest
`sequence` to one or two ordered `(replica_name, local_sequence)` references;
`open_segment(replica_name, local_sequence)` must return a binary context
manager (the proxy closes it) positioned at the start of that copy. The edge
process never needs the live `Feed`:

```python
import json
from http.server import ThreadingHTTPServer
from subtitle_origin import Feed, clip_handler

feed = Feed(window=4, grace=2, duration=2, byte_limit=1 << 20)
# ... publish live segments ...
manifest = feed.freeze_clip('episode-7', 40, 52)   # a JSON-safe dict
with open('clip-7.json', 'w') as handle:
    json.dump(manifest, handle)

archive = json.load(open('clip-7.json'))

def open_segment(replica_name, local_sequence):
    # e.g. open a verified file / object-store object for this copy.
    return open(f'{replica_name}/{local_sequence}.vtt', 'rb')

replicas = {segment['sequence']: [( 'primary', segment['sequence']),
                                  ('backup', segment['sequence'])]
            for segment in archive['segments']}
http = ThreadingHTTPServer(('127.0.0.1', 8090),
                           clip_handler(archive, replicas, open_segment))
http.serve_forever()
```

The handler serves a fixed VOD playlist at
`/clips/<clip_id>/index.m3u8` and one byte-addressed bundle at
`/clips/<clip_id>/bundle.vtt`. Playlists use `#EXT-X-BYTERANGE` into the
bundle, so a player can fetch exactly the subtitle bytes for the cues it
needs. Byte-range GETs verify every touched segment's full length and digest
from one replica before any of its bytes are sent; a corrupt or short copy
falls through to the next replica. If every copy of a segment fails the
request gets `502`, and a request that already started a successful body is
closed early so the player notices it received fewer bytes than
`Content-Length` promised. The player should simply retry the same byte range
or playlist later; the handler retains no segment body between requests.

## Hot-swappable clip origin

When an archive migration changes where the replica bytes live, the serving
process has to be replaced without dropping the listening address or any
player connection. `RollingClipOrigin` runs each generation in its own
independent worker process and hands whole TCP connections to the selected
worker over a private Unix domain socket (`SCM_RIGHTS`). The same trusted
frozen `manifest` backs every generation, so published playlists, paths and
byte offsets stay valid forever; only the replica mapping and its
`open_segment` callable change on a reload. The entry point uses the Python
3.9+ standard library on POSIX and `spawn`, so the supplied `open_segment`
must be a picklable callable that the fresh worker can import and run.

```python
from subtitle_origin import Feed, RollingClipOrigin

# manifest is the same JSON-safe directory returned by Feed.freeze_clip.
# open_segment(replica_name, local_sequence) returns a binary context
# manager, exactly as clip_handler expects; carry any state it needs on the
# callable instance so it survives pickling into the worker process.
origin = RollingClipOrigin(
    ('127.0.0.1', 8090), manifest, replicas, open_segment,
    probe_range=(0, 77),          # closed interval inside bundle.vtt, <= 1 MiB
    probe_timeout=10,             # seconds, integer 1..30
)
host, port = origin.address       # actual bound address (port 0 picks one)

# Later, point the same manifest at new replica copies:
outcome = origin.reload(new_replicas, new_open_segment)

origin.close()                    # release the endpoint and all workers
```

### How a reload is decided

`reload` starts a candidate worker with the new replica configuration. Before
the candidate accepts any player connection it reads, in order, every segment
overlapping `probe_range` from its own copies, applying the same full-length
and SHA-256 verification and ordered replica fallback as playback. The probe
keeps no subtitle body, so it never serves a later request; each playback
request is verified afresh. While the probe runs, the service holds a switch
barrier:

- connections already given to the old worker keep running there, and any
  successful response already started is never truncated;
- new connections wait for the verdict without receiving any HTTP response.

`reload` returns one of:

- `applied` — the probe passed. Waiting and subsequent connections go to the
  new worker on the same address; the old worker finishes the connections it
  owns, exits and is reaped.
- `unverified` — a probe segment could not be verified from any replica.
  Everything keeps being served by the old worker; the candidate is discarded.
- `worker-exited` — the candidate died before reaching a verdict. The old
  worker continues; the candidate is reaped.
- `timeout` — the candidate did not finish the probe within
  `probe_timeout` (measured from candidate start to a complete verdict).
- `busy` — a switch is already running, or the previous generation is still
  draining. No third worker is started; at most two archive workers exist at
  any time.

Invalid configuration raises `ValueError` before the barrier is entered and
never interrupts the running service. A failed reload leaves the old
generation in place, so the operator can correct the configuration and call
`reload` again.

### Client waiting boundary

At most eight new connections wait inside the service during a barrier; any
further connection stays in the kernel listen backlog until a slot frees.
Within that bound, every connected client that already sent a valid request
gets exactly one response from its chosen worker over its original
connection — the service never forces a reconnect, hands a connection to a
failed candidate, or processes a request twice. Deployment code should keep
concurrent new connections during a switch within eight. Clients see no HTTP
response until the verdict, so their read timeout must cover the probe
duration (bounded by `probe_timeout` plus scheduling); after `applied` or a
failure verdict the connection proceeds normally without reconnecting.

`close()` stops listening and reclaims every worker the service started,
cancelling playback that has not completed; established successful responses
already in flight on a draining worker are allowed to finish first.

## Run locally

Requires Python 3.9+ and the standard library. The demo uses synthetic subtitle cues and a real HTTP server bound to an ephemeral loopback port.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
playlist=0->1 old_segment=200 over_quota=unchanged expired_segment=404 discontinuity=1
```
