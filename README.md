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
