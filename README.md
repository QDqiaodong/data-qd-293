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

## Editing a broadcast with replayed segments

A finished broadcast may be cut down for a replay: drop the ad break and
move an earlier passage to the end. `Feed.freeze_edit(clip_id, spans)` takes
one to 128 half-open live-sequence ranges that may overlap, repeat or arrive
in any order, and freezes their expansion as a single film. It reads from one
consistent retention view (grace slots included), refuses the call if any
selected segment is expired or unpublished, and leaves the live feed's
sequence, playlist and retention untouched. Every expanded position is one
film position, and a duplicate position is charged again to the 128-position
and 64 MiB limits.

```python
import json
from subtitle_origin import Feed, export_edit

feed = Feed(window=4, grace=2, duration=2, byte_limit=1 << 20)
# ... publish live segments 0..3 ...

# Film = [0, 1, 3, 1]: keep 0-1, append 3, then replay 1 at the tail.
edit = feed.freeze_edit('replay-9', [(0, 2), (3, 4), (1, 2)])
json.dump(edit, open('replay-9.json', 'w'))
```

The result is JSON-safe `{"manifest": ..., "source_sequences": [...]}`.
`source_sequences` names the live sequence behind every film position, in
film order. `manifest` carries the same fields as `freeze_clip` but numbers
the film from `first = 0` with `discontinuity_sequence = 0`; each position's
duration, byte length and full SHA-256 are the selected source segment's.
Discontinuities are carried from the selected source segment itself, and any
film position whose source does not continue its predecessor gets one too.
Historical breaks before the selection are not counted.

`manifest` is exactly what `clip_handler` already serves, so once the film is
complete you can publish it through the unchanged VOD path. Before that,
write it with `export_edit`:

```python
def read_at(offset, size): ...     # return up to size resident target bytes
def write_at(offset, data): ...    # return the positive prefix accepted

replicas = {0: [('primary', 0)],
            1: [('primary', 1), ('backup', 1)],
            3: [('primary', 3)]}   # keys are the *deduplicated* live sequences

report = export_edit(edit, replicas, open_segment, read_at, write_at)
if report['ready']:
    # Every film position is confirmed: publish `edit['manifest']` via
    # clip_handler / RollingClipOrigin exactly like a frozen clip.
    ...
```

`replicas` and `open_segment` follow the archived-clip contract, but the
mapping is keyed by the distinct live sequences the edit selects, not by
film position: one live sequence may appear many times in the film. The
target is owned by the caller for this round (no other writers, not yet
published). `read_at(offset, size)` and `write_at(offset, data)` take
1-65536-byte requests, may short-read or short-write, and may raise `OSError`
after partially writing; the export only touches the film's byte range and
never truncates. Structural problems in the arguments raise `ValueError`
before any replica is opened or the target is read.

Each call is one resumable round. It first reads the target's actual
surviving bytes and re-verifies every film position from that content alone
(never from a previous round's memory or write results). A missing position
is refilled from any already-verified position of the same live sequence in
the target whenever one exists, and only otherwise is the sequence opened
from its ordered replicas and verified once for all of its positions. At most
one open happens per configured replica reference per round, no matter how
many film positions share the sequence. A position is reported verified only
after it was written and then read back with the expected digest; a replica
that fails full verification never authorizes a position it partially
supplied.

The return value is

```python
{"ready": bool,
 "verified": [film position, ...],
 "source_unavailable": [...],
 "target_unavailable": [...]}
```

All three lists are ascending, disjoint and together cover every film
position. `source_unavailable` means no trustworthy body was obtained for
that position (its live sequence could not be verified from any replica);
`target_unavailable` means the body was known but the target could not write
or read it back. `ready` is true only when `verified` covers every position,
and only then may the caller publish `edit["manifest"]` as a complete
package. Unverified bytes left by a failed write are never counted; simply
reopen the same target and call `export_edit` again to resume, or use the
unchanged `clip_handler` / `RollingClipOrigin` path once `ready` is true.

The export streams through private temporary spool files, so neither a
complete archive segment nor the whole film has to fit on the Python heap;
spools are removed when the call returns.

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

## Taking a replica offline for maintenance

A physical archive copy can be taken down for maintenance without changing the
listening address or the manifest. Declare the replica names that operations
owns when constructing the origin:

```python
origin = RollingClipOrigin(
    ('127.0.0.1', 8090), manifest, replicas, open_segment,
    probe_range=(0, 77), probe_timeout=10,
    managed_replicas=('primary',),   # 0..16 distinct legal replica names
)
```

Names are fixed for the instance; a later `reload` may give a managed name
different local sequence numbers (or map it onto different files), and the
maintenance state follows the *name* across every local segment, the current
worker, generations still draining old connections and running candidate
probes. Replica names not listed in `managed_replicas` keep serving exactly as
before, and the default (`managed_replicas=()`) preserves the original
behaviour.

When the archive team is ready to stop a copy, pause its name and poll until
the copy is truly quiescent:

```python
import time

state = origin.pause_replica('primary')   # 'draining' or 'drained'
while state == 'draining':
    time.sleep(0.2)
    state = origin.pause_replica('primary')  # repeat call = drain query
# state == 'drained': every admitted attempt has left open_segment / context
# entry, read and exit (or failed to open), including attempts in old workers
# and candidate probes; a killed callback's process has been reaped and its
# file locks released. Only now may the physical copy be disconnected.

# ...perform the maintenance...

origin.resume_replica('primary')          # returns None; idempotent
```

`pause_replica` closes new admission for the name immediately. An attempt
admitted just before the pause is allowed to finish; the status stays
`draining` while such an attempt (including one blocked inside its context
exit) exists, and becomes `drained` only after all of them end. `resume_replica`
re-allows new attempts; calling it on an already-open name returns `None`.
Pausing or resuming a name that was never declared (or an illegal name) raises
`ValueError`; calling either entry after `close()` raises `RuntimeError`.

While a name is paused, every replica attempt walks the configured order and
skips that name *before* calling `open_segment`, trying the remaining copies
with the same full-length and SHA-256 verification and Range semantics. A
candidate `reload` probe likewise verifies `probe_range` only from
maintenance-allowed copies, so a switch can succeed from a healthy backup while
the maintained copy is down; a candidate with no verifiable allowed copy
finishes as `unverified` and leaves the old generation in place.

Players see the usual contract plus two maintenance signals:

- `503` for the first requested segment when no copy could deliver it and at
  least one candidate was skipped because its replica is paused. The player
  should retry the same URL/Range after a short backoff (or once maintenance is
  over); nothing unverified was sent.
- `502` when every failure came from admitted archive attempts (corrupt or
  unreadable copies), exactly as before.
- A response whose success headers were already sent can still end short on a
  later segment (fewer bytes than the promised `Content-Length`, connection
  closed), whether the later segment failed verification or its only
  candidates were skipped. The player should re-request the same byte range
  and keep the verified bytes it already received.

## Coalesced clip origin

When many players seek inside the same archived subtitle segment at once, a
plain `clip_handler` opens its own replica copy and reads the whole segment
for every request, multiplying object-store traffic for one popular clip.
`CoalescedClipOrigin` keeps the same trusted directory, replica mapping and
`open_segment` callback, but merges those concurrent reads: requests that
start waiting for one segment while its first verification round is still
running join a single shared batch and are served from one verified read.

The manifest still comes from `Feed.freeze_clip`; the playlist,
`bundle.vtt` paths, byte view, single-Range rule and successful response
fields are identical to `clip_handler`, and `Feed`, `clip_handler` and
`RollingClipOrigin` keep their existing behavior.

```python
from http.server import ThreadingHTTPServer
from subtitle_origin import CoalescedClipOrigin

# manifest: the JSON-safe directory from Feed.freeze_clip.
# replicas: ordered (replica_name, local_sequence) choices per sequence.
# open_segment(name, local): a binary context manager, as clip_handler uses.
origin = CoalescedClipOrigin(
    manifest, replicas, open_segment,
    read_limit=2,       # at most 1..4 concurrent replica open/read operations
    request_limit=8,    # at most 1..16 accepted body requests in flight
)
http = ThreadingHTTPServer(('127.0.0.1', 8090), origin.handler)
http.serve_forever()
```

`read_limit` bounds replica open/read operations across the whole instance:
every opened replica holds one slot from the `open_segment` call until its
context exits, and a replica is never opened once a batch has no waiter.
Verified bytes are spooled to a private temporary file (never held whole in
Python memory) and delivered to every member in bounded blocks, so eight
near-whole-segment ranges of a 1 MiB fragment share one read with a small,
bounded heap footprint; the spool is released when the batch ends. Each
request still waits on its own budget.

### Wait budget and status codes

A body request may carry `X-Archive-Wait-Ms`, a decimal integer from 1 to
30000 (default 5000). Each intersected segment gets its own fresh budget
measured on a monotonic clock, covering the wait for a read slot and any
shared or supplementary verification; time spent sending earlier segments is
never deducted. Judgement order is Range first, then the wait budget, then
the request quota. Playlists, 404s and invalid Ranges never touch the
archive and never consume a body request slot.

- `200`/`206` — the requested verified bytes. Headers are sent only after the
  first segment verifies, with the full original `Content-Length`.
- `400` — a repeated or malformed `X-Archive-Wait-Ms`; no replica is opened.
- `416` — an unsatisfiable Range; no replica is opened.
- `502` — every available replica of the first needed segment failed
  verification while the request was still waiting.
- `503` — all `request_limit` body slots are taken. The request is refused
  immediately and opens no replica; retry it later (with backoff) once other
  requests finish, since slots are released as soon as a request completes.
- `504` — this request's own wait budget expired before successful headers
  were sent. One request timing out never cancels other requests on the same
  segment; retry the same Range later.

If a later segment fails or times out after successful headers were already
sent, the already delivered bytes and the original `Content-Length` are kept
and the connection is then closed, so the player sees a response shorter than
promised. A failed or timed-out segment never emits unverified bytes.

### Player retry guidance

- On `503`, retry the same request after a short backoff; it only means the
  instance was momentarily at its request capacity and nothing was read.
- On `504`, retry the same byte Range; the archive may simply have been slow
  for this request's budget while other requests continued unaffected.
- On a short response (fewer bytes than `Content-Length`, connection closed),
  re-request the same Range to resume from the missing segment; verified
  bytes already received are safe to keep.
- On `502`, do not hammer the same clip immediately: every replica failed
  verification. Treat it as a data/availability problem and retry after the
  deployment has corrected the replica contents.

`origin.waiting_for(sequence)` reports how many HTTP requests are still
waiting for that segment's verified delivery (queued or in a reading batch,
excluding any that already got a result or timed out), so a deployment can
compare player demand against the archive's actual read volume.

## Run locally

Requires Python 3.9+ and the standard library. The demo uses synthetic subtitle cues and a real HTTP server bound to an ephemeral loopback port.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B edit_demo.py
```

Expected demonstration output:

```text
playlist=0->1 old_segment=200 over_quota=unchanged expired_segment=404 discontinuity=1
```

`edit_demo.py` freezes the film `[0, 1, 3, 1]`, exports it into a real target
file, resumes by reopening that same target when a round is not ready, and
serves the exported bundle through `clip_handler`; it prints

```text
ready= True verified= [0, 1, 2, 3]
playlist_breaks= 2 splice_bytes= b'0\nzer'
```
