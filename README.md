# Live subtitle origin

Publish already segmented WebVTT through `Feed.publish(payload, discontinuity=...)` and serve `handler(feed)` with a Python HTTP server. Readers fetch a rolling HLS media playlist from `/live.m3u8` and individual segments from `/segments/<sequence>.vtt`. The media sequence advances as the playlist slides. A configurable grace count keeps recently delisted segments available to readers who already fetched a playlist.

The byte limit covers both listed and grace segments. Admission accounts for pending eviction. A rejected publish changes neither the playlist nor the next sequence. Expired segment URLs return HTTP 404. Discontinuity counts carry forward as segments expire.

The feed holds one fixed-duration track in process memory. The producer supplies complete WebVTT files with appropriate cue timing. The origin checks the header and manages publication state. Restarting the process resets the feed. Integrate this playlist into a master presentation separately when using a player.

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
