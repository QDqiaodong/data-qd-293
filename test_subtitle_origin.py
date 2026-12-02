import hashlib
import json
import tracemalloc
import unittest
from http import client as http_client
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from demo import exercise, subtitle
from subtitle_origin import (CapacityExceeded, Feed, MultilingualFeed, clip_handler,
                             multilingual_handler)

_HEADER = b'WEBVTT\n\n'


def vtt(size):
    """A complete WebVTT payload of exactly ``size`` bytes."""
    if size < len(_HEADER):
        raise ValueError('payload smaller than the WebVTT header')
    return _HEADER + b'x' * (size - len(_HEADER))


class LoopbackServer:
    def __init__(self, feed):
        self.http = ThreadingHTTPServer(('127.0.0.1', 0), multilingual_handler(feed))
        self.thread = Thread(target=self.http.serve_forever,
                             kwargs={'poll_interval': 0.01})
        self.client = build_opener(ProxyHandler({}))

    def __enter__(self):
        self.thread.start()
        self.base = f'http://127.0.0.1:{self.http.server_port}'
        return self

    def get(self, path):
        try:
            with self.client.open(self.base + path, timeout=2) as reply:
                return reply.status, dict(reply.headers), reply.read()
        except HTTPError as error:
            with error:
                return error.code, dict(error.headers), error.read()

    def code(self, path):
        return self.get(path)[0]

    def body(self, path):
        return self.get(path)[2]

    def __exit__(self, *exc):
        self.http.shutdown()
        self.thread.join()
        self.http.server_close()
        return False


class SubtitleTests(unittest.TestCase):
    def test_real_http_preserves_then_expires_old_playlist_reference(self):
        old, new, retained, latest, code = exercise()
        self.assertIn(b'/segments/0.vtt', old)
        self.assertNotIn(b'/segments/0.vtt', new)
        self.assertIn(b'#EXT-X-DISCONTINUITY\n', new)
        self.assertEqual((retained, code), (subtitle('zero'), 404))
        self.assertIn(b'#EXT-X-DISCONTINUITY-SEQUENCE:1\n', latest)

    def test_rejected_publish_consumes_no_sequence(self):
        feed = Feed(window=1, grace=0, duration=2, byte_limit=80)
        self.assertEqual(feed.publish(subtitle('first')), 0)
        with self.assertRaises(CapacityExceeded):
            feed.publish(subtitle('x' * 100))
        self.assertEqual(feed.segment(0), subtitle('first'))
        self.assertEqual(feed.publish(subtitle('second')), 1)


class MultilingualLiveTests(unittest.TestCase):
    def _feed(self, **overrides):
        params = dict(window=1, grace=1, duration=4, byte_limit=336,
                      max_segment_bytes=80, lookahead=4)
        params.update(overrides)
        return MultilingualFeed('en', ['fr'], **params)

    def test_acceptance_timeline_over_http(self):
        feed = self._feed()
        src0, fr0 = vtt(60), vtt(40)
        self.assertEqual(len(src0) + len(fr0), 100)
        self.assertEqual(feed.stage('fr', 0, 0, fr0), ('accepted', ()))
        self.assertEqual(feed.seal(0, 0, src0), (0, ()))
        self.assertEqual(feed.bytes_in_use(), 100)

        fr2, fr3, fr1 = vtt(80), vtt(80), vtt(80)
        self.assertEqual(feed.stage('fr', 2, 0, fr2), ('accepted', ()))
        self.assertEqual(feed.stage('fr', 3, 0, fr3), ('accepted', ()))
        # The current delivery is admitted and explicitly recalls the far
        # future draft; seq 2 survives.
        self.assertEqual(feed.stage('fr', 1, 0, fr1),
                         ('accepted', (('fr', 3, 0),)))
        self.assertEqual(feed.stage('fr', 2, 0, fr2), ('accepted', ()))

        src1 = vtt(76)
        self.assertEqual(feed.seal(1, 0, src1), (1, ()))
        self.assertEqual(feed.bytes_in_use(), 336)

        with LoopbackServer(feed) as server:
            status, headers, body = server.get('/tracks/fr/native/segments/1.vtt')
            self.assertEqual((status, body), (200, fr1))
            self.assertEqual(headers['Content-Type'], 'text/vtt')
            self.assertEqual(headers['Cache-Control'], 'no-store')
            self.assertEqual((server.code('/tracks/fr/fallback/segments/1.vtt'), server.body('/tracks/fr/fallback/segments/1.vtt')),
                             (200, fr1))
            # Old slot still served through its fixed URL while in grace.
            self.assertEqual((server.code('/tracks/fr/native/segments/0.vtt'), server.body('/tracks/fr/native/segments/0.vtt')),
                             (200, fr0))
            self.assertEqual((server.code('/tracks/en/native/segments/0.vtt'), server.body('/tracks/en/native/segments/0.vtt')),
                             (200, src0))
            # Staged-but-unsealed work is not readable in either mode.
            self.assertEqual(server.get('/tracks/fr/native/segments/2.vtt')[0], 404)
            self.assertEqual(server.get('/tracks/fr/fallback/segments/2.vtt')[0], 404)

            # Seal seq 2 on the next epoch without a matching translation.
            src2 = vtt(60)
            self.assertEqual(feed.seal(2, 1, src2), (2, ()))
            en_pl = server.get('/tracks/en/native/live.m3u8')
            fr_native = server.get('/tracks/fr/native/live.m3u8')
            fr_fallback = server.get('/tracks/fr/fallback/live.m3u8')
            for status_code, _, playlist in (en_pl, fr_native, fr_fallback):
                self.assertEqual(status_code, 200)
                self.assertIn(b'#EXT-X-VERSION:7', playlist)
                self.assertIn(b'#EXT-X-MEDIA-SEQUENCE:2', playlist)
                self.assertIn(b'#EXT-X-DISCONTINUITY\n', playlist)
                self.assertIn(b'#EXT-X-DISCONTINUITY-SEQUENCE:0', playlist)
            self.assertIn(b'#EXT-X-GAP\n', fr_native[2])
            # GAP follows EXTINF and immediately precedes the segment URI.
            gap_index = fr_native[2].index(b'#EXT-X-GAP\n')
            self.assertIn(b'#EXTINF:4,\n#EXT-X-GAP\n'
                          b'/tracks/fr/native/segments/2.vtt', fr_native[2])
            self.assertGreater(gap_index, fr_native[2].index(b'#EXTINF:4,\n'))
            self.assertNotIn(b'#EXT-X-GAP', fr_fallback[2])
            self.assertEqual(fr_native[1]['Content-Type'],
                             'application/vnd.apple.mpegurl')
            self.assertEqual(fr_native[1]['Cache-Control'], 'no-store')
            # Native gap fetches 404; fallback serves the source bytes.
            self.assertEqual(server.get('/tracks/fr/native/segments/2.vtt')[0], 404)
            self.assertEqual((server.code('/tracks/fr/fallback/segments/2.vtt'), server.body('/tracks/fr/fallback/segments/2.vtt')),
                             (200, src2))
            self.assertEqual((server.code('/tracks/en/native/segments/2.vtt'), server.body('/tracks/en/native/segments/2.vtt')),
                             (200, src2))

            # Re-deliver fr for seq 3 on the new epoch and seal it.
            fr3_epoch1 = vtt(50)
            self.assertEqual(feed.stage('fr', 3, 1, fr3_epoch1), ('accepted', ()))
            src3 = vtt(50)
            self.assertEqual(feed.seal(3, 1, src3), (3, ()))
            self.assertEqual((server.code('/tracks/fr/native/segments/3.vtt'), server.body('/tracks/fr/native/segments/3.vtt')),
                             (200, fr3_epoch1))
            self.assertEqual((server.code('/tracks/fr/fallback/segments/3.vtt'), server.body('/tracks/fr/fallback/segments/3.vtt')),
                             (200, fr3_epoch1))
            status, _, playlist = server.get('/tracks/fr/native/live.m3u8')
            self.assertEqual(status, 200)
            self.assertIn(b'#EXT-X-MEDIA-SEQUENCE:3', playlist)
            self.assertIn(b'#EXT-X-DISCONTINUITY-SEQUENCE:1', playlist)
            self.assertNotIn(b'#EXT-X-DISCONTINUITY\n', playlist)

            # The fallback URL published for seq 2 keeps returning that source.
            self.assertEqual((server.code('/tracks/fr/fallback/segments/2.vtt'), server.body('/tracks/fr/fallback/segments/2.vtt')),
                             (200, src2))
            # A late translation can no longer alter the sealed slot.
            self.assertEqual(feed.stage('fr', 2, 1, vtt(40)), ('stale', ()))
            self.assertEqual((server.code('/tracks/fr/fallback/segments/2.vtt'), server.body('/tracks/fr/fallback/segments/2.vtt')),
                             (200, src2))

            # Slide once more: seq 2 leaves window + grace and returns 404.
            self.assertEqual(feed.seal(4, 1, vtt(40)), (4, ()))
            self.assertEqual(server.get('/tracks/fr/fallback/segments/2.vtt')[0], 404)
            self.assertEqual(server.get('/tracks/fr/native/segments/2.vtt')[0], 404)

    def test_failed_seal_preserves_state_and_retry_succeeds_over_http(self):
        feed = MultilingualFeed('en', ['fr'], window=1, grace=1, duration=4,
                                byte_limit=245, max_segment_bytes=80, lookahead=4)
        source0, translation0, translation1 = vtt(70), vtt(70), vtt(70)
        self.assertEqual(feed.stage('fr', 0, 0, translation0), ('accepted', ()))
        self.assertEqual(feed.seal(0, 0, source0), (0, ()))
        self.assertEqual(feed.stage('fr', 1, 0, translation1), ('accepted', ()))
        self.assertEqual(feed.bytes_in_use(), 210)

        with LoopbackServer(feed) as server:
            status, _headers, before_playlist = server.get(
                '/tracks/fr/native/live.m3u8')
            self.assertEqual(status, 200)
            with self.assertRaises(CapacityExceeded):
                feed.seal(1, 0, vtt(70))
            # Nothing moved: same bytes, same playlist, still on sequence 0.
            self.assertEqual(feed.bytes_in_use(), 210)
            self.assertEqual(server.get('/tracks/fr/native/live.m3u8')[2],
                             before_playlist)
            self.assertIn(b'#EXT-X-MEDIA-SEQUENCE:0', before_playlist)
            self.assertEqual((server.code('/tracks/fr/native/segments/0.vtt'), server.body('/tracks/fr/native/segments/0.vtt')),
                             (200, translation0))

            # Shrink the source and retry the same sequence.
            source1 = vtt(35)
            self.assertEqual(feed.seal(1, 0, source1), (1, ()))
            self.assertEqual(feed.bytes_in_use(), 245)
            self.assertEqual((server.code('/tracks/en/native/segments/1.vtt'), server.body('/tracks/en/native/segments/1.vtt')),
                             (200, source1))
            self.assertEqual((server.code('/tracks/fr/native/segments/1.vtt'), server.body('/tracks/fr/native/segments/1.vtt')),
                             (200, translation1))
            self.assertEqual((server.code('/tracks/fr/fallback/segments/1.vtt'), server.body('/tracks/fr/fallback/segments/1.vtt')),
                             (200, translation1))

    def test_unknown_routes_return_404_and_empty_playlist_starts_at_zero(self):
        feed = self._feed()
        with LoopbackServer(feed) as server:
            status, _, playlist = server.get('/tracks/en/native/live.m3u8')
            self.assertEqual(status, 200)
            self.assertIn(b'#EXT-X-MEDIA-SEQUENCE:0', playlist)
            self.assertIn(b'#EXT-X-DISCONTINUITY-SEQUENCE:0', playlist)
            for path in ('/tracks/de/native/live.m3u8',
                         '/tracks/en/fallback/live.m3u8',
                         '/tracks/fr/bogus/live.m3u8',
                         '/tracks/fr/native/segments/9.vtt',
                         '/tracks/en/native/segments/0.vtt',
                         '/elsewhere'):
                self.assertEqual(server.get(path)[0], 404, path)

    def test_recall_order_farthest_slot_then_track_name(self):
        feed = MultilingualFeed('en', ['de', 'fr'], window=2, grace=2, duration=4,
                                byte_limit=140, max_segment_bytes=80, lookahead=6)
        feed.seal(0, 0, vtt(20))                       # 20 retained
        self.assertEqual(feed.stage('de', 1, 0, vtt(40))[0], 'accepted')
        self.assertEqual(feed.stage('de', 2, 0, vtt(20))[0], 'accepted')
        self.assertEqual(feed.stage('fr', 2, 0, vtt(20))[0], 'accepted')
        self.assertEqual(feed.bytes_in_use(), 100)
        # A new current-slot draft of 80 needs 40 bytes freed.  The far slot
        # (seq 2) is recalled first in track-name order; the minimum prefix is
        # two entries because one only frees 20.
        result = feed.stage('fr', 1, 0, vtt(80))
        self.assertEqual(result[0], 'accepted')
        self.assertEqual(result[1], (('de', 2, 0), ('fr', 2, 0)))
        self.assertEqual(feed.bytes_in_use(), 140)
        # Same-epoch identical resubmission is a free no-op.
        self.assertEqual(feed.stage('de', 1, 0, vtt(40)), ('accepted', ()))
        # A recalled identity may be resubmitted; here nothing fits so the
        # attempt is turned down without touching existing state.
        self.assertEqual(feed.stage('de', 2, 0, vtt(20)), ('capacity', ()))
        self.assertEqual(feed.bytes_in_use(), 140)

    def test_capacity_and_deferred_hold_nothing(self):
        feed = MultilingualFeed('en', ['fr'], window=2, grace=2, duration=4,
                                byte_limit=100, max_segment_bytes=80, lookahead=4)
        feed.seal(0, 0, vtt(70))
        self.assertEqual(feed.stage('fr', 1, 0, vtt(40)), ('capacity', ()))
        self.assertEqual(feed.bytes_in_use(), 70)

        credit_feed = MultilingualFeed('en', ['fr'], window=1, grace=1, duration=4,
                                       byte_limit=100, max_segment_bytes=80,
                                       lookahead=4)
        credit_feed.seal(0, 0, vtt(10))
        self.assertEqual(credit_feed.stage('fr', 1, 0, vtt(20))[0], 'accepted')
        self.assertEqual(credit_feed.stage('fr', 2, 0, vtt(15)),
                         ('deferred', ()))
        self.assertEqual(credit_feed.bytes_in_use(), 30)

    def test_seal_recalls_future_drafts_and_discards_old_epochs(self):
        feed = MultilingualFeed('en', ['fr'], window=2, grace=0, duration=4,
                                byte_limit=200, max_segment_bytes=80, lookahead=6)
        self.assertEqual(feed.seal(0, 0, vtt(40))[0], 0)
        self.assertEqual(feed.stage('fr', 1, 0, vtt(20))[0], 'accepted')
        self.assertEqual(feed.stage('fr', 2, 0, vtt(40))[0], 'accepted')
        self.assertEqual(feed.stage('fr', 3, 1, vtt(40))[0], 'accepted')
        self.assertEqual(feed.bytes_in_use(), 140)
        # Sealing seq 1 keeps both published slots (window=2) so nothing is
        # retired; the source only fits after recalling the farthest draft.
        sequence, recalled = feed.seal(1, 0, vtt(70))
        self.assertEqual(sequence, 1)
        self.assertEqual(recalled, (('fr', 3, 1),))
        self.assertEqual(feed.bytes_in_use(), 170)

        # Advancing the epoch on the next seal drops the stale epoch-0 draft
        # for seq 2, so that translation cannot enter the new-epoch slot.
        sequence, recalled = feed.seal(2, 1, vtt(30))
        self.assertEqual((sequence, recalled), (2, ()))
        self.assertEqual(feed.segment('fr', 'native', 2), None)
        self.assertEqual(feed.segment('fr', 'fallback', 2),
                         feed.segment('en', 'native', 2))
        # The discarded identity can be submitted again on the new epoch.
        self.assertEqual(feed.stage('fr', 3, 1, vtt(30))[0], 'accepted')

    def test_validation_and_stale_rules(self):
        with self.assertRaises(ValueError):
            MultilingualFeed('en', [], window=1, grace=0, duration=1,
                             byte_limit=10, max_segment_bytes=10, lookahead=2)
        with self.assertRaises(ValueError):
            MultilingualFeed('en', ['fr', 'fr'], window=1, grace=0, duration=1,
                             byte_limit=10, max_segment_bytes=10, lookahead=2)
        with self.assertRaises(ValueError):
            MultilingualFeed('en', ['en'], window=1, grace=0, duration=1,
                             byte_limit=10, max_segment_bytes=10, lookahead=2)
        with self.assertRaises(ValueError):
            MultilingualFeed('en', ['fr'], window=1, grace=0, duration=1,
                             byte_limit=10, max_segment_bytes=11, lookahead=2)
        with self.assertRaises(ValueError):
            MultilingualFeed('en', ['fr'], window=True, grace=0, duration=1,
                             byte_limit=10, max_segment_bytes=10, lookahead=2)
        feed = self._feed(lookahead=2)
        with self.assertRaises(ValueError):
            feed.stage('fr', 2, 0, vtt(10))           # beyond lookahead
        with self.assertRaises(ValueError):
            feed.stage('fr', True, 0, vtt(10))        # booleans are not integers
        with self.assertRaises(ValueError):
            feed.stage('en', 0, 0, vtt(10))           # source is not translatable
        with self.assertRaises(ValueError):
            feed.stage('fr', 0, 0, b'not a vtt')
        with self.assertRaises(ValueError):
            feed.stage('fr', 0, 0, vtt(81))           # over per-segment cap
        self.assertEqual(feed.stage('fr', 0, 0, vtt(20))[0], 'accepted')
        with self.assertRaises(ValueError):
            feed.stage('fr', 0, 0, vtt(21))           # same-epoch conflict
        self.assertEqual(feed.stage('fr', 0, 1, vtt(22))[0], 'accepted')
        self.assertEqual(feed.stage('fr', 0, 0, vtt(20)), ('stale', ()))
        with self.assertRaises(ValueError):
            feed.seal(1, 0, vtt(20))                  # wrong sequence
        with self.assertRaises(ValueError):
            feed.seal(0, 2, vtt(20))                  # epoch jump of two
        with self.assertRaises(ValueError):
            feed.seal(0, 1, vtt(20))                  # first seal must be epoch 0
        self.assertEqual(feed.seal(0, 0, vtt(20))[0], 0)
        with self.assertRaises(ValueError):
            feed.seal(1, 2, vtt(20))                  # still only +1 allowed later

    def test_concurrent_stage_and_seal_stay_consistent(self):
        feed = MultilingualFeed('en', ['de', 'fr'], window=2, grace=2, duration=4,
                                byte_limit=2000, max_segment_bytes=80, lookahead=8)
        errors = []

        def seal_worker():
            try:
                for sequence in range(20):
                    while True:
                        try:
                            feed.seal(sequence, 0, vtt(20))
                            break
                        except CapacityExceeded:
                            continue
            except Exception as exc:  # pragma: no cover - failure reporter
                errors.append(exc)

        def stage_worker(track):
            try:
                for sequence in range(20):
                    for _ in range(50):
                        outcome = feed.stage(track, sequence, 0, vtt(16))
                        if outcome[0] in ('accepted', 'stale'):
                            break
            except Exception as exc:  # pragma: no cover - failure reporter
                errors.append(exc)

        threads = [Thread(target=seal_worker)]
        threads += [Thread(target=stage_worker, args=(track,))
                    for track in ('de', 'fr')]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertLessEqual(feed.bytes_in_use(), 2000)
        playlist = feed.playlist('fr', 'fallback')
        self.assertIn(b'#EXTM3U', playlist)
        self.assertIsNotNone(feed.segment('en', 'native', 19))


if __name__ == '__main__':
    unittest.main()


_CUE = b'WEBVTT\n\n00:00.000 --> 00:01.000\n'


def bytes_vtt(fill, size):
    """A complete ASCII WebVTT payload of exactly ``size`` bytes."""
    return _CUE + fill * (size - len(_CUE))


class _Reader:
    """A short-reading, forward-only binary reader for a replica body."""

    def __init__(self, data, fail_after=None, on_close=None):
        self._data = data
        self._position = 0
        self._fail_after = fail_after
        self._on_close = on_close

    def read(self, count):
        if self._fail_after is not None and self._position >= self._fail_after:
            raise OSError('replica read failed')
        stop = len(self._data) if self._fail_after is None else min(
            len(self._data), self._fail_after)
        chunk = self._data[self._position:min(stop, self._position + count)]
        self._position += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self._on_close is not None:
            self._on_close()
        return False


class ClipLoopback:
    """Serve one clip handler and record every replica open call."""

    def __init__(self, manifest, replicas, store, failures=None):
        self.opens = []
        self._closed = self._bump
        self.closes = 0
        self._store = store
        self._failures = failures or {}

        def open_segment(name, local):
            self.opens.append((name, local))
            return _Reader(self._store[(name, local)],
                           self._failures.get((name, local), None),
                           on_close=self._closed)

        self.http = ThreadingHTTPServer(('127.0.0.1', 0),
                                        clip_handler(manifest, replicas, open_segment))
        self.client = build_opener(ProxyHandler({}))

    def __enter__(self):
        self.thread = Thread(target=self.http.serve_forever,
                             kwargs={'poll_interval': 0.01})
        self.thread.start()
        self.base = f'http://127.0.0.1:{self.http.server_port}'
        return self

    def request(self, path, headers=None):
        request = Request(self.base + path, headers=headers or {})
        try:
            with self.client.open(request, timeout=5) as reply:
                return reply.status, dict(reply.headers), reply.read()
        except HTTPError as error:
            with error:
                return error.code, dict(error.headers), error.read()

    def _bump(self):
        self.closes += 1

    def raw(self, path, headers=None):
        """A live connection whose response can be read incrementally."""
        connection = http_client.HTTPConnection('127.0.0.1',
                                                self.http.server_port, timeout=5)
        connection.request('GET', path, headers=headers or {})
        return connection, connection.getresponse()

    def __exit__(self, *exc):
        self.http.shutdown()
        self.thread.join()
        self.http.server_close()
        return False


class ClipFreezeTests(unittest.TestCase):
    def _feed(self, **overrides):
        params = dict(window=3, grace=2, duration=2, byte_limit=1000)
        params.update(overrides)
        return Feed(**params)

    def test_freeze_captures_range_with_carried_breaks(self):
        feed = self._feed()
        feed.publish(bytes_vtt(b'a', 20), discontinuity=True)  # seq 0: early break
        feed.publish(bytes_vtt(b'b', 20))                      # seq 1
        feed.publish(bytes_vtt(b'c', 37))                      # seq 2
        feed.publish(bytes_vtt(b'd', 41), discontinuity=True)  # seq 3: in-range break
        before_playlist = feed.playlist()
        before_next = None
        manifest = feed.freeze_clip('clip-a', 2, 4)
        self.assertEqual(set(manifest), {'clip_id', 'duration', 'first',
                                         'discontinuity_sequence', 'segments'})
        self.assertEqual((manifest['clip_id'], manifest['duration'],
                          manifest['first']),
                         ('clip-a', 2, 2))
        self.assertEqual(manifest['discontinuity_sequence'], 1)
        self.assertEqual([s['sequence'] for s in manifest['segments']], [2, 3])
        self.assertEqual([s['length'] for s in manifest['segments']], [37, 41])
        self.assertEqual([s['discontinuity'] for s in manifest['segments']],
                         [False, True])
        self.assertEqual(manifest['segments'][0]['sha256'],
                         hashlib.sha256(bytes_vtt(b'c', 37)).hexdigest())
        self.assertEqual(json.loads(json.dumps(manifest)), manifest)
        # Freezing changed neither the playlist nor the live numbering.
        self.assertEqual(feed.playlist(), before_playlist)
        self.assertEqual(feed.publish(bytes_vtt(b'e', 20)), 4)

    def test_freeze_survives_sliding_window(self):
        feed = self._feed(window=2, grace=2, duration=2, byte_limit=1000)
        feed.publish(bytes_vtt(b'a', 20), discontinuity=True)
        feed.publish(bytes_vtt(b'b', 20))
        feed.publish(bytes_vtt(b'c', 37))
        feed.publish(bytes_vtt(b'd', 41), discontinuity=True)
        manifest = feed.freeze_clip('clip-a', 2, 4)
        for fill in b'efgh':
            feed.publish(bytes_vtt(fill.to_bytes(1, 'big'), 20))
        self.assertIsNone(feed.segment(2))
        self.assertEqual([s['length'] for s in manifest['segments']], [37, 41])
        self.assertEqual(manifest['discontinuity_sequence'], 1)

    def test_freeze_revalidates_range_and_limits(self):
        feed = self._feed()
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 0, 1)          # nothing published
        feed.publish(bytes_vtt(b'a', 20))
        for clip_id in ('', 'A', 'clip_a', 'a' * 33):
            with self.assertRaises(ValueError):
                feed.freeze_clip(clip_id, 0, 1)
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', True, 1)
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 0, True)
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 0, 0)          # empty range
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 0, 2)          # beyond retention
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 5, 6)          # before retention
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 0, 129)
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 10 ** 20, 10 ** 20)
        with self.assertRaises(ValueError):
            feed.freeze_clip('clip-a', 10 ** 20 - 1, 10 ** 20)


class ClipServeTests(unittest.TestCase):
    def _freeze(self, feed):
        feed.publish(bytes_vtt(b'a', 20), discontinuity=True)   # seq 0: early break
        feed.publish(bytes_vtt(b'b', 20))                       # seq 1
        feed.publish(bytes_vtt(b'c', 37))                       # seq 2
        feed.publish(bytes_vtt(b'd', 41), discontinuity=True)   # seq 3: in-range break
        return feed.freeze_clip('clip-a', 2, 4)

    @staticmethod
    def _store(good_two, good_three):
        return {('rep-a', 10): good_two, ('rep-a', 11): good_three,
                ('rep-b', 20): good_three}

    def test_manifest_and_cross_segment_range(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        two, three = bytes_vtt(b'c', 37), bytes_vtt(b'd', 41)
        # Advance the live feed until sequence 2 has expired; the frozen
        # directory must still serve it.
        for fill in b'efgh':
            feed.publish(bytes_vtt(fill.to_bytes(1, 'big'), 20))
        self.assertIsNone(feed.segment(2))
        store = self._store(two, three)
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        with ClipLoopback(manifest, replicas, store) as server:
            status, headers, playlist = server.request('/clips/clip-a/index.m3u8')
            self.assertEqual(status, 200)
            self.assertEqual(headers['Content-Type'],
                             'application/vnd.apple.mpegurl')
            self.assertEqual(headers['Cache-Control'], 'no-store')
            self.assertEqual(server.opens, [])
            self.assertEqual(playlist.splitlines(), [
                b'#EXTM3U', b'#EXT-X-VERSION:4', b'#EXT-X-PLAYLIST-TYPE:VOD',
                b'#EXT-X-TARGETDURATION:2', b'#EXT-X-MEDIA-SEQUENCE:2',
                b'#EXT-X-DISCONTINUITY-SEQUENCE:1', b'#EXTINF:2,',
                b'#EXT-X-BYTERANGE:37@0', b'/clips/clip-a/bundle.vtt',
                b'#EXT-X-DISCONTINUITY', b'#EXTINF:2,',
                b'#EXT-X-BYTERANGE:41@37', b'/clips/clip-a/bundle.vtt',
                b'#EXT-X-ENDLIST'])

            status, headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                  {'Range': 'bytes=33-44'})
            self.assertEqual(status, 206)
            self.assertEqual(headers['Content-Range'], 'bytes 33-44/78')
            self.assertEqual(headers['Content-Length'], '12')
            self.assertEqual(headers['Content-Type'], 'text/vtt')
            self.assertEqual(headers['Cache-Control'], 'no-store')
            self.assertEqual(headers['Accept-Ranges'], 'bytes')
            self.assertEqual(body, two[33:37] + three[:8])
            self.assertEqual(server.opens, [('rep-a', 10), ('rep-a', 11)])
            self.assertEqual(server.closes, 2)

            status, headers, body = server.request('/clips/clip-a/bundle.vtt')
            self.assertEqual(status, 200)
            self.assertEqual(headers['Content-Length'], '78')
            self.assertNotIn('Content-Range', headers)
            self.assertEqual(body, two + three)

            # Right edge clamps to the end of the bundle.
            status, headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                  {'Range': 'bytes=70-'})
            self.assertEqual((status, headers['Content-Range']), (206, 'bytes 70-77/78'))
            self.assertEqual(body, three[33:])
            # Open-ended range inside the first segment only touches it.
            server.opens.clear()
            server.request('/clips/clip-a/bundle.vtt', {'Range': 'bytes=0-5'})
            self.assertEqual(server.opens, [('rep-a', 10)])

    def test_unsatisfiable_ranges_never_touch_replicas(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        store = self._store(bytes_vtt(b'c', 37), bytes_vtt(b'd', 41))
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        with ClipLoopback(manifest, replicas, store) as server:
            cases = [
                ('bytes=0-1,5-6', 416),          # multiple ranges
                ('bytes=-5', 416),               # suffix range
                ('bytes=78-', 416),              # beyond the view
                ('bytes=40-39', 416),            # backwards
                ('items=0-5', 416),              # wrong unit
                ('bytes=abc', 416),              # malformed
                ('bytes=0-1,', 416),             # trailing comma
                ('bytes=1-2, 3-4', 416),         # duplicate header form
            ]
            for value, expected in cases:
                status, headers, _body = server.request('/clips/clip-a/bundle.vtt',
                                                        {'Range': value})
                self.assertEqual(status, expected, value)
                self.assertEqual(headers['Content-Range'], 'bytes */78', value)
            self.assertEqual(server.opens, [])
            self.assertEqual(server.request('/clips/clip-a/bundle.vtt',
                                            {'Range': 'bytes=78-78'})[0], 416)
            self.assertEqual(server.opens, [])
            self.assertEqual(server.request('/clips/other/index.m3u8')[0], 404)
            self.assertEqual(server.request('/')[0], 404)
            self.assertEqual(server.opens, [])

    def test_bad_first_replica_falls_back_to_second(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        good_two, good_three = bytes_vtt(b'c', 37), bytes_vtt(b'd', 41)
        wrong = bytearray(good_three)
        wrong[-1] = ord('X')  # same length, last byte differs (outside range)
        store = {('rep-a', 10): good_two, ('rep-a', 11): bytes(wrong),
                 ('rep-b', 20): good_three}
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        with ClipLoopback(manifest, replicas, store) as server:
            status, headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                  {'Range': 'bytes=33-44'})
            self.assertEqual(status, 206)
            self.assertEqual(body, good_two[33:37] + good_three[:8])
            self.assertEqual(server.opens, [('rep-a', 10), ('rep-a', 11),
                                            ('rep-b', 20)])
            self.assertEqual(server.closes, 3)  # every attempt releases its reader
            # The untouched range still serves the original bytes.
            status, _headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                    {'Range': 'bytes=70-77'})
            self.assertEqual(status, 206)
            self.assertEqual(body, good_three[-8:])

    def test_failing_second_replica_short_circuits_response(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        good_two, good_three = bytes_vtt(b'c', 37), bytes_vtt(b'd', 41)
        wrong = bytearray(good_three)
        wrong[-1] = ord('X')
        store = {('rep-a', 10): good_two, ('rep-a', 11): bytes(wrong),
                 ('rep-b', 20): good_three}
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        failures = {('rep-b', 20): 8}  # verified bytes 0..7, then OSError
        with ClipLoopback(manifest, replicas, store, failures) as server:
            connection, response = server.raw('/clips/clip-a/bundle.vtt',
                                             {'Range': 'bytes=33-44'})
            try:
                served = b''
                try:
                    served = response.read(64)
                except http_client.IncompleteRead as error:
                    served = error.partial
                if response.status == 502:
                    self.assertEqual(served, b'clip segment unavailable\n')
                else:
                    self.assertEqual(response.status, 206)
                    self.assertEqual(response.getheader('Content-Range'),
                                     'bytes 33-44/78')
                    # Only the four verified bytes from segment 2 were sent.
                    self.assertEqual(served, good_two[33:37])
                    self.assertLess(len(served), 12)
            finally:
                connection.close()
            # Recovery: the same range succeeds on the next request.
            failures.clear()
            status, headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                  {'Range': 'bytes=33-44'})
            self.assertEqual(status, 206)
            self.assertEqual(body, good_two[33:37] + good_three[:8])

    def test_alternate_directory_with_matching_bytes_skips_fallback(self):
        # A second live feed whose sequence 3 payload is exactly rep-a's copy.
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        feed2 = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        feed2.publish(bytes_vtt(b'a', 20), discontinuity=True)
        feed2.publish(bytes_vtt(b'b', 20))
        feed2.publish(bytes_vtt(b'c', 37))
        feed2.publish(bytes_vtt(b'd2', 41), discontinuity=True)
        alternate = feed2.freeze_clip('clip-a', 2, 4)
        good_two, good_three = bytes_vtt(b'c', 37), bytes_vtt(b'd', 41)
        alt_three = bytes_vtt(b'd2', 41)
        store = {('rep-a', 10): good_two, ('rep-a', 11): alt_three,
                 ('rep-b', 20): good_three}
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        with ClipLoopback(alternate, replicas, store) as server:
            status, _headers, body = server.request('/clips/clip-a/bundle.vtt',
                                                    {'Range': 'bytes=33-44'})
            self.assertEqual(status, 206)
            self.assertEqual(body, good_two[33:37] + alt_three[:8])
            self.assertEqual(server.opens, [('rep-a', 10), ('rep-a', 11)])

    def test_handler_construction_validation_and_immutability(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        manifest = self._freeze(feed)
        store = self._store(bytes_vtt(b'c', 37), bytes_vtt(b'd', 41))
        bad_manifests = [None, [], {}, dict(manifest, extra=1),
                         dict(manifest, clip_id='bad_id'),
                         dict(manifest, duration=0),
                         dict(manifest, first=3),
                         dict(manifest, duration=True),
                         dict(manifest, discontinuity_sequence=-1),
                         dict(manifest, segments=[dict(manifest['segments'][0])])]
        segments = [dict(segment) for segment in manifest['segments']]
        segments[0]['sequence'] = 5
        bad_manifests.append(dict(manifest, segments=segments))
        segments = [dict(segment) for segment in manifest['segments']]
        segments[0]['length'] = 6
        bad_manifests.append(dict(manifest, segments=segments))
        segments = [dict(segment) for segment in manifest['segments']]
        segments[0]['sha256'] = 'Z' * 64
        bad_manifests.append(dict(manifest, segments=segments))
        segments = [dict(segment) for segment in manifest['segments']]
        segments[0]['discontinuity'] = 1
        bad_manifests.append(dict(manifest, segments=segments))
        for bad in bad_manifests:
            with self.assertRaises(ValueError):
                clip_handler(bad, {2: [('r', 0)], 3: [('r', 1)]},
                             lambda name, local: store[('rep-a', 10)])
        good = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        bad_replicas = [
            None, [], {2: [('rep-a', 10)]}, {2: [('rep-a', 10), ('rep-b', 20)],
                                              3: [('rep-a', 11), ('rep-b', 20)],
                                              4: [('rep-a', 12)]},
            {2: [], 3: [('rep-a', 11)]},
            {2: [('rep-a', 10), ('rep-a', 12), ('rep-b', 20)], 3: [('rep-a', 11)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-a', 20)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('bad_name', 20)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', True)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', -1)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 10 ** 20)]},
            {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20, 30)]},
        ]
        for bad in bad_replicas:
            with self.assertRaises(ValueError):
                clip_handler(manifest, bad, lambda name, local: None)
        # Mutating the source mapping after construction changes nothing.
        replicas = {2: [('rep-a', 10)], 3: [('rep-a', 11), ('rep-b', 20)]}
        handler_type = clip_handler(manifest, replicas,
                                    lambda name, local: _Reader(store[(name, local)]))
        manifest['segments'][0]['length'] = 99
        replicas[2].append(('rep-b', 20))
        replicas[3] = []
        with ThreadingHTTPServer(('127.0.0.1', 0), handler_type) as http:
            thread = Thread(target=http.serve_forever,
                            kwargs={'poll_interval': 0.01})
            thread.start()
            try:
                client = build_opener(ProxyHandler({}))
                with client.open(f'http://127.0.0.1:{http.server_port}'
                                 '/clips/clip-a/index.m3u8', timeout=5) as reply:
                    playlist = reply.read()
                self.assertIn(b'#EXT-X-BYTERANGE:41@37', playlist)
            finally:
                http.shutdown()
                thread.join()


class ClipStreamingTests(unittest.TestCase):
    def test_full_clip_streams_with_bounded_heap(self):
        size = 768 * 1024
        feed = Feed(window=4, grace=6, duration=2, byte_limit=9 * size + 1000)
        payloads = []
        for index in range(9):
            payload = bytes_vtt(bytes([ord('a') + index]), size)
            payloads.append(payload)
            feed.publish(payload)
        manifest = feed.freeze_clip('big-clip', 0, 9)
        store = {('rep', index): payload for index, payload in enumerate(payloads)}
        replicas = {index: [('rep', index)] for index in range(9)}

        def open_segment(name, local):
            return _Reader(store[(name, local)])

        handler_type = clip_handler(manifest, replicas, open_segment)
        server = ThreadingHTTPServer(('127.0.0.1', 0), handler_type)
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        thread.start()
        connection = http_client.HTTPConnection('127.0.0.1', server.server_port,
                                                timeout=10)
        try:
            tracemalloc.start()
            connection.putrequest('GET', '/clips/big-clip/bundle.vtt')
            connection.putheader('Range', f'bytes=0-{9 * size - 1}')
            connection.endheaders()
            response = connection.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader('Content-Range'),
                             f'bytes 0-{9 * size - 1}/{9 * size}')
            digest = hashlib.sha256()
            total = 0
            while True:
                chunk = response.read(65536)
                if not chunk:
                    break
                total += len(chunk)
                digest.update(chunk)
                self.assertLessEqual(tracemalloc.get_traced_memory()[0], 4 * 1024 * 1024)
            current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
            connection.close()
            server.shutdown()
            thread.join()
            server.server_close()
        self.assertEqual(total, 9 * size)
        self.assertEqual(digest.hexdigest(),
                         hashlib.sha256(b''.join(payloads)).hexdigest())
        self.assertLess(peak, 4 * 1024 * 1024)
