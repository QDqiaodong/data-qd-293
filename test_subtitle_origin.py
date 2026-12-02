import unittest
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

from demo import exercise, subtitle
from subtitle_origin import (CapacityExceeded, Feed, MultilingualFeed,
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
