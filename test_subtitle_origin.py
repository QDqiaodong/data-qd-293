import unittest

from demo import exercise, subtitle
from subtitle_origin import CapacityExceeded, Feed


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
