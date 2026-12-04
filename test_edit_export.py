"""Tests for frozen edit directories and resumable export into a target."""
import hashlib
import shutil
import json
import os
import tracemalloc
import unittest
from http import client as http_client
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

from subtitle_origin import Feed, clip_handler, export_edit

_HEADER = b'WEBVTT\n'
_CUE = b'WEBVTT\n\n00:00.000 --> 00:01.000\n'


def vtt(size):
    """A complete WebVTT payload of exactly ``size`` bytes."""
    if size < len(_HEADER):
        raise ValueError('payload smaller than the WebVTT header')
    return _HEADER + b'x' * (size - len(_HEADER))


def bytes_vtt(fill, size):
    return _CUE + fill * (size - len(_CUE))


class _Store:
    """A replica body source with forward-only, optionally short readers."""

    def __init__(self, bodies, *, short_reads=False, failures=None, opens=None):
        self._bodies = dict(bodies)
        self._short = short_reads
        self._failures = failures or {}
        self.opens = opens if opens is not None else []

    def open_segment(self, name, local):
        self.opens.append((name, local))
        data = self._bodies[(name, local)]
        failure = self._failures.get((name, local))
        short = self._short

        class Reader:
            def __init__(self):
                self._position = 0
                self._served = 0

            def read(self, count):
                if failure is not None and self._position >= failure:
                    raise OSError('replica read failed')
                limit = min(count, len(data) - self._position)
                if short and limit > 0:
                    limit = min(limit, 7)
                chunk = data[self._position:self._position + limit]
                self._position += len(chunk)
                return chunk

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        return Reader()


class MemoryTarget:
    """A random-access target tracking actual bytes, not write success."""

    def __init__(self, *, failing_write=None, partial_write=None):
        self._data = bytearray()
        self._failing_write = failing_write
        self._partial_write = partial_write
        self.writes = []
        self.reads = 0

    def read_at(self, offset, size):
        self.reads += 1
        return bytes(self._data[offset:offset + size])

    def write_at(self, offset, data):
        self.writes.append((offset, len(data)))
        if self._failing_write is not None and offset == self._failing_write:
            raise OSError('target write failed')
        if self._partial_write is not None and offset == self._partial_write:
            cut = max(1, len(data) // 2)
            self._extend(offset + cut)
            self._data[offset:offset + cut] = data[:cut]
            raise OSError('target partial write failed')
        self._extend(offset + len(data))
        self._data[offset:offset + len(data)] = data
        return len(data)

    def _extend(self, size):
        if len(self._data) < size:
            self._data.extend(b'\0' * (size - len(self._data)))

    def corrupt(self, offset, value):
        self._data[offset] = value

    def reopen(self):
        """A fresh target view over the same bytes, with no failure controls."""
        fresh = MemoryTarget()
        fresh._data = self._data
        return fresh

    def body(self):
        return bytes(self._data)


class DiskTarget:
    """A target backed by a real file with optional short, chunked writes."""

    def __init__(self, path, *, chunk=None):
        self._path = path
        self._chunk = chunk or 4096
        with open(path, 'wb'):
            pass

    def read_at(self, offset, size):
        with open(self._path, 'rb') as handle:
            handle.seek(offset)
            return handle.read(size)

    def write_at(self, offset, data):
        accepted = min(len(data), self._chunk)
        with open(self._path, 'r+b') as handle:
            handle.seek(offset)
            handle.write(data[:accepted])
        return accepted

    def renumber(self):
        """Return a second target view over the same file."""
        return DiskTarget(self._path, chunk=self._chunk)


class ClipVod:
    """Serve the frozen manifest through the unchanged clip handler."""

    def __init__(self, manifest, replicas, store):
        self.opens = store.opens
        self.http = ThreadingHTTPServer(
            ('127.0.0.1', 0), clip_handler(manifest, replicas,
                                           store.open_segment))
        self.client = build_opener(ProxyHandler({}))

    def __enter__(self):
        self.thread = Thread(target=self.http.serve_forever,
                             kwargs={'poll_interval': 0.01})
        self.thread.start()
        self.base = f'http://127.0.0.1:{self.http.server_port}'
        return self

    def get(self, path, headers=None):
        request_headers = headers or {}
        from urllib.request import Request
        request = Request(self.base + path, headers=request_headers)
        try:
            with self.client.open(request, timeout=5) as reply:
                return reply.status, dict(reply.headers), reply.read()
        except HTTPError as error:
            with error:
                return error.code, dict(error.headers), error.read()

    def __exit__(self, *exc):
        self.http.shutdown()
        self.thread.join()
        self.http.server_close()
        return False


class FreezeEditTests(unittest.TestCase):
    def test_film_order_breaks_and_offsets(self):
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        payloads = []
        for index, size in enumerate((31, 43, 47, 53)):
            payload = vtt(size)
            payloads.append(payload)
            feed.publish(payload, discontinuity=(index == 2))
        edit = feed.freeze_edit('cut-a', [(0, 2), (3, 4), (1, 2)])
        self.assertEqual(edit['source_sequences'], [0, 1, 3, 1])
        manifest = edit['manifest']
        self.assertEqual(set(manifest), {'clip_id', 'duration', 'first',
                                         'discontinuity_sequence', 'segments'})
        self.assertEqual((manifest['clip_id'], manifest['duration'],
                          manifest['first'], manifest['discontinuity_sequence']),
                         ('cut-a', 2, 0, 0))
        self.assertEqual([s['sequence'] for s in manifest['segments']],
                         [0, 1, 2, 3])
        self.assertEqual([s['length'] for s in manifest['segments']],
                         [31, 43, 53, 43])
        self.assertEqual([s['discontinuity'] for s in manifest['segments']],
                         [False, False, True, True])
        self.assertEqual(manifest['segments'][0]['sha256'],
                         hashlib.sha256(payloads[0]).hexdigest())
        self.assertEqual(manifest['segments'][3]['sha256'],
                         hashlib.sha256(payloads[1]).hexdigest())
        self.assertEqual(json.loads(json.dumps(edit)), edit)

    def test_freeze_edit_survives_expiry_and_uses_grace(self):
        feed = Feed(window=2, grace=2, duration=2, byte_limit=1000)
        for index, size in enumerate((31, 43, 47, 53)):
            feed.publish(vtt(size), discontinuity=(index == 2))
        # Sequence 0 is in grace (not listed) but still retained.
        edit = feed.freeze_edit('cut-a', [(0, 2), (3, 4), (1, 2)])
        for fill in b'efgh':
            feed.publish(vtt(20), discontinuity=False)
        self.assertIsNone(feed.segment(0))
        self.assertEqual(edit['source_sequences'], [0, 1, 3, 1])

    def test_freeze_edit_marks_breaks_per_position_not_per_history(self):
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        feed.publish(vtt(20), discontinuity=True)   # seq 0: historical break
        feed.publish(vtt(20))                       # seq 1
        feed.publish(vtt(20))                       # seq 2
        feed.publish(vtt(20))                       # seq 3
        # Selecting 0 never carries the historical break into the film.
        edit = feed.freeze_edit('cut-a', [(1, 4), (3, 4)])
        self.assertEqual(edit['source_sequences'], [1, 2, 3, 3])
        # [3, 3] is a repeated non-continuation (3 != 3 + 1), so the second
        # copy is marked; [1, 3] inside the first span marks its own splice.
        self.assertEqual([s['discontinuity'] for s in edit['manifest']['segments']],
                         [False, False, False, True])
        # A single jump in the middle marks only that position.
        edit = feed.freeze_edit('cut-b', [(0, 2), (3, 4)])
        self.assertEqual(edit['source_sequences'], [0, 1, 3])
        self.assertEqual([s['discontinuity'] for s in edit['manifest']['segments']],
                         [True, False, True])
        # Selecting only the break marker keeps its carried flag.
        edit = feed.freeze_edit('cut-c', [(0, 1)])
        self.assertEqual(edit['manifest']['segments'][0]['discontinuity'], True)

    def test_freeze_edit_rejects_invalid_ranges(self):
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 1)])       # nothing published
        feed.publish(vtt(31))
        for clip_id in ('', 'A', 'cut_a', 'a' * 33):
            with self.assertRaises(ValueError):
                feed.freeze_edit(clip_id, [(0, 1)])
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [])
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 1)] * 129)
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 0)])       # empty span
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 1), (1, 2)] * 65)  # > 128 positions
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 1, 2)])
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(True, 1)])
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 2)])       # beyond retention
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(5, 6)])       # before retention
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 129)])     # span too wide
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(10 ** 20, 10 ** 20)])
        # Duplicate positions are each charged to the byte view.
        feed = Feed(window=1, grace=0, duration=2, byte_limit=1000)
        feed.publish(vtt(31))
        with self.assertRaises(ValueError):
            feed.freeze_edit('cut-a', [(0, 1)] * 129)


class ExportRoundOneTests(unittest.TestCase):
    def _feed(self):
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        payloads = []
        for index, size in enumerate((31, 43, 47, 53)):
            payload = vtt(size)
            payloads.append(payload)
            feed.publish(payload, discontinuity=(index == 2))
        return feed, payloads

    def test_round_one_repairs_from_backup_and_reports_target_failure(self):
        feed, payloads = self._feed()
        edit = json.loads(json.dumps(feed.freeze_edit(
            'cut-a', [(0, 2), (3, 4), (1, 2)])))
        for fill in b'efgh':
            feed.publish(vtt(20))        # push sequence 0 out of retention
        self.assertIsNone(feed.segment(0))

        wrong = bytearray(payloads[1])
        wrong[-1] = ord('Y')
        store = _Store({
            ('primary', 0): payloads[0],
            ('primary', 1): bytes(wrong),
            ('backup', 1): payloads[1],
            ('primary', 3): payloads[3],
        })
        replicas = {0: [('primary', 0)],
                    1: [('primary', 1), ('backup', 1)],
                    3: [('primary', 3)]}
        # Film offsets: 0, 31, 74, 127.  Fail the last position after a
        # controllable partial write.
        target = MemoryTarget(partial_write=127)
        result = export_edit(edit, replicas, store.open_segment,
                             target.read_at, target.write_at)
        self.assertEqual(result['verified'], [0, 1, 2])
        self.assertEqual(result['target_unavailable'], [3])
        self.assertEqual(result['source_unavailable'][:0], [])
        self.assertEqual(result['source_unavailable'], [])
        self.assertFalse(result['ready'])
        self.assertEqual(store.opens, [('primary', 0), ('primary', 1),
                                       ('backup', 1), ('primary', 3)])
        # The first three positions are exactly the expected bytes.
        body = target.body()
        self.assertEqual(body[0:31], payloads[0])
        self.assertEqual(body[31:74], payloads[1])
        self.assertEqual(body[74:127], payloads[3])

    def test_invalid_arguments_fail_before_open_or_target(self):
        feed, payloads = self._feed()
        edit = feed.freeze_edit('cut-a', [(0, 2), (3, 4), (1, 2)])
        store = _Store({})
        target = MemoryTarget()
        cases = []
        bad_edit = dict(edit, manifest=dict(edit['manifest'], first=3))
        cases.append((bad_edit, {0: [('r', 0)], 1: [('r', 1)], 3: [('r', 3)]}))
        cases.append((edit, {0: [('r', 0)], 1: [('r', 1)]}))          # missing 3
        cases.append((edit, {0: [('r', 0)], 1: [('r', 1)],
                              3: [('r', 3)], 4: [('r', 4)]}))          # extra
        cases.append((edit, {0: [('r', 0)], 1: [], 3: [('r', 3)]}))
        cases.append((edit, {0: [('r', 0)], 1: [('r', 1), ('r', 2),
                                                ('r', 3)], 3: [('r', 3)]}))
        cases.append((edit, {0: [('r', 0)], 1: [('r', 1), ('r', 1)],
                              3: [('r', 3)]}))
        for candidate, replicas in cases:
            with self.assertRaises(ValueError):
                export_edit(candidate, replicas, store.open_segment,
                            target.read_at, target.write_at)
        self.assertEqual(store.opens, [])
        self.assertEqual(target.reads, 0)

        # A jump that is not marked is rejected at directory validation.
        broken = json.loads(json.dumps(edit))
        broken['manifest']['segments'][2]['discontinuity'] = False
        with self.assertRaises(ValueError):
            export_edit(broken, {0: [('r', 0)], 1: [('r', 1)],
                                 3: [('r', 3)]}, store.open_segment,
                        target.read_at, target.write_at)
        self.assertEqual(store.opens, [])
        self.assertEqual(target.reads, 0)

        # Conflicting bytes for one live sequence are rejected.
        conflict = json.loads(json.dumps(edit))
        conflict['manifest']['segments'][3]['length'] += 1
        with self.assertRaises(ValueError):
            export_edit(conflict, {0: [('r', 0)], 1: [('r', 1)],
                                   3: [('r', 3)]}, store.open_segment,
                        target.read_at, target.write_at)
        # A different digest for the same live sequence is rejected too.
        conflict = json.loads(json.dumps(edit))
        conflict['manifest']['segments'][3]['sha256'] = 'a' * 64
        with self.assertRaises(ValueError):
            export_edit(conflict, {0: [('r', 0)], 1: [('r', 1)],
                                   3: [('r', 3)]}, store.open_segment,
                        target.read_at, target.write_at)

    def test_trailing_bytes_on_an_opened_replica_are_rejected(self):
        feed, payloads = self._feed()
        edit = feed.freeze_edit('cut-a', [(0, 2), (3, 4), (1, 2)])
        prefix = {0: [('primary', 0)], 1: [('primary', 1)],
                  3: [('primary', 3)]}

        class LongReader:
            def __init__(self, data):
                self._data = data
                self._position = 0

            def read(self, count):
                chunk = self._data[self._position:self._position + count]
                self._position += len(chunk)
                return chunk

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        def open_segment(name, local):
            return LongReader(payloads[local] + b'extra')

        target = MemoryTarget()
        result = export_edit(edit, prefix, open_segment,
                             target.read_at, target.write_at)
        self.assertEqual(result['verified'], [])
        self.assertEqual(result['source_unavailable'], [0, 1, 2, 3])
        self.assertEqual(result['target_unavailable'], [])
        self.assertFalse(result['ready'])
        self.assertEqual(target.writes, [])

    def test_replica_open_failure_falls_through_and_is_reported(self):
        feed, payloads = self._feed()
        edit = feed.freeze_edit('cut-a', [(0, 2), (3, 4), (1, 2)])
        replicas = {0: [('primary', 0)], 1: [('primary', 1), ('backup', 1)],
                    3: [('primary', 3)]}

        def open_segment(name, local):
            raise OSError('replica unreachable')

        target = MemoryTarget()
        result = export_edit(edit, replicas, open_segment,
                             target.read_at, target.write_at)
        self.assertEqual(result['verified'], [])
        self.assertEqual(result['source_unavailable'], [0, 1, 2, 3])
        self.assertFalse(result['ready'])
        self.assertEqual(target.writes, [])


class ExportResumeTests(unittest.TestCase):
    def _feed(self):
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        payloads = []
        for index, size in enumerate((31, 43, 47, 53)):
            payload = vtt(size)
            payloads.append(payload)
            feed.publish(payload, discontinuity=(index == 2))
        return feed, payloads

    def test_reopen_target_completes_from_verified_same_source(self):
        feed, payloads = self._feed()
        edit = json.loads(json.dumps(feed.freeze_edit(
            'cut-a', [(0, 2), (3, 4), (1, 2)])))
        replicas = {0: [('primary', 0)], 1: [('primary', 1)],
                    3: [('primary', 3)]}
        # Round one: position 1 (source 1) is written; position 3 (also
        # source 1) is refused by the target.  A later landing write proves
        # the target survived the refusal.
        target = MemoryTarget(failing_write=127)
        store = _Store({('primary', index): payload for index, payload
                        in enumerate(payloads)})
        first = export_edit(edit, replicas, store.open_segment,
                            target.read_at, target.write_at)
        self.assertEqual(first['verified'], [0, 1, 2])
        self.assertEqual(first['target_unavailable'], [3])
        self.assertFalse(first['ready'])
        self.assertEqual(len(target.body()), 127)   # refused position left empty

        # Round two: the archive is unreachable.  Position 1 is verified in
        # the target, so position 3 is filled from it without any open.
        offline = _Store({})
        reopened = target.reopen()  # same persistent bytes, no failures
        second = export_edit(edit, replicas, offline.open_segment,
                             reopened.read_at, reopened.write_at)
        self.assertEqual(second['verified'], [0, 1, 2, 3])
        self.assertEqual(second['source_unavailable'], [])
        self.assertEqual(second['target_unavailable'], [])
        self.assertTrue(second['ready'])
        self.assertEqual(offline.opens, [])
        self.assertEqual(reopened.body()[127:], payloads[1])
        # Already-verified positions were not rewritten.
        self.assertEqual(reopened.writes, [(127, 43)])

    def test_donor_later_in_the_film_repairs_an_earlier_position(self):
        feed, payloads = self._feed()
        edit = json.loads(json.dumps(feed.freeze_edit(
            'cut-a', [(0, 2), (3, 4), (1, 2)])))
        replicas = {0: [('primary', 0)], 1: [('primary', 1)],
                    3: [('primary', 3)]}
        store = _Store({('primary', index): payload for index, payload
                        in enumerate(payloads)})
        # Position 1 (offset 31, source 1) is refused; position 3 (offset
        # 127, also source 1) is written and verified first.
        target = MemoryTarget(failing_write=31)
        first = export_edit(edit, replicas, store.open_segment,
                            target.read_at, target.write_at)
        self.assertEqual(first['verified'], [0, 2, 3])
        self.assertEqual(first['target_unavailable'], [1])
        self.assertFalse(first['ready'])
        self.assertEqual(len(target.body()), 170)

        # Offline resume: the later verified copy repairs position 1 without
        # opening any archive.
        offline = _Store({})
        reopened = target.reopen()
        second = export_edit(edit, replicas, offline.open_segment,
                             reopened.read_at, reopened.write_at)
        self.assertEqual(second['verified'], [0, 1, 2, 3])
        self.assertTrue(second['ready'])
        self.assertEqual(offline.opens, [])
        self.assertEqual(reopened.body()[31:74], payloads[1])

    def test_both_copies_corrupt_leaves_source_unavailable(self):
        feed, payloads = self._feed()
        edit = json.loads(json.dumps(feed.freeze_edit(
            'cut-a', [(0, 2), (3, 4), (1, 2)])))
        replicas = {0: [('primary', 0)], 1: [('primary', 1), ('backup', 1)],
                    3: [('primary', 3)]}
        # Start from the failed target of the previous scenario: position 0
        # and 2 correct, positions 1 and 3 not yet written.
        target = MemoryTarget(partial_write=127)
        store = _Store({
            ('primary', 0): payloads[0],
            ('primary', 1): payloads[1],
            ('backup', 1): payloads[1],
            ('primary', 3): payloads[3],
        })
        first = export_edit(edit, replicas, store.open_segment,
                            target.read_at, target.write_at)
        self.assertEqual(first['verified'], [0, 1, 2])
        self.assertEqual(first['target_unavailable'], [3])
        self.assertFalse(first['ready'])

        # The last byte of position 1 (source 1) is now corrupt as well, and
        # both replicas return equal-length wrong bodies.
        target.corrupt(31 + len(payloads[1]) - 1, ord('Z'))
        wrong = bytearray(payloads[1])
        wrong[-1] = ord('W')
        broken = _Store({('primary', 0): payloads[0],
                         ('primary', 1): bytes(wrong),
                         ('backup', 1): bytes(wrong),
                         ('primary', 3): payloads[3]})
        second = export_edit(edit, replicas, broken.open_segment,
                             target.read_at, target.write_at)
        self.assertEqual(second['verified'], [0, 2])
        self.assertEqual(second['source_unavailable'], [1, 3])
        self.assertEqual(second['target_unavailable'], [])
        self.assertFalse(second['ready'])
        # Only source 1 is needed: 0 and 2 are already verified in the target.
        self.assertEqual(broken.opens, [('primary', 1), ('backup', 1)])
        # Positions 0 and 2 kept their original bytes and were not rewritten.
        body = target.body()
        self.assertEqual(body[0:31], payloads[0])
        self.assertEqual(body[74:127], payloads[3])

    def test_full_round_trip_serves_vod_and_cross_edit_range(self):
        feed, payloads = self._feed()
        edit = json.loads(json.dumps(feed.freeze_edit(
            'cut-a', [(0, 2), (3, 4), (1, 2)])))
        replicas = {0: [('primary', 0)], 1: [('primary', 1)],
                    3: [('primary', 3)]}
        store = _Store({('primary', index): payload for index, payload
                        in enumerate(payloads)})
        target = MemoryTarget()
        result = export_edit(edit, replicas, store.open_segment,
                             target.read_at, target.write_at)
        self.assertTrue(result['ready'])
        self.assertEqual(result['verified'], [0, 1, 2, 3])
        self.assertEqual(target.body(), payloads[0] + payloads[1]
                         + payloads[3] + payloads[1])

        # Publish the exported film through the unchanged clip handler.  The
        # handler addresses one bundle by byte range, so the exported target
        # bytes themselves stand in as the archived replica body.
        exported = target.body()
        film_payloads = [payloads[0], payloads[1], payloads[3], payloads[1]]
        vod_store = _Store({('primary', index): payload
                            for index, payload in enumerate(film_payloads)})
        film_manifest = json.loads(json.dumps(edit['manifest']))
        one_replica = {index: [('primary', index)]
                       for index in range(len(film_payloads))}
        self.assertEqual(exported, payloads[0] + payloads[1]
                         + payloads[3] + payloads[1])
        with ClipVod(film_manifest, one_replica, vod_store) as vod:
            status, headers, playlist = vod.get('/clips/cut-a/index.m3u8')
            self.assertEqual(status, 200)
            lines = playlist.splitlines()
            self.assertIn(b'#EXT-X-DISCONTINUITY', lines)
            self.assertIn(b'#EXT-X-BYTERANGE:43@31', lines)
            self.assertIn(b'#EXT-X-BYTERANGE:53@74', lines)
            self.assertIn(b'#EXT-X-BYTERANGE:43@127', lines)
            # A 206 spanning the film splice between position 1 and 2.
            status, headers, body = vod.get(
                '/clips/cut-a/bundle.vtt', {'Range': 'bytes=70-77'})
            self.assertEqual(status, 206)
            self.assertEqual(headers['Content-Range'], 'bytes 70-77/170')
            self.assertEqual(body, payloads[1][39:43] + payloads[3][:4])
            # The 206 verified both film positions it touched.
            self.assertEqual(vod_store.opens, [('primary', 1),
                                               ('primary', 2)])


class ExportHeapTests(unittest.TestCase):
    def test_duplicate_large_source_opens_once_with_bounded_heap(self):
        size = 1024 * 1024
        feed = Feed(window=8, grace=4, duration=2, byte_limit=9 * size + 1000)
        payload = bytes_vtt(b'a', size)
        feed.publish(payload)
        edit = json.loads(json.dumps(feed.freeze_edit('big', [(0, 1)] * 8)))
        self.assertEqual(edit['source_sequences'], [0] * 8)
        self.assertEqual(len(edit['manifest']['segments']), 8)

        store = _Store({('primary', 0): payload}, short_reads=True)
        import tempfile
        directory = tempfile.mkdtemp(prefix='export-heap-')
        path = os.path.join(directory, 'target.bin')
        try:
            target = DiskTarget(path, chunk=32768)
            tracemalloc.start()
            try:
                result = export_edit(edit, {0: [('primary', 0)]},
                                     store.open_segment,
                                     target.read_at, target.write_at)
                current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertTrue(result['ready'])
            self.assertEqual(result['verified'], list(range(8)))
            self.assertEqual(store.opens, [('primary', 0)])
            self.assertLess(peak, 768 * 1024)
            with open(path, 'rb') as handle:
                digest = hashlib.sha256(handle.read()).hexdigest()
            expected = hashlib.sha256(payload * 8).hexdigest()
            self.assertEqual(digest, expected)
            # The export left no private spool next to its temporary space.
            self.assertEqual(sorted(os.listdir(directory)), ['target.bin'])
        finally:
            shutil.rmtree(directory, ignore_errors=True)
        self.assertFalse(os.path.exists(path))


if __name__ == '__main__':
    unittest.main()
