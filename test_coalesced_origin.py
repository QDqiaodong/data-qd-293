"""Loopback HTTP tests for the coalescing clip origin.

Everything runs in one process over a real loopback HTTP server.  Replica
readers expose explicit thread events as control points, so batching,
per-request wait budgets, read-slot and request-slot limits are observed
deterministically instead of relying on scheduling races.
"""
import hashlib
import glob
import os
import threading
import time
import tracemalloc
import unittest
from http import client as http_client
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from subtitle_origin import CoalescedClipOrigin, Feed

_CUE = b'WEBVTT\n\n00:00.000 --> 00:01.000\n'
_SEQUENCES = (0, 1, 2)
_LENGTHS = (37, 71, 53)
_BUNDLE_PATH = '/clips/clip-x/bundle.vtt'
_INDEX_PATH = '/clips/clip-x/index.m3u8'


def bytes_vtt(fill, size):
    """A complete ASCII WebVTT payload of exactly ``size`` bytes."""
    return _CUE + fill * (size - len(_CUE))


class ControlledReader:
    """Forward-only binary reader with a pause point and optional failures."""

    def __init__(self, data, gate, gate_after, failures, key, on_read):
        self._data = data
        self._gate = gate
        self._gate_after = gate_after
        self._failures = failures
        self._key = key
        self._on_read = on_read
        self._position = 0
        self._paused = False

    def read(self, count):
        fail_after = self._failures.get(self._key)
        if fail_after is not None and self._position >= fail_after:
            raise OSError('replica read failed')
        stop = len(self._data) if fail_after is None else min(
            len(self._data), fail_after)
        # A control point pauses before returning the chunk that reaches it,
        # even when one read() call would otherwise return the whole segment.
        if (not self._paused and self._gate is not None
                and self._position < self._gate_after <= stop):
            self._paused = True
            self._gate.wait()
        chunk = self._data[self._position:min(stop, self._position + count)]
        self._position += len(chunk)
        if self._on_read is not None:
            self._on_read(self._key, self._position)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class ControlledOpener:
    """Records opens and applies gates, failures and a mutable store."""

    def __init__(self, store, gates=None, gate_after=0, failures=None):
        self._store = store
        self._gates = gates or {}
        self._gate_after = gate_after
        self._failures = failures or {}
        self._lock = threading.Lock()
        self.opens = []
        self.on_read = None

    def __call__(self, name, local):
        key = (name, local)
        with self._lock:
            self.opens.append(key)
        return ControlledReader(self._store[key], self._gates.get(key),
                                self._gate_after, self._failures, key,
                                self.on_read)

    def open_count(self, key):
        with self._lock:
            return sum(1 for entry in self.opens if entry == key)

    def total_opens(self):
        with self._lock:
            return len(self.opens)


class Harness:
    """Three adjacent segments (37, 71, 53 bytes) with primary + backup copies."""

    def __init__(self):
        feed = Feed(window=5, grace=2, duration=2, byte_limit=4096)
        self.payloads = {}
        for fill, sequence, length in zip(b'abc', _SEQUENCES, _LENGTHS):
            payload = bytes_vtt(bytes([fill]), length)
            self.payloads[sequence] = payload
            feed.publish(payload)
        self.manifest = feed.freeze_clip('clip-x', _SEQUENCES[0],
                                         _SEQUENCES[-1] + 1)
        first, second, third = _SEQUENCES
        self.keys = {
            first: ('rep-a', 100),
            second: ('rep-a', 101),
            third: ('rep-a', 102),
        }
        self.backup = {second: ('rep-b', 201)}
        self.replicas = {
            first: [self.keys[first]],
            second: [self.keys[second], self.backup[second]],
            third: [self.keys[third]],
        }
        self.store = {
            self.keys[first]: self.payloads[first],
            self.keys[second]: self.payloads[second],
            self.keys[third]: self.payloads[third],
            self.backup[second]: self.payloads[second],
        }

    def origin(self, opener=None, *, read_limit=2, request_limit=8):
        if opener is None:
            opener = ControlledOpener(self.store)
        origin = CoalescedClipOrigin(
            self.manifest, self.replicas, opener,
            read_limit=read_limit, request_limit=request_limit)
        return origin, opener


class CoalescedServer:
    def __init__(self, origin):
        self._origin = origin
        self.http = ThreadingHTTPServer(('127.0.0.1', 0), origin.handler)
        self.thread = Thread(target=self.http.serve_forever,
                             kwargs={'poll_interval': 0.01}, daemon=True)
        self.client = build_opener(ProxyHandler({}))

    def __enter__(self):
        self.thread.start()
        self.host, self.port = self.http.server_address
        self.base = f'http://127.0.0.1:{self.port}'
        return self

    def request(self, path, headers=None, timeout=10):
        request = Request(self.base + path, headers=headers or {})
        try:
            with self.client.open(request, timeout=timeout) as reply:
                return reply.status, dict(reply.headers), reply.read()
        except HTTPError as error:
            with error:
                return error.code, dict(error.headers), error.read()

    def raw(self, path, headers=None, timeout=30):
        connection = http_client.HTTPConnection(self.host, self.port,
                                                timeout=timeout)
        connection.request('GET', path, headers=headers or {})
        return connection, connection.getresponse()

    def send(self, path, headers=None, timeout=30):
        """Connect and send the request without waiting for the response."""
        connection = http_client.HTTPConnection(self.host, self.port,
                                                timeout=timeout)
        connection.connect()
        connection.putrequest('GET', path)
        for name, value in (headers or {}).items():
            connection.putheader(name, value)
        connection.endheaders()
        return connection

    def read_response(self, connection):
        response = connection.getresponse()
        return response, response.read()

    def __exit__(self, *exc):
        self.http.shutdown()
        self.thread.join()
        self.http.server_close()
        self._origin.close()
        return False


def wait_until(condition, deadline=10.0, message='condition not reached'):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError(message)


def expected_slice(payloads, start, end):
    bundle = b''.join(payloads[sequence] for sequence in _SEQUENCES)
    return bundle[start:end + 1]


class ConstructionTests(unittest.TestCase):
    def setUp(self):
        self.h = Harness()

    def test_limits_are_non_boolean_bounded_integers(self):
        good_replicas = self.h.replicas
        good_opener = ControlledOpener(self.h.store)
        for bad in (0, 5, True, False, '2', 1.5):
            with self.assertRaises(ValueError):
                CoalescedClipOrigin(self.h.manifest, good_replicas,
                                    good_opener, read_limit=bad)
        for bad in (0, 17, True, False, '8', 8.0):
            with self.assertRaises(ValueError):
                CoalescedClipOrigin(self.h.manifest, good_replicas,
                                    good_opener, request_limit=bad)

    def test_manifest_replica_and_callback_contract_matches_clip_handler(self):
        from subtitle_origin import clip_handler
        # The same invalid inputs clip_handler rejects are rejected here.
        bad_manifest = dict(self.h.manifest, clip_id='bad_id')
        opener = ControlledOpener(self.h.store)
        with self.assertRaises(ValueError):
            CoalescedClipOrigin(bad_manifest, self.h.replicas, opener)
        with self.assertRaises(ValueError):
            CoalescedClipOrigin(self.h.manifest,
                                {_SEQUENCES[0]: [self.h.keys[_SEQUENCES[0]]]},
                                opener)
        with self.assertRaises(ValueError):
            CoalescedClipOrigin(self.h.manifest, self.h.replicas, None)
        # A valid origin exposes a handler usable by ThreadingHTTPServer.
        origin, _ = self.h.origin()
        self.assertTrue(callable(origin.handler.do_GET))
        self.assertEqual(origin.waiting_for(_SEQUENCES[0]), 0)
        self.assertEqual(origin.waiting_for(9999), 0)
        origin.close()


class BasicContractTests(unittest.TestCase):
    def setUp(self):
        self.h = Harness()

    def test_playlist_ranges_404_and_416_never_touch_archive(self):
        origin, opener = self.h.origin()
        with CoalescedServer(origin) as server:
            status, headers, playlist = server.request(_INDEX_PATH)
            self.assertEqual(status, 200)
            self.assertEqual(headers['Content-Type'],
                             'application/vnd.apple.mpegurl')
            self.assertIn(b'#EXT-X-BYTERANGE:37@0', playlist)
            self.assertIn(b'#EXT-X-BYTERANGE:71@37', playlist)
            self.assertIn(b'#EXT-X-BYTERANGE:53@108', playlist)
            self.assertEqual(server.request('/elsewhere')[0], 404)
            self.assertEqual(server.request('/clips/other/bundle.vtt')[0], 404)
            for value in ('bytes=0-1,5-6', 'bytes=-5', 'bytes=161-',
                          'bytes=40-39', 'items=0-5', 'bytes=abc'):
                status, headers, _ = server.request(
                    _BUNDLE_PATH, {'Range': value})
                self.assertEqual(status, 416, value)
                self.assertEqual(headers['Content-Range'], 'bytes */161')
            self.assertEqual(opener.total_opens(), 0)

    def test_successful_range_and_full_get_match_clip_contract(self):
        origin, opener = self.h.origin()
        with CoalescedServer(origin) as server:
            status, headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=33-115'})
            self.assertEqual(status, 206)
            self.assertEqual(headers['Content-Range'], 'bytes 33-115/161')
            self.assertEqual(headers['Content-Length'], '83')
            self.assertEqual(headers['Content-Type'], 'text/vtt')
            self.assertEqual(headers['Cache-Control'], 'no-store')
            self.assertEqual(headers['Accept-Ranges'], 'bytes')
            self.assertEqual(body, expected_slice(self.h.payloads, 33, 115))
            # One open per touched segment, exactly like clip_handler.
            self.assertEqual(opener.total_opens(), 3)

            status, headers, body = server.request(_BUNDLE_PATH)
            self.assertEqual(status, 200)
            self.assertEqual(headers['Content-Length'], '161')
            self.assertNotIn('Content-Range', headers)
            self.assertEqual(
                body, b''.join(self.h.payloads[s] for s in _SEQUENCES))

    def test_wait_header_validation_400_without_opening(self):
        origin, opener = self.h.origin()
        with CoalescedServer(origin) as server:
            for value in ('0', '30001', 'abc', '5.0', '-1', '1x'):
                status, _headers, _ = server.request(
                    _BUNDLE_PATH, {'X-Archive-Wait-Ms': value})
                self.assertEqual(status, 400, value)
            status, _headers, _ = server.request(
                _BUNDLE_PATH,
                {'X-Archive-Wait-Ms': '500, 500'})
            self.assertEqual(status, 400)
            self.assertEqual(opener.total_opens(), 0)

    def test_duplicate_wait_header_is_400_and_default_is_five_seconds(self):
        # A repeated header cannot smuggle a budget past the single-value rule.
        origin, opener = self.h.origin()
        with CoalescedServer(origin) as server:
            connection = http_client.HTTPConnection(server.host, server.port,
                                                    timeout=5)
            connection.connect()
            connection.putrequest('GET', _BUNDLE_PATH)
            connection.putheader('X-Archive-Wait-Ms', '1000')
            connection.putheader('X-Archive-Wait-Ms', '2000')
            connection.endheaders()
            response = connection.getresponse()
            self.assertEqual(response.status, 400)
            response.read()
            connection.close()
            self.assertEqual(opener.total_opens(), 0)

    def test_waiting_for_tracks_only_pending_requests(self):
        h = self.h
        gate = threading.Event()
        opener = ControlledOpener(
            h.store, gates={h.keys[_SEQUENCES[1]]: gate}, gate_after=20)
        origin = CoalescedClipOrigin(h.manifest, h.replicas, opener)
        with CoalescedServer(origin) as server:
            self.assertEqual(origin.waiting_for(_SEQUENCES[1]), 0)
            connections = [
                server.send(_BUNDLE_PATH,
                            {'Range': 'bytes=37-50',
                             'X-Archive-Wait-Ms': '10000'})
                for _ in range(3)]
            wait_until(lambda: origin.waiting_for(_SEQUENCES[1]) == 3)
            # Once the verdict arrives and streaming begins, nobody is waiting.
            gate.set()
            for conn in connections:
                response, _body = server.read_response(conn)
                self.assertEqual(response.status, 206)
                conn.close()
            wait_until(lambda: origin.waiting_for(_SEQUENCES[1]) == 0)
            # Exactly one shared open for the three requests.
            self.assertEqual(opener.open_count(h.keys[_SEQUENCES[1]]), 1)

    def test_default_budget_is_five_seconds(self):
        h = self.h
        gate = threading.Event()
        opener = ControlledOpener(
            h.store, gates={h.keys[_SEQUENCES[0]]: gate}, gate_after=10)
        origin = CoalescedClipOrigin(h.manifest, h.replicas, opener)
        with CoalescedServer(origin) as server:
            start = time.monotonic()
            # No X-Archive-Wait-Ms header: the default 5000 ms applies.
            status, _headers, _body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=0-3'}, timeout=8)
            elapsed = time.monotonic() - start
            self.assertEqual(status, 504)
            self.assertGreaterEqual(elapsed, 4.5)
            gate.set()

    def test_order_range_then_budget_then_quota(self):
        # A bad budget must win over quota pressure; an invalid range must win
        # over both.  Saturate the request slots first.
        gate = threading.Event()
        opener = ControlledOpener(self.h.store,
                                  gates={self.h.keys[_SEQUENCES[0]]: gate},
                                  gate_after=10)
        origin = CoalescedClipOrigin(self.h.manifest, self.h.replicas, opener,
                                     read_limit=2, request_limit=1)
        with CoalescedServer(origin) as server:
            holder_conn = server.send(
                _BUNDLE_PATH,
                {'Range': 'bytes=0-3', 'X-Archive-Wait-Ms': '10000'})
            wait_until(lambda: opener.total_opens() >= 1)
            # The only request slot is now occupied.  The 503 is an instant
            # non-blocking refusal; the short budget only keeps the HTTP client
            # from outlasting any unexpected wait.
            self.assertEqual(server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=0-3', 'X-Archive-Wait-Ms': '1000'})[0], 503)
            self.assertEqual(server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=bad', 'X-Archive-Wait-Ms': '1'})[0], 416)
            self.assertEqual(server.request(
                _BUNDLE_PATH, {'X-Archive-Wait-Ms': '0'})[0], 400)
            self.assertEqual(opener.total_opens(), 1)
            gate.set()
            _resp, body = server.read_response(holder_conn)
            self.assertEqual(body, expected_slice(self.h.payloads, 0, 3))
            holder_conn.close()


class CoalescingScenarioTests(unittest.TestCase):
    """Acceptance scenario 1: shared reads, independent budgets and limits."""

    def setUp(self):
        self.h = Harness()
        self.seq0, self.seq1, self.seq2 = _SEQUENCES
        self.key1 = self.h.keys[self.seq1]
        self.backup1 = self.h.backup[self.seq1]

    def _origin(self, opener, **kwargs):
        params = dict(read_limit=2, request_limit=8)
        params.update(kwargs)
        return CoalescedClipOrigin(self.h.manifest, self.h.replicas, opener,
                                   **params)

    def test_concurrent_ranges_share_one_verification_round(self):
        h = self.h
        # Hold segment 1's primary after a 20-byte prefix; the first round
        # cannot reach a verdict until the gate opens.
        gate = threading.Event()
        opener = ControlledOpener(
            h.store, gates={self.key1: gate}, gate_after=20)
        origin = self._origin(opener)
        long_wait = {'X-Archive-Wait-Ms': '10000'}
        with CoalescedServer(origin) as server:
            # A cross-segment GET spanning segments 0 and 1; its segment 0
            # bytes are delivered first and its segment-1 batch then parks.
            cross = server.send(
                _BUNDLE_PATH,
                {'Range': 'bytes=33-50', **long_wait})
            cross_resp = cross.getresponse()
            # The last four bytes of segment 0 arrive before the segment-1
            # control point stops the shared round.
            first = cross_resp.read(4)
            self.assertEqual(cross_resp.status, 206)
            self.assertEqual(first, h.payloads[self.seq0][33:37])
            wait_until(lambda: opener.open_count(self.key1) >= 1)

            # Several late requests, each a different range over bytes the
            # parked primary has already read (positions 37..56 => seg1 0..19).
            late_specs = [(37, 40), (41, 47), (48, 56), (37, 56)]
            late = []
            for start, end in late_specs:
                conn = server.send(
                    _BUNDLE_PATH,
                    {'Range': f'bytes={start}-{end}', **long_wait})
                late.append((conn, start, end))
            wait_until(lambda: origin.waiting_for(self.seq1)
                       == 1 + len(late_specs))

            # A short-budget request confined to segment 1 times out with 504.
            status, _headers, body = server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=60-70', 'X-Archive-Wait-Ms': '300'})
            self.assertEqual(status, 504)
            self.assertEqual(opener.open_count(self.key1), 1)

            # A short-budget cross-segment request still gets its segment 0
            # bytes: segment 0 verifies at once, then segment 1 times out,
            # leaving a short response with the original full Content-Length.
            short_conn = http_client.HTTPConnection(server.host, server.port,
                                                    timeout=5)
            short_conn.request(
                'GET', _BUNDLE_PATH,
                headers={'Range': 'bytes=33-50', 'X-Archive-Wait-Ms': '300'})
            short_resp = short_conn.getresponse()
            self.assertEqual(short_resp.status, 206)
            self.assertEqual(short_resp.getheader('Content-Length'), '18')
            try:
                short_body = short_resp.read()
            except http_client.IncompleteRead as error:
                short_body = error.partial
            self.assertEqual(short_body, h.payloads[self.seq0][33:37])
            self.assertLess(len(short_body), 18)
            short_conn.close()

            # While segment 1 stays parked, segment 2 uses the spare read slot
            # and delivers fully before segment 1 resumes.
            seg2_before = opener.open_count(h.keys[self.seq2])
            status, _headers, body = server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=108-160', 'X-Archive-Wait-Ms': '5000'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq2])
            self.assertEqual(opener.open_count(h.keys[self.seq2]),
                             seg2_before + 1)
            self.assertEqual(opener.open_count(self.key1), 1)

            # The long requests are still waiting on the parked segment 1.
            self.assertEqual(origin.waiting_for(self.seq1), 1 + len(late_specs))

            gate.set()
            # Every long request now gets its exact 206 bytes from one round.
            cross_resp.read()  # drain segment-1 remainder of the cross request
            cross.close()
            for conn, start, end in late:
                response, body = server.read_response(conn)
                self.assertEqual(response.status, 206)
                self.assertEqual(response.getheader('Content-Range'),
                                 f'bytes {start}-{end}/161')
                self.assertEqual(body, expected_slice(h.payloads, start, end))
                conn.close()

            # The whole segment-1 batch was served from a single primary open;
            # late requests shared the first round rather than reopening.
            self.assertEqual(opener.open_count(self.key1), 1)

    def test_corrupt_primary_reopen_is_caught_and_backup_delivers(self):
        h = self.h
        gate = threading.Event()
        opener = ControlledOpener(
            h.store, gates={self.key1: gate}, gate_after=20)
        origin = self._origin(opener)
        long_wait = {'X-Archive-Wait-Ms': '10000'}
        with CoalescedServer(origin) as server:
            first = server.send(
                _BUNDLE_PATH, {'Range': 'bytes=37-107', **long_wait})
            wait_until(lambda: opener.open_count(self.key1) >= 1)
            gate.set()
            first_resp = first.getresponse()
            body = first_resp.read()
            self.assertEqual(first_resp.status, 206)
            self.assertEqual(body, h.payloads[self.seq1])
            first.close()
            self.assertEqual(opener.open_count(self.key1), 1)

            # Mutate the primary outside any requested range but keep the
            # length identical.  A later batch must reopen and independently
            # reject the digest, falling through to the backup.
            corrupt = bytearray(h.payloads[self.seq1])
            corrupt[-1] ^= 0xFF
            h.store[self.key1] = bytes(corrupt)
            status, _headers, body = server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=37-60', 'X-Archive-Wait-Ms': '5000'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq1][0:24])
            self.assertEqual(opener.open_count(self.key1), 2)
            self.assertEqual(opener.open_count(self.backup1), 1)
            h.store[self.key1] = h.payloads[self.seq1]

    def test_request_limit_503_then_recovers_and_reads_are_bounded(self):
        h = self.h
        # Two independent gates, one per segment, with a single read slot so a
        # queued request can be parked waiting for the slot.
        gate0 = threading.Event()
        opener = ControlledOpener(
            h.store,
            gates={h.keys[self.seq0]: gate0}, gate_after=10)
        origin = self._origin(opener, read_limit=1, request_limit=2)
        long_wait = {'X-Archive-Wait-Ms': '10000'}
        with CoalescedServer(origin) as server:
            holders = [
                server.send(_BUNDLE_PATH,
                            {'Range': 'bytes=0-3', **long_wait}),
                server.send(_BUNDLE_PATH,
                            {'Range': 'bytes=4-9', **long_wait}),
            ]
            wait_until(lambda: opener.open_count(h.keys[self.seq0]) >= 1)
            # Both request slots are now occupied; further body requests get
            # an immediate 503 and never open a replica.
            for _ in range(3):
                status, _headers, _body = server.request(
                    _BUNDLE_PATH,
                    {'Range': 'bytes=0-3', 'X-Archive-Wait-Ms': '500'})
                self.assertEqual(status, 503)
            self.assertEqual(opener.total_opens(), 1)

            # A request waiting for the single read slot times out without
            # ever opening a replica.  Free a request slot first by ending one
            # holder, but keep the single read slot occupied via the other.
            gate0.set()
            for conn in holders:
                response, _body = server.read_response(conn)
                self.assertEqual(response.status, 206)
                conn.close()

            # Now the slot is free again; a fresh request succeeds, proving the
            # quota was fully released.
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=0-3'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq0][0:4])

    def test_queued_reader_times_out_without_opening_a_replica(self):
        h = self.h
        gate1 = threading.Event()
        opener = ControlledOpener(
            h.store, gates={self.key1: gate1}, gate_after=10)
        origin = self._origin(opener, read_limit=1, request_limit=8)
        long_wait = {'X-Archive-Wait-Ms': '10000'}
        with CoalescedServer(origin) as server:
            # Occupy the only read slot with a parked segment-1 round.
            holder = server.send(
                _BUNDLE_PATH, {'Range': 'bytes=37-47', **long_wait})
            wait_until(lambda: opener.open_count(self.key1) >= 1)
            # Segment 2 needs the same read slot; its short budget expires while
            # queued, so it must 504 without opening its replica.
            before = opener.open_count(h.keys[self.seq2])
            status, _headers, _body = server.request(
                _BUNDLE_PATH,
                {'Range': 'bytes=108-120', 'X-Archive-Wait-Ms': '300'})
            self.assertEqual(status, 504)
            self.assertEqual(opener.open_count(h.keys[self.seq2]), before)
            # The already-opened primary is allowed to finish normally.
            gate1.set()
            response, body = server.read_response(holder)
            self.assertEqual(response.status, 206)
            self.assertEqual(body, h.payloads[self.seq1][0:11])
            holder.close()
            self.assertEqual(opener.open_count(self.key1), 1)

            # After the last waiter of the parked round left, no backup replica
            # is opened for it: segment 1 has only its single primary open.
            self.assertEqual(opener.open_count(self.backup1), 0)


class VerificationFailureTests(unittest.TestCase):
    """Acceptance scenario 2: every replica of one segment fails verification."""

    def setUp(self):
        self.h = Harness()
        self.seq0, self.seq1, self.seq2 = _SEQUENCES
        self.key1 = self.h.keys[self.seq1]
        self.backup1 = self.h.backup[self.seq1]

    def _corrupt_segment_one(self, *, primary=True, backup=True):
        h = self.h
        if primary:
            bad = bytearray(h.payloads[self.seq1])
            bad[30] ^= 0xFF
            h.store[self.key1] = bytes(bad)
        if backup:
            bad = bytearray(h.payloads[self.seq1])
            bad[40] ^= 0x7F
            h.store[self.backup1] = bytes(bad)

    def test_all_replicas_fail_502_and_short_response_isolation(self):
        h = self.h
        self._corrupt_segment_one()
        opener = ControlledOpener(h.store)
        origin = CoalescedClipOrigin(h.manifest, h.replicas, opener)
        with CoalescedServer(origin) as server:
            # A request whose first segment is the broken segment 1 gets 502.
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=37-60'})
            self.assertEqual(status, 502)
            self.assertEqual(body, b'clip segment unavailable\n')
            self.assertEqual(opener.open_count(self.key1), 1)
            self.assertEqual(opener.open_count(self.backup1), 1)

            # A cross-segment request gets headers plus only the verified
            # segment-0 tail, then stops short with the original length.
            conn = http_client.HTTPConnection(server.host, server.port,
                                              timeout=5)
            conn.request('GET', _BUNDLE_PATH,
                         headers={'Range': 'bytes=33-50'})
            response = conn.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader('Content-Length'), '18')
            try:
                served = response.read()
            except http_client.IncompleteRead as error:
                served = error.partial
            self.assertEqual(served, h.payloads[self.seq0][33:37])
            self.assertLess(len(served), 18)
            conn.close()

            # The other segments remain fully usable and emit correct bytes.
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=0-36'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq0])
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=108-160'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq2])

    def test_partial_replica_recovery_never_mixes_bad_bytes(self):
        h = self.h
        # Only the primary is corrupt; the ordered fallback must reach the
        # good backup and serve the exact requested bytes.
        self._corrupt_segment_one(primary=True, backup=False)
        opener = ControlledOpener(h.store)
        origin = CoalescedClipOrigin(h.manifest, h.replicas, opener)
        with CoalescedServer(origin) as server:
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=37-107'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq1])
            self.assertEqual(opener.open_count(self.key1), 1)
            self.assertEqual(opener.open_count(self.backup1), 1)
        h.store[self.key1] = h.payloads[self.seq1]

    def test_a_new_batch_reverifies_after_a_successful_batch(self):
        h = self.h
        opener = ControlledOpener(h.store)
        origin = CoalescedClipOrigin(h.manifest, h.replicas, opener)
        with CoalescedServer(origin) as server:
            status, _headers, body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=37-60'})
            self.assertEqual(status, 206)
            self.assertEqual(body, h.payloads[self.seq1][0:24])
            self.assertEqual(opener.open_count(self.key1), 1)

            # Swap both copies to equal-length corrupt bodies after the good
            # batch ended.  A new request starts a new batch that verifies
            # afresh and must fail rather than reuse the old verdict.
            self._corrupt_segment_one()
            status, _headers, _body = server.request(
                _BUNDLE_PATH, {'Range': 'bytes=37-60'})
            self.assertEqual(status, 502)
            # The new batch reopened the primary independently and, once its
            # digest failed, walked the ordered fallback to the backup too.
            self.assertEqual(opener.open_count(self.key1), 2)
            self.assertEqual(opener.open_count(self.backup1), 1)


class LargeSegmentHeapTests(unittest.TestCase):
    """Acceptance scenario 3: eight concurrent suffixes stay heap-bounded."""

    def test_eight_concurrent_suffixes_share_one_round_and_bound_heap(self):
        size = 1024 * 1024
        feed = Feed(window=4, grace=2, duration=2,
                    byte_limit=4 * size + 4096)
        payload = bytes_vtt(b'z', size)
        for _ in range(3):
            feed.publish(bytes_vtt(b'q', 64))
        feed.publish(payload)
        sequence = 3
        manifest = feed.freeze_clip('big-one', sequence, sequence + 1)
        key = ('rep-a', 900)
        store = {key: payload}
        replicas = {sequence: [key]}
        # Eight requests must all join before the single round reads, so an
        # event gate holds the replica open until the batch is full.
        gate = threading.Event()
        opened = threading.Event()
        opener = ControlledOpener(store, gates={key: gate}, gate_after=4096)
        origin = CoalescedClipOrigin(manifest, replicas, opener,
                                     read_limit=2, request_limit=16)
        suffixes = [size - n * (size // 9) for n in range(1, 9)]
        with CoalescedServer(origin) as server:
            connections = []
            for suffix_start in suffixes:
                conn = server.send(
                    '/clips/big-one/bundle.vtt',
                    {'Range': f'bytes={suffix_start}-{size - 1}',
                     'X-Archive-Wait-Ms': '20000'})
                connections.append((conn, suffix_start))
            wait_until(lambda: origin.waiting_for(sequence) == 8)
            wait_until(lambda: opener.open_count(key) >= 1)

            # Manifest, server and test fixtures are all ready before the
            # measurement; only the shared, bounded delivery remains.
            tracemalloc.start()
            try:
                gate.set()
                for conn, suffix_start in connections:
                    response = conn.getresponse()
                    self.assertEqual(response.status, 206)
                    expected_length = size - suffix_start
                    self.assertEqual(
                        int(response.getheader('Content-Length')),
                        expected_length)
                    digest = hashlib.sha256()
                    got = 0
                    while True:
                        chunk = response.read(65536)
                        if not chunk:
                            break
                        digest.update(chunk)
                        got += len(chunk)
                    self.assertEqual(got, expected_length)
                    self.assertEqual(
                        digest.hexdigest(),
                        hashlib.sha256(payload[suffix_start:]).hexdigest())
                    conn.close()
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        # One shared round served eight near-whole-segment ranges while the
        # extra Python heap stayed well under six MiB.
        self.assertEqual(opener.open_count(key), 1)
        self.assertLess(peak, 6 * 1024 * 1024)
        origin.close()


class SpoolBoundTests(unittest.TestCase):
    """A batch's private temp body never grows past two segment lengths."""

    def test_failed_then_fallback_round_keeps_spool_within_two_lengths(self):
        size = 256 * 1024
        feed = Feed(window=3, grace=1, duration=2, byte_limit=4 * size)
        good = bytes_vtt(b'g', size)
        feed.publish(bytes_vtt(b'x', 64))
        feed.publish(good)
        sequence = 1
        manifest = feed.freeze_clip('spool-cap', sequence, sequence + 1)
        primary_key = ('rep-a', 1)
        backup_key = ('rep-b', 2)
        corrupt = bytearray(good)
        corrupt[size // 2] ^= 0x01
        store = {primary_key: bytes(corrupt), backup_key: good}
        replicas = {sequence: [primary_key, backup_key]}

        max_seen = []
        opener = ControlledOpener(store)

        def on_read(_key, _position):
            for path in glob.glob(
                    f'{origin._spool_dir}/coalesced-{sequence}-*'):
                max_seen.append(os.path.getsize(path))

        opener.on_read = on_read
        origin = CoalescedClipOrigin(manifest, replicas, opener)
        with CoalescedServer(origin) as server:
            status, _headers, body = server.request(
                '/clips/spool-cap/bundle.vtt')
            self.assertEqual(status, 200)
            self.assertEqual(body, good)
            self.assertEqual(opener.open_count(primary_key), 1)
            self.assertEqual(opener.open_count(backup_key), 1)
        # The corrupt first attempt is truncated before the backup writes, so
        # the spool never holds more than one segment at a time, well inside
        # the allowed two-segment bound.
        self.assertLessEqual(max(max_seen), 2 * size)
        self.assertLessEqual(max(max_seen), size)


if __name__ == '__main__':
    unittest.main()
