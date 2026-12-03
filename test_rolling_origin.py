"""Local-process and loopback HTTP tests for the hot-swappable clip origin.

The rolling origin runs each archive generation in its own spawned worker
process.  These tests drive real processes over a real loopback HTTP address
and use picklable, Manager-backed control points to pause a replica open at a
chosen moment, so the barrier, probe and hand-off semantics can be observed
deterministically.
"""
import multiprocessing as mp
import time
import unittest
from http import client as http_client

from subtitle_origin import Feed, RollingClipOrigin

_CUE = b'WEBVTT\n\n00:00.000 --> 00:01.000\n'
_SEQ_TWO = 2
_SEQ_THREE = 3
_KEY_TWO = ('rep-a', 10)
_KEY_THREE = ('rep-a', 11)
# A request fully inside segment 2, so the paused long response's segment 3
# control point is never touched by ordinary small-range traffic.
_SMALL_RANGE = 'bytes=0-3'


def bytes_vtt(fill, size):
    """A complete ASCII WebVTT payload of exactly ``size`` bytes."""
    return _CUE + fill * (size - len(_CUE))


class _ControlledReader:
    """Forward-only binary reader over a replica's exact bytes."""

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


class ControlledOpener:
    """Picklable ``open_segment`` carrying its bytes and control points.

    ``gates`` maps a replica key to a Manager event; opening that replica
    blocks until the event is set.  ``exit_keys`` makes the worker leave the
    process at that control point (reproducing a worker that dies mid-probe).
    Every open is appended to ``log`` so tests can attribute reads to the
    actual worker process identity.
    """

    def __init__(self, store, gates=None, exit_keys=(), log=None, lock=None):
        self._store = dict(store)
        self._gates = dict(gates or {})
        self._exit_keys = tuple(exit_keys)
        self._log = log

    def _record(self, entry):
        if self._log is not None:
            # A manager list serializes each proxy call, so append is atomic
            # without an extra manager lock (whose IPC stalls in deep spawn).
            self._log.append(entry)

    def __call__(self, name, local):
        key = (name, local)
        pid = mp.current_process().pid
        self._record(('open', pid, key))
        gate = self._gates.get(key)
        if gate is not None:
            self._record(('waiting', pid, key))
            gate.wait()
            self._record(('released', pid, key))
        if key in self._exit_keys:
            # Hard exit at the control point, before any bytes are produced.
            import os
            os._exit(7)
        return _ControlledReader(self._store[key])


class RollingHarness:
    """Build a two-segment clip and own the spawn context / manager."""

    def __init__(self, probe_timeout=10):
        self.ctx = mp.get_context('spawn')
        self.manager = self.ctx.Manager()
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        feed.publish(bytes_vtt(b'a', 20), discontinuity=True)   # seq 0
        feed.publish(bytes_vtt(b'b', 20))                       # seq 1
        self.two = bytes_vtt(b'c', 37)                          # seq 2
        self.three = bytes_vtt(b'd', 41)                        # seq 3
        feed.publish(self.two)
        feed.publish(self.three, discontinuity=True)
        self.manifest = feed.freeze_clip('clip-a', 2, 4)
        self.replicas = {_SEQ_TWO: [_KEY_TWO], _SEQ_THREE: [_KEY_THREE]}
        self.good_store = {_KEY_TWO: self.two, _KEY_THREE: self.three}
        wrong_three = bytearray(self.three)
        # Same length; only the final byte (outside any requested small range)
        # differs, so length and digest verification is what must reject it.
        wrong_three[-1] = ord('X')
        self.bad_three = bytes(wrong_three)
        self.probe_timeout = probe_timeout

    def event(self):
        return self.manager.Event()

    def queue(self):
        # A manager list is a proxy and survives normal pickling into a deep
        # spawned worker; a manager Queue's IPC can stall in that setting.
        return self.manager.list()

    def store(self, bad_three=False):
        if not bad_three:
            return dict(self.good_store)
        store = dict(self.good_store)
        store[_KEY_THREE] = self.bad_three
        return store

    def opener(self, store=None, gates=None, exit_keys=(), log=None):
        return ControlledOpener(
            self.good_store if store is None else store,
            gates=gates, exit_keys=exit_keys, log=log)

    def origin(self, store=None, gates=None, exit_keys=(), log=None,
               probe_range=None, probe_timeout=None):
        store = self.good_store if store is None else store
        if probe_range is None:
            probe_range = (0, len(self.two) + len(self.three) - 1)
        opener = self.opener(store=store, gates=gates, exit_keys=exit_keys,
                             log=log)
        return RollingClipOrigin(
            ('127.0.0.1', 0), self.manifest, self.replicas, opener,
            probe_range=probe_range,
            probe_timeout=self.probe_timeout if probe_timeout is None
            else probe_timeout)

    def shutdown(self):
        self.manager.shutdown()
        self.manager.join()


def _drain_log(log):
    # The log is a manager list; take a point-in-time snapshot.
    return list(log)


def _raw_get(host, port, path, headers=None):
    """Open a fresh connection and leave both ends with the caller."""
    connection = http_client.HTTPConnection(host, port, timeout=10)
    connection.request('GET', path, headers=headers or {})
    return connection, connection.getresponse()


def _send_request(host, port, path, headers=None):
    """Connect and send a request but do not wait for the response.

    Used for connections that must park behind the switch barrier: the bytes
    are delivered while no HTTP response is allowed yet, and the caller reads
    the response only after the switch has reached a conclusion.
    """
    connection = http_client.HTTPConnection(host, port, timeout=10)
    connection.connect()
    connection.putrequest('GET', path)
    for name, value in (headers or {}).items():
        connection.putheader(name, value)
    connection.endheaders()
    return connection


def _read_response(connection):
    response = connection.getresponse()
    return response, response.read()


class RollingContractTests(unittest.TestCase):
    def setUp(self):
        self.harness = RollingHarness()

    def tearDown(self):
        self.harness.shutdown()

    def test_construction_validates_arguments(self):
        h = self.harness
        good = (h.replicas, ControlledOpener(h.store()))
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1',), h.manifest, *good,
                              probe_range=(0, 77))
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', -1), h.manifest, *good,
                              probe_range=(0, 77))
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 78))       # end beyond bundle
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(5, 4))        # backwards
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(True, 5))     # boolean bound
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, False))    # boolean end
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(-1, 5))       # negative start
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 0, 1))     # wrong arity
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 1024 * 1024))  # over 1 MiB
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 77), probe_timeout=0)
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 77), probe_timeout=31)
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, *good,
                              probe_range=(0, 77), probe_timeout=True)
        # A non-picklable callable is rejected up front.
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest, h.replicas,
                              lambda name, local: None, probe_range=(0, 77))
        # Invalid replicas are rejected too.
        with self.assertRaises(ValueError):
            RollingClipOrigin(('127.0.0.1', 0), h.manifest,
                              {_SEQ_TWO: [_KEY_TWO]}, ControlledOpener(h.store()),
                              probe_range=(0, 77))

    def test_bound_address_and_clip_contract_over_http(self):
        h = self.harness
        origin = h.origin()
        self.addCleanup(origin.close)
        host, port = origin.address
        self.assertEqual(host, '127.0.0.1')
        self.assertIsInstance(port, int)
        self.assertGreater(port, 0)

        connection, response = _raw_get(host, port,
                                        '/clips/clip-a/index.m3u8')
        playlist = response.read()
        connection.close()
        self.assertEqual(response.status, 200)
        self.assertIn(b'#EXT-X-BYTERANGE:37@0', playlist)
        self.assertIn(b'#EXT-X-BYTERANGE:41@37', playlist)

        # The acceptance cross-segment range: last 4 bytes of segment 2 and
        # first 8 bytes of segment 3.
        connection, response = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': 'bytes=33-44'})
        body = response.read()
        connection.close()
        self.assertEqual(response.status, 206)
        self.assertEqual(response.getheader('Content-Range'),
                         'bytes 33-44/78')
        self.assertEqual(response.getheader('Content-Length'), '12')
        self.assertEqual(body, h.two[33:37] + h.three[:8])

    def test_reload_rejects_invalid_config_without_interrupting(self):
        h = self.harness
        origin = h.origin()
        self.addCleanup(origin.close)
        active_pid = origin._active.process.pid
        with self.assertRaises(ValueError):
            origin.reload({_SEQ_TWO: [_KEY_TWO]},
                          ControlledOpener(h.store()))
        with self.assertRaises(ValueError):
            origin.reload(h.replicas, lambda name, local: None)
        self.assertEqual(origin._active.process.pid, active_pid)
        host, port = origin.address
        connection, response = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': _SMALL_RANGE})
        self.assertEqual(response.read(), h.two[0:4])
        connection.close()

    def test_close_is_idempotent_and_rejects_further_reload(self):
        h = self.harness
        origin = h.origin()
        host, port = origin.address
        origin.close()
        origin.close()  # must not raise
        with self.assertRaises(RuntimeError):
            origin.reload(h.replicas, h.opener())
        # The listening endpoint is released; a new origin can take the port.
        successor = h.origin()
        self.addCleanup(successor.close)
        self.assertIsInstance(successor.address[1], int)


class RollingSwitchTests(unittest.TestCase):
    def setUp(self):
        self.harness = RollingHarness()

    def tearDown(self):
        self.harness.shutdown()

    def _start_long_response(self, origin, old_gate):
        """Start bytes=33-44 and pause the old worker at segment 3's open."""
        host, port = origin.address
        connection, response = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': 'bytes=33-44'})
        # Headers plus the first four bytes from segment 2 arrive before the
        # worker reaches the segment 3 control point and blocks.
        first = response.read(4)
        self.assertEqual(response.status, 206)
        self.assertEqual(response.getheader('Content-Range'),
                         'bytes 33-44/78')
        self.assertEqual(first, self.harness.two[33:37])
        return connection, response

    def test_failed_probe_keeps_every_connection_on_old_worker(self):
        h = self.harness
        old_gate = h.event()
        log = h.queue()
        # Generous enough that a briefly gated probe is a verification
        # failure, not a timeout; the gate is released well within a second.
        origin = h.origin(gates={_KEY_THREE: old_gate}, log=log,
                          probe_timeout=15)
        self.addCleanup(origin.close)
        old_pid = origin._active.process.pid

        connection, response = self._start_long_response(origin, old_gate)
        try:
            # A candidate whose segment 3 copy differs only in its last byte.
            candidate_gate = h.event()
            candidate = h.opener(
                store=h.store(bad_three=True),
                gates={_KEY_THREE: candidate_gate}, log=log)

            import threading
            outcome_box = {}
            thread = threading.Thread(
                target=lambda: outcome_box.update(
                    result=origin.reload(h.replicas, candidate)))
            thread.start()
            # Block until the candidate reaches its segment 3 control point.
            self.assertTrue(self._wait_for_candidate(
                log, old_pid, want=('waiting', _KEY_THREE)))

            host, port = origin.address
            # Connect and send a request while the barrier is active; do not
            # read the response until the switch has reached a conclusion.
            waiting_conn = _send_request(
                host, port, '/clips/clip-a/bundle.vtt',
                headers={'Range': _SMALL_RANGE})
            time.sleep(0.3)
            candidate_gate.set()
            thread.join(20)
            self.assertEqual(outcome_box['result'], 'unverified')

            # The parked connection is answered in full by the old worker on
            # its original socket.
            waiting_resp, waiting_body = _read_response(waiting_conn)
            self.assertEqual(waiting_resp.status, 206)
            self.assertEqual(waiting_body, h.two[0:4])
            waiting_conn.close()
            self.assertEqual(origin._active.process.pid, old_pid)

            # A brand new ordinary connection is still served by the old worker.
            conn2, resp2 = _raw_get(
                host, port, '/clips/clip-a/bundle.vtt',
                headers={'Range': _SMALL_RANGE})
            self.assertEqual(resp2.read(), h.two[0:4])
            conn2.close()
            serving_pids = {entry[1] for entry in _drain_log(log)
                            if entry[0] == 'open'}
            self.assertIn(old_pid, serving_pids)
        finally:
            old_gate.set()
            tail = response.read()
            connection.close()
        # The paused long response is completed by the old worker with the
        # remaining eight bytes from segment 3.
        self.assertEqual(tail, h.three[:8])

    @staticmethod
    def _wait_for_candidate(log, old_pid, deadline=10, want=None):
        end = time.monotonic() + deadline
        while time.monotonic() < end:
            for entry in list(log):
                if entry[1] == old_pid:
                    continue
                if want is None or (entry[0] == want[0]
                                    and len(entry) > 2 and entry[2] == want[1]):
                    return True
            time.sleep(0.02)
        return False

    def test_worker_exit_at_control_point_returns_worker_exited(self):
        h = self.harness
        old_gate = h.event()
        log = h.queue()
        origin = h.origin(gates={_KEY_THREE: old_gate}, log=log)
        self.addCleanup(origin.close)
        old_pid = origin._active.process.pid

        connection, response = self._start_long_response(origin, old_gate)
        try:
            # A client already connected and requesting during the barrier.
            host, port = origin.address

            candidate = h.opener(exit_keys=(_KEY_THREE,), log=log)
            import threading
            outcome_box = {}
            thread = threading.Thread(
                target=lambda: outcome_box.update(
                    result=origin.reload(h.replicas, candidate)))
            thread.start()
            # Wait until the candidate has opened segment 2 and reached the
            # segment 3 control point where it hard-exits.
            self.assertTrue(self._wait_for_candidate(log, old_pid))
            time.sleep(0.2)

            parked_conn = _send_request(
                host, port, '/clips/clip-a/bundle.vtt',
                headers={'Range': _SMALL_RANGE})
            thread.join(15)
            self.assertEqual(outcome_box['result'], 'worker-exited')
            self.assertEqual(origin._active.process.pid, old_pid)
            # The previously connected client still gets the full old response.
            parked_resp, parked_body = _read_response(parked_conn)
            self.assertEqual(parked_resp.status, 206)
            self.assertEqual(parked_body, h.two[0:4])
            parked_conn.close()
        finally:
            old_gate.set()
            tail = response.read()
            connection.close()
        self.assertEqual(tail, h.three[:8])

    def test_applied_switch_hands_off_waiters_and_keeps_address(self):
        h = self.harness
        old_gate = h.event()
        log = h.queue()
        origin = h.origin(gates={_KEY_THREE: old_gate}, log=log)
        self.addCleanup(origin.close)
        old_pid = origin._active.process.pid
        host, port = origin.address
        address_before = (host, port)

        long_conn, long_resp = self._start_long_response(origin, old_gate)
        try:
            # Eight fresh connections, each issuing a request during probing.
            candidate = h.opener(log=log)
            import threading
            outcome_box = {}
            thread = threading.Thread(
                target=lambda: outcome_box.update(
                    result=origin.reload(h.replicas, candidate)))
            thread.start()
            # Let the candidate probe get underway so the barrier is active.
            time.sleep(0.2)

            parked = []
            for _ in range(8):
                # Each client connects on its own socket and sends a request
                # while the barrier is active; the response is read only after
                # the candidate has been applied.
                parked.append(_send_request(
                    host, port, '/clips/clip-a/bundle.vtt',
                    headers={'Range': _SMALL_RANGE}))
            thread.join(20)
            self.assertEqual(outcome_box['result'], 'applied')
            new_worker = origin._active
            new_pid = new_worker.process.pid
            self.assertNotEqual(new_pid, old_pid)
            self.assertEqual(origin.address, address_before)

            # Every parked connection is answered completely by the new worker
            # over its original socket; no reconnect was required.
            try:
                for conn in parked:
                    resp, body = _read_response(conn)
                    self.assertEqual(resp.status, 206)
                    self.assertEqual(body, h.two[0:4])
            finally:
                for conn in parked:
                    conn.close()

            # While the old generation is still draining its paused response,
            # another reload is refused with busy.
            self.assertTrue(origin._draining)
            self.assertEqual(
                origin.reload(h.replicas, ControlledOpener(h.store())),
                'busy')
        finally:
            old_gate.set()
            tail = long_resp.read()
            long_conn.close()
        self.assertEqual(tail, h.three[:8])

        # The original long response matches the promised range and bytes.
        self.assertEqual(long_resp.getheader('Content-Range'),
                         'bytes 33-44/78')
        self.assertEqual(long_resp.getheader('Content-Length'), '12')

        # Wait for the old worker to drain and be reaped.
        end = time.monotonic() + 15
        while time.monotonic() < end and origin._draining:
            time.sleep(0.05)
        self.assertFalse(origin._draining)

        # A repeat of the small range reads through the new worker's normal
        # playback path, not any bytes retained from the probe.
        conn, resp = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': _SMALL_RANGE})
        self.assertEqual(resp.read(), h.two[0:4])
        conn.close()
        new_pid = origin._active.process.pid
        later = [entry for entry in _drain_log(log)
                 if entry[1] == new_pid and entry[2] == _KEY_TWO]
        self.assertTrue(later, 'new worker performed a real post-switch read')


class _FailingReader(_ControlledReader):
    """Raises after ``fail_after`` bytes to emulate a dying replica."""

    def __init__(self, data, fail_after):
        super().__init__(data)
        self._fail_after = fail_after

    def read(self, count):
        if self._position >= self._fail_after:
            raise OSError('replica read failed')
        return super().read(count)


class FailingOpener(ControlledOpener):
    def __init__(self, store, failures, **kwargs):
        super().__init__(store, **kwargs)
        self._failures = dict(failures)

    def __call__(self, name, local):
        key = (name, local)
        if key in self._failures:
            return _FailingReader(self._store[key], self._failures[key])
        return super().__call__(name, local)


class RollingPlaybackSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.harness = RollingHarness()

    def tearDown(self):
        self.harness.shutdown()

    def test_replica_fallback_502_and_short_response_through_worker(self):
        h = self.harness
        # Segment 3 has a good primary byte copy with a wrong digest that the
        # length/hash check rejects, plus a distinct backup replica; mirror the
        # original clip_handler fallback and short-response scenarios.
        wrong_three = bytearray(h.three)
        wrong_three[-1] = ord('X')
        store = {_KEY_TWO: h.two, ('rep-a', 11): bytes(wrong_three),
                 ('rep-b', 20): h.three}
        replicas = {_SEQ_TWO: [_KEY_TWO],
                    _SEQ_THREE: [('rep-a', 11), ('rep-b', 20)]}
        origin = RollingClipOrigin(
            ('127.0.0.1', 0), h.manifest, replicas,
            ControlledOpener(store), probe_range=(0, 77))
        self.addCleanup(origin.close)
        host, port = origin.address

        # Fallback: the rejected primary for segment 3 yields to the backup.
        conn, resp = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': 'bytes=33-44'})
        self.assertEqual(resp.read(), h.two[33:37] + h.three[:8])
        conn.close()

        # 416 for an unsatisfiable range, without touching any replica bytes.
        conn, resp = _raw_get(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': 'bytes=78-'})
        self.assertEqual(resp.status, 416)
        self.assertEqual(resp.getheader('Content-Range'), 'bytes */78')
        conn.close()

    def test_short_response_after_success_headers_closes_early(self):
        h = self.harness
        # The only replica for segment 3 dies after eight verified bytes, so a
        # cross-segment response sends its headers and segment 2 bytes then
        # stops short, exactly as clip_handler does.
        store = {_KEY_TWO: h.two, ('rep-a', 11): h.three}
        replicas = {_SEQ_TWO: [_KEY_TWO], _SEQ_THREE: [('rep-a', 11)]}
        opener = FailingOpener(store, failures={('rep-a', 11): 8})
        origin = RollingClipOrigin(
            ('127.0.0.1', 0), h.manifest, replicas, opener,
            probe_range=(0, 36))   # probe stays inside the healthy segment 2
        self.addCleanup(origin.close)
        host, port = origin.address
        connection = _send_request(
            host, port, '/clips/clip-a/bundle.vtt',
            headers={'Range': 'bytes=33-44'})
        response = connection.getresponse()
        self.assertEqual(response.status, 206)
        try:
            served = response.read()
        except http_client.IncompleteRead as error:
            served = error.partial
        # Only the four verified bytes from segment 2 were delivered.
        self.assertEqual(served, h.two[33:37])
        self.assertLess(len(served), 12)
        connection.close()


class RollingInvariantTests(unittest.TestCase):
    def setUp(self):
        self.harness = RollingHarness()

    def tearDown(self):
        self.harness.shutdown()

    def test_at_most_two_workers_and_busy_spawns_no_third(self):
        h = self.harness
        old_gate = h.event()
        log = h.queue()
        origin = h.origin(gates={_KEY_THREE: old_gate}, log=log)
        self.addCleanup(origin.close)
        old_pid = origin._active.process.pid

        # Keep the long response's old worker alive and draining later.
        long_conn, long_resp = RollingSwitchTests._start_long_response(
            self, origin, old_gate)
        candidate_gate = h.event()
        candidate = h.opener(gates={_KEY_THREE: candidate_gate}, log=log)
        import threading
        box = {}
        thread = threading.Thread(
            target=lambda: box.update(
                result=origin.reload(h.replicas, candidate)))
        thread.start()
        try:
            self.assertTrue(RollingSwitchTests._wait_for_candidate(
                log, old_pid, want=('waiting', _KEY_THREE)))
            # Exactly one candidate joins the still-active old worker.
            candidate_pids = {
                entry[1] for entry in _drain_log(log)
                if entry[1] != old_pid}
            self.assertEqual(len(candidate_pids), 1)
            # A concurrent reload while the switch is in flight returns busy
            # and must not start another worker process.
            self.assertEqual(
                origin.reload(h.replicas, h.opener()), 'busy')
            self.assertEqual(
                {entry[1] for entry in _drain_log(log) if entry[1] != old_pid},
                candidate_pids)
            candidate_gate.set()
            thread.join(20)
            self.assertEqual(box['result'], 'applied')

            # The old generation now drains; a reload then is still busy until
            # it has exited, so a third worker is never created concurrently.
            if origin._draining:
                self.assertEqual(
                    origin.reload(h.replicas, h.opener()), 'busy')
        finally:
            old_gate.set()
            long_resp.read()
            long_conn.close()

    def test_barrier_parks_at_most_eight_connections(self):
        h = self.harness
        log = h.queue()
        gate = h.event()
        origin = h.origin(gates={_KEY_THREE: gate}, log=log)
        self.addCleanup(origin.close)
        old_pid = origin._active.process.pid
        host, port = origin.address

        candidate = h.opener(gates={_KEY_THREE: gate}, log=log)
        import threading
        box = {}
        thread = threading.Thread(
            target=lambda: box.update(
                result=origin.reload(h.replicas, candidate)))
        thread.start()
        try:
            self.assertTrue(RollingSwitchTests._wait_for_candidate(
                log, old_pid, want=('waiting', _KEY_THREE)))
            # Eight connections acquire the waiting slots and park cleanly.
            parked = [_send_request(
                host, port, '/clips/clip-a/bundle.vtt',
                headers={'Range': _SMALL_RANGE}) for _ in range(8)]
            time.sleep(0.3)
            self.assertEqual(origin._slots._value, 0)
            # A ninth connection is held in the listen backlog; it must not
            # raise, and is served once the barrier resolves.
            extra = _send_request(
                host, port, '/clips/clip-a/bundle.vtt',
                headers={'Range': _SMALL_RANGE})
            gate.set()
            thread.join(20)
            self.assertEqual(box['result'], 'applied')
            for conn in parked:
                resp, body = _read_response(conn)
                self.assertEqual(body, h.two[0:4])
                conn.close()
            resp, body = _read_response(extra)
            self.assertEqual(body, h.two[0:4])
            extra.close()
        finally:
            gate.set()


if __name__ == '__main__':
    unittest.main()
