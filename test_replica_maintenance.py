"""Loopback acceptance tests for replica maintenance on RollingClipOrigin.

The three timelines from the maintenance specification are driven with real
spawned worker processes, a real loopback HTTP address, picklable Manager
control points at context-exit stage and a real ``flock`` held by a candidate
callback.  Every replica open is recorded with the worker pid and the
``(replica_name, local_sequence)`` key, so maintenance skips, verification
failures, retries and short responses can be told apart.
"""
import fcntl
import multiprocessing as mp
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from http import client as http_client
from threading import Thread

from subtitle_origin import Feed, RollingClipOrigin

_CUE = b'WEBVTT\n\n00:00.000 --> 00:01.000\n'
BUNDLE = '/clips/clip-m/bundle.vtt'
SEQ_FIRST = 2       # first of the two frozen segments: 37 bytes, offsets 0..36
SEQ_SECOND = 3      # second segment: 41 bytes, offsets 37..77


def bytes_vtt(fill, size):
    """A complete ASCII WebVTT payload of exactly ``size`` bytes."""
    return _CUE + fill * (size - len(_CUE))


FIRST = bytes_vtt(b'c', 37)
SECOND = bytes_vtt(b'd', 41)
_BAD_SECOND = bytearray(SECOND)
_BAD_SECOND[-1] = ord('X')          # equal length, final byte tampered
BAD_SECOND = bytes(_BAD_SECOND)

# Generation v1 (the process that serves the first two timeline connections):
# primary uses local numbers 10/11; every segment also has a backup.
V1_REPLICAS = {
    SEQ_FIRST: [('primary', 10), ('backup', 30)],
    SEQ_SECOND: [('primary', 11), ('backup', 31)],
}
V1_STORE = {
    ('primary', 10): FIRST,
    ('primary', 11): SECOND,
    ('backup', 30): FIRST,
    ('backup', 31): SECOND,
}

# Generation v2 after the reload: same logical sequences, different primary
# local numbers; both segments carry primary then backup.
V2_REPLICAS = {
    SEQ_FIRST: [('primary', 20), ('backup', 30)],
    SEQ_SECOND: [('primary', 21), ('backup', 31)],
}
V2_STORE = {
    ('primary', 20): FIRST,
    ('primary', 21): SECOND,
    ('backup', 30): FIRST,
    ('backup', 31): SECOND,
}


class ExitGate:
    """Picklable exit-stage gate backed by Manager events.

    A worker context's ``__exit__`` calls :meth:`exit_wait`; while armed the
    call signals ``entered`` and blocks until :meth:`release`.  With
    ``once=True`` only the first entering exit blocks (later attempts on the
    same replica key pass through), which lets two connections share one key
    while only one is parked.
    """

    def __init__(self, manager, *, once=False, armed=True):
        self._entered = manager.Event()
        self._release = manager.Event()
        self._armed = manager.Event()
        self._consumed = manager.Event()
        self.once = once
        if armed:
            self._armed.set()

    def arm(self):
        self._entered.clear()
        self._release.clear()
        self._consumed.clear()
        self._armed.set()

    def wait_entered(self, timeout=15):
        if not self._entered.wait(timeout):
            raise AssertionError('exit gate was never entered')

    def release(self):
        self._release.set()

    def exit_wait(self):
        if not self._armed.is_set():
            return
        if self.once:
            if self._consumed.is_set():
                return
            self._consumed.set()
        self._entered.set()
        self._release.wait(30)


class _GatedReader:
    """Forward-only reader whose context exit can be parked by an ExitGate."""

    def __init__(self, data, key, gate, log):
        self._data = data
        self._position = 0
        self._key = key
        self._gate = gate
        self._log = log

    def read(self, count):
        chunk = self._data[self._position:self._position + count]
        self._position += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self._gate is not None:
            self._log.append(('exit-wait', mp.current_process().pid, self._key))
            self._gate.exit_wait()
            self._log.append(('exit-done', mp.current_process().pid, self._key))
        return False


class _FlockExitReader:
    """Reader that holds a real exclusive flock until its exit gate releases.

    The lock is acquired on context entry and released only after the parked
    exit wait; if the worker process is killed first the kernel releases it.
    """

    def __init__(self, data, key, lock_path, gate, log):
        self._data = data
        self._position = 0
        self._key = key
        self._lock_path = lock_path
        self._gate = gate
        self._log = log
        self._fd = None

    def read(self, count):
        chunk = self._data[self._position:self._position + count]
        self._position += len(chunk)
        return chunk

    def __enter__(self):
        self._fd = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        fcntl.flock(self._fd, fcntl.LOCK_EX)
        return self

    def __exit__(self, *exc):
        try:
            self._log.append(
                ('exit-wait', mp.current_process().pid, self._key))
            self._gate.exit_wait()
        finally:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(self._fd)
        return False


class AcceptanceOpener:
    """Picklable open_segment with open/exit records and control points."""

    def __init__(self, store, log, exit_gates=None, flock_keys=(),
                 lock_path=None, flock_gate=None):
        # A plain dict is copied into each spawned worker by pickle; a Manager
        # dict proxy stays live so the test can tamper bytes between requests.
        self._store = store
        self._log = log
        self._exit_gates = dict(exit_gates or {})
        self._flock_keys = tuple(flock_keys)
        self._lock_path = lock_path
        self._flock_gate = flock_gate

    def __call__(self, name, local):
        key = (name, local)
        pid = mp.current_process().pid
        self._log.append(('open', pid, key))
        data = self._store[key]
        if key in self._flock_keys:
            return _FlockExitReader(
                data, key, self._lock_path, self._flock_gate, self._log)
        return _GatedReader(data, key, self._exit_gates.get(key), self._log)


class MaintenanceHarness:
    def __init__(self):
        self.ctx = mp.get_context('spawn')
        self.manager = self.ctx.Manager()
        feed = Feed(window=3, grace=2, duration=2, byte_limit=1000)
        feed.publish(bytes_vtt(b'a', 20), discontinuity=True)  # seq 0
        feed.publish(bytes_vtt(b'b', 20))                       # seq 1
        feed.publish(FIRST)                                     # seq 2 (37)
        feed.publish(SECOND, discontinuity=True)                # seq 3 (41)
        self.manifest = feed.freeze_clip('clip-m', 2, 4)

    def event(self):
        return self.manager.Event()

    def log(self):
        return self.manager.list()

    def mutable_store(self, mapping):
        store = self.manager.dict()
        store.update(dict(mapping))
        return store

    def origin(self, replicas, opener, *, managed=('primary',),
               probe_timeout=10, probe_range=(0, len(FIRST) + len(SECOND) - 1)):
        return RollingClipOrigin(
            ('127.0.0.1', 0), self.manifest, replicas, opener,
            probe_range=probe_range, probe_timeout=probe_timeout,
            managed_replicas=tuple(managed))

    def shutdown(self):
        self.manager.shutdown()
        self.manager.join()


def _raw_get(host, port, path, headers=None, timeout=30):
    connection = http_client.HTTPConnection(host, port, timeout=timeout)
    connection.request('GET', path, headers=headers or {})
    return connection, connection.getresponse()


def _send_request(host, port, path, headers=None, timeout=30):
    connection = http_client.HTTPConnection(host, port, timeout=timeout)
    connection.connect()
    connection.putrequest('GET', path)
    for name, value in (headers or {}).items():
        connection.putheader(name, value)
    connection.endheaders()
    return connection


def _wait_entry(log, match, deadline=15.0):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        for entry in list(log):
            if match(entry):
                return True
        time.sleep(0.02)
    return False


def _wait_exit(log, key, pid=None, deadline=15.0):
    return _wait_entry(
        log,
        lambda entry: entry[0] == 'exit-wait' and entry[2] == key
        and (pid is None or entry[1] == pid),
        deadline)


def _wait_count(origin, name, minimum, deadline=15.0):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        if origin._maintenance.active_count(name) >= minimum:
            return True
        time.sleep(0.02)
    return False


def _reload_in_thread(origin, replicas, opener):
    box = {}
    thread = Thread(
        target=lambda: box.update(result=origin.reload(replicas, opener)),
        name='acceptance-reload', daemon=True)
    thread.start()
    return thread, box


class MaintenanceApiTests(unittest.TestCase):
    def setUp(self):
        self.harness = MaintenanceHarness()

    def tearDown(self):
        self.harness.shutdown()

    def test_managed_replicas_validation_and_entry_points(self):
        h = self.harness
        opener = AcceptanceOpener(dict(V1_STORE), h.log())
        # Default (omitted) keeps the original entry behavior.
        origin = h.origin(V1_REPLICAS, opener, managed=())
        try:
            host, port = origin.address
            conn, resp = _raw_get(host, port, BUNDLE, {'Range': 'bytes=0-3'})
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.read(), FIRST[0:4])
            conn.close()
            # Nothing is managed in the default configuration.
            with self.assertRaises(ValueError):
                origin.pause_replica('primary')
            with self.assertRaises(ValueError):
                origin.resume_replica('backup')
        finally:
            origin.close()

        # Construction rules for managed_replicas.
        good = AcceptanceOpener(dict(V1_STORE), h.log())
        bad_managed = [
            'primary',                       # must be a list/tuple
            ['Primary'],                     # uppercase illegal name
            ['primary', 'primary'],          # duplicates
            ['primary', 1],                  # non-string
            ['bad_name!'],                   # illegal replica name
            ['r%02d' % i for i in range(17)],  # more than 16
            (),                              # empty is valid
            ['r%02d' % i for i in range(16)],   # exactly 16 is valid
        ]
        for bad in bad_managed[:-2]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                RollingClipOrigin(
                    ('127.0.0.1', 0), h.manifest, V1_REPLICAS,
                    AcceptanceOpener(dict(V1_STORE), h.log()),
                    probe_range=(0, 77), managed_replicas=bad)
        sixteen = RollingClipOrigin(
            ('127.0.0.1', 0), h.manifest, V1_REPLICAS,
            AcceptanceOpener(dict(V1_STORE), h.log()),
            probe_range=(0, 77),
            managed_replicas=bad_managed[-1])
        sixteen.close()
        empty = RollingClipOrigin(
            ('127.0.0.1', 0), h.manifest, V1_REPLICAS,
            AcceptanceOpener(dict(V1_STORE), h.log()),
            probe_range=(0, 77), managed_replicas=())
        empty.close()

        # Managed entry lifecycle and post-close RuntimeError.
        managed = h.origin(
            V1_REPLICAS, AcceptanceOpener(dict(V1_STORE), h.log()),
            managed=('primary',))
        try:
            self.assertEqual(managed.pause_replica('primary'), 'drained')
            self.assertEqual(managed.pause_replica('primary'), 'drained')
            self.assertIsNone(managed.resume_replica('primary'))
            self.assertIsNone(managed.resume_replica('primary'))
            with self.assertRaises(ValueError):
                managed.pause_replica('backup')
            with self.assertRaises(ValueError):
                managed.pause_replica('not-a-replica')
        finally:
            managed.close()
        with self.assertRaises(RuntimeError):
            managed.pause_replica('primary')
        with self.assertRaises(RuntimeError):
            managed.resume_replica('primary')
        # close() stays idempotent.
        managed.close()


class ReplicaMaintenanceTimelineTests(unittest.TestCase):
    def setUp(self):
        self.harness = MaintenanceHarness()

    def tearDown(self):
        self.harness.shutdown()

    def test_timeline_1_draining_switch_backup_and_old_connections(self):
        h = self.harness
        log = h.log()
        # g_b2 blocks the FIRST ('primary', 10) context exit (connection B);
        # later exits on that key (connection A's first segment) pass through.
        gate_b2 = ExitGate(h.manager, once=True, armed=True)
        # g_a3 parks every ('primary', 11) exit (connection A's second segment).
        gate_a3 = ExitGate(h.manager, once=False, armed=True)
        old_opener = AcceptanceOpener(
            dict(V1_STORE), log,
            exit_gates={('primary', 10): gate_b2, ('primary', 11): gate_a3})
        origin = h.origin(V1_REPLICAS, old_opener,
                          managed=('primary',), probe_timeout=15)
        try:
            host, port = origin.address
            old_pid = origin._active.process.pid

            # Connection B: cross-segment range parked at the first segment's
            # primary context exit, before any response headers are sent.
            b_conn = _send_request(
                host, port, BUNDLE, {'Range': 'bytes=33-44'})
            self.assertTrue(_wait_exit(log, ('primary', 10), old_pid))
            gate_b2.wait_entered()

            # Connection A: its first segment passes the consumed once-gate;
            # the success headers and the first segment's 4 bytes arrive, then
            # its fully-read second segment parks at the primary exit.
            a_conn, a_resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=33-44'})
            self.assertEqual(a_resp.status, 206)
            self.assertEqual(a_resp.getheader('Content-Range'),
                             'bytes 33-44/78')
            first4 = a_resp.read(4)
            self.assertEqual(first4, FIRST[33:37])
            self.assertTrue(_wait_exit(log, ('primary', 11), old_pid))
            gate_a3.wait_entered()

            # Both admitted attempts are still inside context exit.
            self.assertTrue(_wait_count(origin, 'primary', 2))
            self.assertEqual(origin.pause_replica('primary'), 'draining')

            # Reload with the same logical sequences but different primary
            # local numbers.  The candidate probe skips paused primary and
            # verifies both segments from backup -> applied.
            candidate = AcceptanceOpener(dict(V2_STORE), log)
            thread, box = _reload_in_thread(origin, V2_REPLICAS, candidate)
            thread.join(30)
            self.assertEqual(box.get('result'), 'applied')
            new_pid = origin._active.process.pid
            self.assertNotEqual(new_pid, old_pid)

            # Repeated pause after the switch is a query: the old draining
            # generation still owns the two parked attempts.
            self.assertEqual(origin.pause_replica('primary'), 'draining')

            # A second-segment request on the new configuration opens only
            # backup and returns the exact 206 range.
            log_len = len(list(log))
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=37-44'})
            body = resp.read()
            conn.close()
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.getheader('Content-Range'),
                             'bytes 37-44/78')
            self.assertEqual(resp.getheader('Content-Length'), '8')
            self.assertEqual(body, SECOND[:8])
            new_opens = [
                entry[2] for entry in list(log)[log_len:]
                if entry[0] == 'open' and entry[1] == new_pid]
            self.assertEqual(new_opens, [('backup', 31)])

            # Release B at the first segment; it sends its headers + 4 bytes
            # and then, at the second segment, opens its OWN old backup because
            # primary is paused, completing with the original Content-Range.
            gate_b2.release()
            b_resp = b_conn.getresponse()
            b_body = b_resp.read()
            self.assertEqual(b_resp.status, 206)
            self.assertEqual(b_resp.getheader('Content-Range'),
                             'bytes 33-44/78')
            self.assertEqual(b_resp.getheader('Content-Length'), '12')
            self.assertEqual(b_body, FIRST[33:37] + SECOND[:8])
            b_conn.close()

            opens = Counter(
                entry[2] for entry in list(log)
                if entry[0] == 'open' and entry[1] == old_pid)
            # B and A each opened primary local 10 for the first segment; only
            # A reached primary local 11 before the pause; B's later second
            # segment fell through to the old backup exactly once.
            self.assertEqual(opens[('primary', 10)], 2)
            self.assertEqual(opens[('primary', 11)], 1)
            self.assertEqual(opens[('backup', 31)], 1)

            # Release A's primary exit; its already admitted and verified
            # bytes finish the original 12-byte response.
            gate_a3.release()
            a_tail = a_resp.read()
            self.assertEqual(a_tail, SECOND[:8])
            a_conn.close()
            self.assertEqual(a_resp.getheader('Content-Range'),
                             'bytes 33-44/78')
            self.assertEqual(a_resp.getheader('Content-Length'), '12')

            # Only now, after every admitted attempt ended, is the replica
            # drained and safe to disconnect.
            self.assertTrue(origin._maintenance.wait_drained('primary', 15))
            self.assertEqual(origin.pause_replica('primary'), 'drained')

            end = time.monotonic() + 15
            while time.monotonic() < end and origin._draining:
                time.sleep(0.05)
            self.assertFalse(origin._draining)

            # Resuming re-allows primary on the new generation; the next
            # second-segment request opens the changed local number.
            self.assertIsNone(origin.resume_replica('primary'))
            time.sleep(0.2)
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=37-44'})
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.read(), SECOND[:8])
            conn.close()
            self.assertTrue(_wait_entry(
                log,
                lambda e: e[0] == 'open' and e[1] == new_pid
                and e[2] == ('primary', 21),
                deadline=10))
        finally:
            origin.close()

    def test_timeline_2_503_short_response_retry_and_502(self):
        h = self.harness
        log = h.log()
        # Live mutable copy so the backup body can be tampered in place.
        store = h.mutable_store(V2_STORE)
        opener = AcceptanceOpener(store, log)
        origin = h.origin(V2_REPLICAS, opener,
                          managed=('primary',), probe_timeout=15)
        try:
            host, port = origin.address
            pid = origin._active.process.pid

            self.assertEqual(origin.pause_replica('primary'), 'drained')

            # Swap the second segment's backup for an equal-length body with a
            # tampered final byte (digest must reject it).
            store[('backup', 31)] = BAD_SECOND

            # Second segment, first 8 bytes: primary is skipped by maintenance
            # and the only allowed candidate (backup) fails verification ->
            # 503, and the open record shows backup only.
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=37-44'})
            self.assertEqual(resp.status, 503)
            self.assertEqual(resp.read(),
                             b'clip replica under maintenance\n')
            conn.close()
            opens = [entry[2] for entry in list(log)
                     if entry[0] == 'open' and entry[1] == pid]
            self.assertEqual(opens, [('backup', 31)])

            # Cross-segment request: the first segment verifies from its good
            # backup, so the 206 headers and the promised Content-Length go
            # out with the first 4 bytes; the tampered second segment then
            # stops the response short.
            conn = _send_request(
                host, port, BUNDLE, {'Range': 'bytes=33-44'})
            response = conn.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader('Content-Range'),
                             'bytes 33-44/78')
            self.assertEqual(response.getheader('Content-Length'), '12')
            try:
                served = response.read()
            except http_client.IncompleteRead as error:
                served = error.partial
            self.assertEqual(served, FIRST[33:37])
            self.assertLess(len(served), 12)
            conn.close()

            # Resume primary: its untouched good copy serves the second
            # segment's correct range from the same address.
            self.assertIsNone(origin.resume_replica('primary'))
            time.sleep(0.2)
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=37-44'})
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.getheader('Content-Range'),
                             'bytes 37-44/78')
            self.assertEqual(resp.read(), SECOND[:8])
            conn.close()

            # Now both admitted copies of the second segment carry equal-length
            # bad bodies; the same request fails from real verification attempts
            # only and must be 502 (never 503).
            store[('primary', 21)] = BAD_SECOND
            store[('backup', 31)] = BAD_SECOND
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=37-44'})
            self.assertEqual(resp.status, 502)
            self.assertEqual(resp.read(), b'clip segment unavailable\n')
            conn.close()

            entries = [entry for entry in list(log)
                       if entry[0] == 'open' and entry[1] == pid]
            self.assertEqual(
                [entry[2] for entry in entries[-2:]],
                [('primary', 21), ('backup', 31)])
        finally:
            origin.close()

    def test_timeline_3_flock_candidate_timeout_drain_and_backup_probe(self):
        h = self.harness
        log = h.log()
        lock_dir = tempfile.mkdtemp(prefix='maint-flock-')
        lock_path = os.path.join(lock_dir, 'archive.lock')
        try:
            # The surviving service starts on v1 with healthy primary+backup.
            origin = h.origin(
                V1_REPLICAS, AcceptanceOpener(dict(V1_STORE), log),
                managed=('primary',), probe_timeout=6)
            try:
                host, port = origin.address
                old_pid = origin._active.process.pid

                # Candidate whose primary on the FIRST probe segment acquires a
                # real exclusive flock and parks in context exit holding it.
                flock_gate = ExitGate(h.manager, once=False, armed=True)
                flock_candidate = AcceptanceOpener(
                    dict(V2_STORE), log,
                    flock_keys={('primary', 20)},
                    lock_path=lock_path, flock_gate=flock_gate)
                thread, box = _reload_in_thread(
                    origin, V2_REPLICAS, flock_candidate)
                self.assertTrue(_wait_exit(log, ('primary', 20)))
                flock_gate.wait_entered()
                self.assertTrue(_wait_count(origin, 'primary', 1))

                # Pause while the candidate callback holds the lock: draining.
                self.assertEqual(origin.pause_replica('primary'), 'draining')

                # The real probe timeout ends the switch; the candidate is
                # killed and reaped by reload before it returns.
                thread.join(25)
                self.assertEqual(box.get('result'), 'timeout')

                # The dead candidate's attempts are reconciled; drained now.
                self.assertEqual(origin.pause_replica('primary'), 'drained')

                # A separate OS process must be able to take the same exclusive
                # lock non-blockingly, proving the executor exited and the
                # kernel released its file resource.
                probe_code = (
                    "import fcntl, sys\n"
                    "f = open(sys.argv[1], 'r+b')\n"
                    "fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                    "print('LOCKED')\n")
                helper = subprocess.run(
                    [sys.executable, '-I', '-c', probe_code, lock_path],
                    capture_output=True, text=True, timeout=15)
                self.assertEqual(helper.returncode, 0, helper.stderr)
                self.assertIn('LOCKED', helper.stdout)

                # The original service keeps delivering correct ranges; with
                # primary paused it reaches the good backup.
                conn, resp = _raw_get(
                    host, port, BUNDLE, {'Range': 'bytes=37-44'})
                self.assertEqual(resp.status, 206)
                self.assertEqual(resp.read(), SECOND[:8])
                conn.close()
                conn, resp = _raw_get(
                    host, port, BUNDLE, {'Range': 'bytes=33-44'})
                self.assertEqual(resp.status, 206)
                self.assertEqual(resp.read(), FIRST[33:37] + SECOND[:8])
                conn.close()
                old_backup = [
                    entry[2] for entry in list(log)
                    if entry[0] == 'open' and entry[1] == old_pid
                    and entry[2] in (('backup', 31), ('backup', 30))]
                self.assertTrue(old_backup)

                # Retry the switch with a good primary+backup config; the probe
                # must complete from backup only because primary stays paused.
                good_candidate = AcceptanceOpener(dict(V2_STORE), log)
                thread2, box2 = _reload_in_thread(
                    origin, V2_REPLICAS, good_candidate)
                thread2.join(30)
                self.assertEqual(box2.get('result'), 'applied')
                new_pid = origin._active.process.pid
                self.assertNotEqual(new_pid, old_pid)

                probe_opens = [
                    entry[2] for entry in list(log)
                    if entry[0] == 'open' and entry[1] == new_pid]
                self.assertEqual(probe_opens, [('backup', 30), ('backup', 31)])

                # Later playback on the same original address reopens backup
                # and gets the correct bytes.
                mark = len(list(log))
                conn, resp = _raw_get(
                    host, port, BUNDLE, {'Range': 'bytes=37-44'})
                self.assertEqual(resp.status, 206)
                self.assertEqual(resp.getheader('Content-Range'),
                                 'bytes 37-44/78')
                self.assertEqual(resp.read(), SECOND[:8])
                conn.close()
                playback_opens = [
                    entry[2] for entry in list(log)[mark:]
                    if entry[0] == 'open' and entry[1] == new_pid]
                self.assertEqual(playback_opens, [('backup', 31)])
            finally:
                origin.close()
        finally:
            shutil.rmtree(lock_dir, ignore_errors=True)

    def test_all_candidates_paused_gives_503_without_opens_and_playlist_stays(self):
        h = self.harness
        log = h.log()
        origin = h.origin(
            V1_REPLICAS, AcceptanceOpener(dict(V1_STORE), log),
            managed=('primary', 'backup'), probe_timeout=15)
        try:
            host, port = origin.address
            pid = origin._active.process.pid
            self.assertEqual(origin.pause_replica('primary'), 'drained')
            self.assertEqual(origin.pause_replica('backup'), 'drained')

            # Playlist is served without touching any replica.
            conn, resp = _raw_get(host, port, '/clips/clip-m/index.m3u8')
            playlist = resp.read()
            conn.close()
            self.assertEqual(resp.status, 200)
            self.assertIn(b'#EXT-X-BYTERANGE:37@0', playlist)
            self.assertIn(b'#EXT-X-BYTERANGE:41@37', playlist)

            # Invalid Range is rejected before any replica attempt.
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=78-'})
            self.assertEqual(resp.status, 416)
            self.assertEqual(resp.getheader('Content-Range'), 'bytes */78')
            conn.close()

            # Every candidate of the first segment is paused: 503 and no
            # open_segment call in the worker.
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=0-3'})
            self.assertEqual(resp.status, 503)
            self.assertEqual(resp.read(),
                             b'clip replica under maintenance\n')
            conn.close()
            self.assertEqual(
                [e for e in list(log) if e[0] == 'open' and e[1] == pid],
                [])

            # Resuming both names restores the original 206 delivery.
            self.assertIsNone(origin.resume_replica('primary'))
            self.assertIsNone(origin.resume_replica('backup'))
            time.sleep(0.3)
            conn, resp = _raw_get(
                host, port, BUNDLE, {'Range': 'bytes=0-3'})
            self.assertEqual(resp.status, 206)
            self.assertEqual(resp.getheader('Content-Range'),
                             'bytes 0-3/78')
            self.assertEqual(resp.read(), FIRST[0:4])
            conn.close()
        finally:
            origin.close()

    def test_resume_reaches_worker_already_draining_its_held_connection(self):
        h = self.harness
        log = h.log()
        # Park one cross-segment connection at the FIRST segment's primary
        # exit; after release it must decide the second segment's replica with
        # the maintenance state that is current at that later attempt.
        gate_first = ExitGate(h.manager, once=False, armed=True)
        old_opener = AcceptanceOpener(
            dict(V1_STORE), log,
            exit_gates={('primary', 10): gate_first})
        origin = h.origin(V1_REPLICAS, old_opener,
                          managed=('primary',), probe_timeout=15)
        try:
            host, port = origin.address
            old_pid = origin._active.process.pid

            conn = _send_request(
                host, port, BUNDLE, {'Range': 'bytes=33-44'})
            self.assertTrue(_wait_exit(log, ('primary', 10), old_pid))
            gate_first.wait_entered()
            self.assertTrue(_wait_count(origin, 'primary', 1))
            self.assertEqual(origin.pause_replica('primary'), 'draining')

            # Switch succeeds via backup-only probe while the old generation
            # is told to drain but keeps the parked connection.
            candidate = AcceptanceOpener(dict(V2_STORE), log)
            thread, box = _reload_in_thread(origin, V2_REPLICAS, candidate)
            thread.join(30)
            self.assertEqual(box.get('result'), 'applied')
            new_pid = origin._active.process.pid
            self.assertNotEqual(new_pid, old_pid)
            self.assertTrue(origin._draining)

            # Resume AFTER the drain command was delivered: the push must still
            # be applied by the draining worker's control reader.
            self.assertIsNone(origin.resume_replica('primary'))
            time.sleep(0.4)

            mark = len(list(log))
            gate_first.release()
            response = conn.getresponse()
            body = response.read()
            conn.close()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader('Content-Range'),
                             'bytes 33-44/78')
            self.assertEqual(body, FIRST[33:37] + SECOND[:8])

            # The second-segment attempt in the old draining worker admitted
            # primary again (state arrived after drain), rather than falling
            # back to its backup.
            later_opens = [
                entry[2] for entry in list(log)[mark:]
                if entry[0] == 'open' and entry[1] == old_pid]
            self.assertIn(('primary', 11), later_opens)
            self.assertNotIn(('backup', 31), later_opens)
        finally:
            origin.close()


if __name__ == '__main__':
    unittest.main()
