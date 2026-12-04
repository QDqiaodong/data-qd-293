"""Publish a bounded live subtitle playlist and keep its recently retired references."""
import hashlib
import itertools
import multiprocessing
import os
import pickle
import re
import select
import shutil
import socket
import socketserver
import struct
import sys
import tempfile
import threading
import time
import weakref
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from urllib.parse import urlsplit


class CapacityExceeded(Exception):
    pass


_TRACK_NAME = re.compile(r'[a-z0-9-]{1,16}\Z')
_CLIP_NAME = re.compile(r'[a-z0-9-]{1,32}\Z')
_SHA256_HEX = re.compile(r'[0-9a-f]{64}\Z')
_MAX_NUMBER = 10 ** 20 - 1
_STOP_MAX = 10 ** 20
_MAX_CLIP_SEGMENTS = 128
_MAX_CLIP_SEGMENT_BYTES = 1048576
_MAX_CLIP_BYTES = 67108864
_READ_CHUNK = 65536

_MANIFEST_FIELDS = frozenset(
    ('clip_id', 'duration', 'first', 'discontinuity_sequence', 'segments'))
_MANIFEST_SEGMENT_FIELDS = frozenset(('sequence', 'length', 'sha256', 'discontinuity'))


@dataclass(frozen=True)
class Segment:
    sequence: int
    payload: bytes
    discontinuity: bool


@dataclass(frozen=True)
class _PublishedSlot:
    sequence: int
    epoch: int
    source: bytes
    translations: dict  # track -> (epoch, payload)
    discontinuity: bool


class Feed:
    def __init__(self, *, window, grace, duration, byte_limit):
        if (any(type(v) is not int or v < 1 for v in (window, duration, byte_limit))
                or type(grace) is not int or grace < 0):
            raise ValueError('invalid feed limits')
        self._window, self._grace, self._duration, self._limit = window, grace, duration, byte_limit
        self._segments = deque()
        self._size = self._next = self._previous_breaks = 0
        self._lock = Lock()

    def publish(self, payload, *, discontinuity=False):
        if not isinstance(payload, bytes) or not payload.startswith((b'WEBVTT\n', b'WEBVTT\r\n')):
            raise ValueError('expected complete WebVTT bytes')
        with self._lock:
            retiring = self._segments[0] if len(self._segments) == self._window + self._grace else None
            size = self._size + len(payload) - (len(retiring.payload) if retiring else 0)
            if size > self._limit:
                raise CapacityExceeded('retained segments exceed the byte limit')
            if retiring:
                self._segments.popleft()
                self._previous_breaks += retiring.discontinuity
            seq = self._next
            self._next += 1
            self._segments.append(Segment(seq, payload, bool(discontinuity)))
            self._size = size
            return seq

    def playlist(self):
        with self._lock:
            retained = tuple(self._segments)
            previous = self._previous_breaks
        hidden = max(0, len(retained) - self._window)
        visible = retained[hidden:]
        previous += sum(segment.discontinuity for segment in retained[:hidden])
        lines = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-TARGETDURATION:{self._duration}',
                 f'#EXT-X-MEDIA-SEQUENCE:{visible[0].sequence if visible else 0}',
                 f'#EXT-X-DISCONTINUITY-SEQUENCE:{previous}']
        for segment in visible:
            if segment.discontinuity:
                lines.append('#EXT-X-DISCONTINUITY')
            lines.extend((f'#EXTINF:{self._duration},', f'/segments/{segment.sequence}.vtt'))
        return ('\n'.join(lines) + '\n').encode('ascii')

    def segment(self, sequence):
        with self._lock:
            if self._segments:
                offset = sequence - self._segments[0].sequence
                if 0 <= offset < len(self._segments):
                    return self._segments[offset].payload
        return None

    def freeze_clip(self, clip_id, first, stop):
        """Capture ``[first, stop)`` from one consistent retention view.

        The returned directory is plain JSON-safe data and is independent of
        the live feed afterwards.  Nothing about the feed (sequence numbers,
        playlist or retention) changes.
        """
        if not isinstance(clip_id, str) or _CLIP_NAME.fullmatch(clip_id) is None:
            raise ValueError('invalid clip id')
        _bounded_int(first, 0, _MAX_NUMBER)
        _bounded_int(stop, 0, _STOP_MAX)
        count = stop - first
        if count < 1 or count > _MAX_CLIP_SEGMENTS:
            raise ValueError('clip range must hold 1 to 128 segments')
        if first + count - 1 > _MAX_NUMBER:
            raise ValueError('clip range exceeds the sequence range')
        with self._lock:
            retained = tuple(self._segments)
            previous_breaks = self._previous_breaks
        if not retained:
            raise ValueError('clip range is outside live retention')
        base = retained[0].sequence
        start = first - base
        if start < 0 or start + count > len(retained):
            raise ValueError('clip range is outside live retention')
        captured = retained[start:start + count]
        discontinuity_sequence = previous_breaks + sum(
            segment.discontinuity for segment in retained[:start])
        segments = []
        total = 0
        for segment in captured:
            length = len(segment.payload)
            if length > _MAX_CLIP_SEGMENT_BYTES:
                raise ValueError('clip segment exceeds the byte limit')
            total += length
            segments.append({
                'sequence': segment.sequence,
                'length': length,
                'sha256': hashlib.sha256(segment.payload).hexdigest(),
                'discontinuity': bool(segment.discontinuity),
            })
        if total > _MAX_CLIP_BYTES:
            raise ValueError('clip exceeds the byte view limit')
        return {
            'clip_id': clip_id,
            'duration': self._duration,
            'first': first,
            'discontinuity_sequence': discontinuity_sequence,
            'segments': segments,
        }

    def freeze_edit(self, clip_id, spans):
        """Freeze an edited selection of live segments as one film order.

        ``spans`` holds 1 to 128 half-open live-sequence ranges.  Their
        expansions may overlap, repeat or lie in any order; every expanded
        position becomes one film position, and duplicates are charged again
        to both the position and byte limits.  All selected segments come
        from one retention view, so grace slots are usable even though they
        are no longer listed.

        The result is plain JSON-safe data: ``manifest`` uses the same fields
        as :meth:`freeze_clip` (film positions numbered from zero) and can be
        handed to :func:`clip_handler` unchanged once the film has been fully
        exported.  ``source_sequences`` names the live sequence behind each
        film position, in film order.  A discontinuity is carried from the
        selected source segment itself and is added after the first position
        whenever the source sequence does not continue the previous one.
        """
        if not isinstance(clip_id, str) or _CLIP_NAME.fullmatch(clip_id) is None:
            raise ValueError('invalid clip id')
        if not isinstance(spans, (list, tuple)) or not 1 <= len(spans) <= _MAX_CLIP_SEGMENTS:
            raise ValueError('spans must hold 1 to 128 ranges')
        ranges = []
        positions = 0
        for span in spans:
            if not isinstance(span, (list, tuple)) or len(span) != 2:
                raise ValueError('each span must be a (first, stop) pair')
            first, stop = span
            _bounded_int(first, 0, _MAX_NUMBER)
            _bounded_int(stop, 0, _STOP_MAX)
            count = stop - first
            if count < 1 or count > _MAX_CLIP_SEGMENTS:
                raise ValueError('edit range must hold 1 to 128 segments')
            if first + count - 1 > _MAX_NUMBER:
                raise ValueError('edit range exceeds the sequence range')
            positions += count
            if positions > _MAX_CLIP_SEGMENTS:
                raise ValueError('edit expands to more than 128 film positions')
            ranges.append((first, count))

        with self._lock:
            retained = tuple(self._segments)
        if not retained:
            raise ValueError('edit range is outside live retention')
        base = retained[0].sequence

        source_sequences = []
        details = {}
        total = 0
        for first, count in ranges:
            start = first - base
            if start < 0 or start + count > len(retained):
                raise ValueError('edit range is outside live retention')
            for offset in range(count):
                segment = retained[start + offset]
                source = segment.sequence
                length = len(segment.payload)
                if length > _MAX_CLIP_SEGMENT_BYTES:
                    raise ValueError('edit segment exceeds the byte limit')
                total += length
                if total > _MAX_CLIP_BYTES:
                    raise ValueError('edit exceeds the byte view limit')
                source_sequences.append(source)
                if source not in details:
                    details[source] = (length, hashlib.sha256(
                        segment.payload).hexdigest(), bool(segment.discontinuity))

        segments = []
        previous = None
        for index, source in enumerate(source_sequences):
            length, sha256, carried = details[source]
            spliced = previous is not None and source != previous + 1
            segments.append({
                'sequence': index,
                'length': length,
                'sha256': sha256,
                'discontinuity': bool(carried or spliced),
            })
            previous = source
        manifest = {
            'clip_id': clip_id,
            'duration': self._duration,
            'first': 0,
            'discontinuity_sequence': 0,
            'segments': segments,
        }
        return {'manifest': manifest, 'source_sequences': source_sequences}


def handler(feed):
    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == '/live.m3u8':
                status, media, body = 200, 'application/vnd.apple.mpegurl', feed.playlist()
            else:
                seq = path.removeprefix('/segments/').removesuffix('.vtt')
                body = None
                if seq.isascii() and seq.isdecimal() and len(seq) <= 20 and path == f'/segments/{seq}.vtt':
                    body = feed.segment(int(seq))
                if body is None:
                    status, media, body = 404, 'text/plain', b'unknown subtitle segment\n'
                else:
                    status, media = 200, 'text/vtt'
            self.send_response(status)
            self.send_header('Content-Type', media)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    return Origin


def _bounded_int(value, low, high):
    # bool is a subclass of int; the feed parameters must be genuine integers.
    if type(value) is not int or not low <= value <= high:
        raise ValueError('integer parameter out of range')
    return value


def _check_track(name):
    if not isinstance(name, str) or _TRACK_NAME.fullmatch(name) is None:
        raise ValueError('invalid track name')
    return name


def _check_vtt(payload, max_segment_bytes):
    if not isinstance(payload, bytes) or not payload.startswith((b'WEBVTT\n', b'WEBVTT\r\n')):
        raise ValueError('expected complete WebVTT bytes')
    if len(payload) > max_segment_bytes:
        raise ValueError('segment exceeds the per-segment byte limit')


class MultilingualFeed:
    """One video timeline carrying a source subtitle track and staged translations.

    Translation teams stage payloads ahead of the broadcaster's sealing order.
    A seal publishes the source and every matching translation into one time
    slot.  All retained payloads share a single byte budget; a fallback
    reference serves the source bytes directly instead of storing a copy.
    """

    def __init__(self, source, translations, *, window, grace, duration, byte_limit,
                 max_segment_bytes, lookahead):
        self._source = _check_track(source)
        if not isinstance(translations, (list, tuple)) or not 1 <= len(translations) <= 7:
            raise ValueError('translations must hold 1 to 7 track names')
        names = [_check_track(name) for name in translations]
        if len(set(names)) != len(names) or source in names:
            raise ValueError('translation tracks must be distinct and differ from the source')
        self._translations = tuple(names)
        _bounded_int(window, 1, 128)
        _bounded_int(grace, 0, 128)
        _bounded_int(duration, 1, 60)
        _bounded_int(lookahead, 2, 16)
        _bounded_int(max_segment_bytes, 1, 1048576)
        _bounded_int(byte_limit, 1, 67108864)
        if max_segment_bytes > byte_limit:
            raise ValueError('per-segment byte limit may not exceed the global byte limit')
        self._window = window
        self._grace = grace
        self._duration = duration
        self._lookahead = lookahead
        self._limit = byte_limit
        self._max_segment_bytes = max_segment_bytes
        self._published = deque()          # _PublishedSlot in seal order
        self._staging = {}                 # (track, sequence) -> (epoch, payload)
        self._next_seal = 0
        self._epoch = 0
        self._previous_breaks = 0
        self._size = 0
        self._lock = Lock()

    # ------------------------------------------------------------- internals
    def _retain_limit(self):
        return self._window + self._grace

    @staticmethod
    def _total(published, staging):
        total = sum(len(slot.source)
                    + sum(len(item[1]) for item in slot.translations.values())
                    for slot in published)
        return total + sum(len(value[1]) for value in staging.values())

    def _recall_order(self, entries):
        """Farthest future slot first; ties order track names ascending."""
        return sorted(entries, key=lambda item: (-item[0][1], item[0][0]))

    @staticmethod
    def _recall_prefix(entries, overflow):
        """Minimum recall-order prefix that frees at least overflow bytes."""
        recalled = []
        freed = 0
        for entry in entries:
            if freed >= overflow:
                break
            recalled.append(entry)
            freed += len(entry[1][1])
        return recalled, freed

    def bytes_in_use(self):
        with self._lock:
            return self._size

    # ---------------------------------------------------------------- staging
    def stage(self, track, sequence, epoch, payload):
        if track not in self._translations:
            raise ValueError('unknown translation track')
        _bounded_int(sequence, 0, _MAX_NUMBER)
        _bounded_int(epoch, 0, _MAX_NUMBER)
        _check_vtt(payload, self._max_segment_bytes)
        with self._lock:
            if sequence < self._next_seal or any(slot.sequence == sequence
                                                  for slot in self._published):
                return ('stale', ())
            if sequence > self._next_seal + self._lookahead - 1:
                raise ValueError('sequence is beyond the staging lookahead window')
            if epoch < self._epoch:
                return ('stale', ())
            if epoch > self._epoch + 1:
                raise ValueError('staged epoch may only match the current or next epoch')

            key = (track, sequence)
            existing = self._staging.get(key)
            if existing is not None:
                old_epoch, old_payload = existing
                if epoch < old_epoch:
                    return ('stale', ())
                if epoch == old_epoch:
                    if payload == old_payload:
                        return ('accepted', ())
                    raise ValueError('conflicting payload for an already staged slot')

            trial = dict(self._staging)
            if existing is not None:
                del trial[key]
            trial[key] = (epoch, payload)
            trial_size = self._total(self._published, trial)

            if sequence == self._next_seal:
                # A current delivery must be admitted; only true future drafts
                # (later time slots) can be recalled to make room.
                futures = self._recall_order(
                    [(k, v) for k, v in trial.items() if k[1] > self._next_seal])
                overflow = trial_size - self._limit
                recalled, freed = (self._recall_prefix(futures, overflow)
                                   if overflow > 0 else ([], 0))
                if trial_size - freed > self._limit:
                    return ('capacity', ())
                for recalled_key, _ in recalled:
                    del trial[recalled_key]
                result = tuple(k + (v[0],) for k, v in recalled)
            else:
                # Future drafts can never displace anything else.
                if trial_size > self._limit:
                    return ('capacity', ())
                credit = sum(self._max_segment_bytes - len(value[1])
                             for (staged_track, staged_seq), value in trial.items()
                             if staged_seq == self._next_seal)
                if trial_size + credit > self._limit:
                    return ('deferred', ())
                result = ()

            self._staging = trial
            self._size = self._total(self._published, self._staging)
            return ('accepted', result)

    # ----------------------------------------------------------------- sealing
    def seal(self, sequence, epoch, source_payload):
        _bounded_int(sequence, 0, _MAX_NUMBER)
        _bounded_int(epoch, 0, _MAX_NUMBER)
        _check_vtt(source_payload, self._max_segment_bytes)
        with self._lock:
            if sequence != self._next_seal:
                raise ValueError('only the next pending sequence may be sealed')
            if not self._published and epoch != 0:
                raise ValueError('the first sealed slot must use epoch 0')
            if epoch not in (self._epoch, self._epoch + 1):
                raise ValueError('epoch must match the current epoch or advance it by one')

            matching = {}
            for track in self._translations:
                staged = self._staging.get((track, sequence))
                if staged is not None and staged[0] == epoch:
                    matching[track] = staged

            trial_published = deque(self._published)
            trial_staging = dict(self._staging)

            # Retire the oldest slots beyond window + grace once the new slot lands.
            expired = []
            while len(trial_published) >= self._retain_limit():
                expired.append(trial_published.popleft())

            # Advancing the epoch invalidates staged work that can never seal.
            if epoch > self._epoch:
                for key in [key for key, value in trial_staging.items() if value[0] < epoch]:
                    del trial_staging[key]
            # Anything still staged for the slot being sealed can never seal later.
            for track in self._translations:
                trial_staging.pop((track, sequence), None)

            discontinuity = bool(self._published and epoch > self._published[-1].epoch)
            incoming = len(source_payload) + sum(len(value[1]) for value in matching.values())
            trial_size = self._total(trial_published, trial_staging) + incoming

            futures = self._recall_order(
                [(k, v) for k, v in trial_staging.items() if k[1] > sequence])
            overflow = trial_size - self._limit
            recalled, freed = (self._recall_prefix(futures, overflow)
                               if overflow > 0 else ([], 0))
            if trial_size - freed > self._limit:
                raise CapacityExceeded('retained segments exceed the byte limit')

            for recalled_key, _ in recalled:
                del trial_staging[recalled_key]
            trial_published.append(_PublishedSlot(
                sequence, epoch, source_payload, dict(matching), discontinuity))

            self._published = trial_published
            self._staging = trial_staging
            self._next_seal = sequence + 1
            self._epoch = epoch
            self._previous_breaks += sum(1 for slot in expired if slot.discontinuity)
            self._size = self._total(self._published, self._staging)
            return (sequence, tuple(k + (v[0],) for k, v in recalled))

    # ---------------------------------------------------------------- playback
    def _view(self):
        with self._lock:
            retained = tuple(self._published)
            previous_breaks = self._previous_breaks
        hidden = max(0, len(retained) - self._window)
        visible = retained[hidden:]
        previous_breaks += sum(1 for slot in retained[:hidden] if slot.discontinuity)
        return retained, visible, previous_breaks

    def playlist(self, track, mode):
        if track != self._source and track not in self._translations:
            return None
        if mode not in ('native', 'fallback'):
            return None
        if mode == 'fallback' and track == self._source:
            return None
        _retained, visible, previous_breaks = self._view()
        lines = ['#EXTM3U', '#EXT-X-VERSION:7', f'#EXT-X-TARGETDURATION:{self._duration}',
                 f'#EXT-X-MEDIA-SEQUENCE:{visible[0].sequence if visible else 0}',
                 f'#EXT-X-DISCONTINUITY-SEQUENCE:{previous_breaks}']
        for slot in visible:
            if slot.discontinuity:
                lines.append('#EXT-X-DISCONTINUITY')
            lines.append(f'#EXTINF:{self._duration},')
            if (mode == 'native' and track != self._source
                    and track not in slot.translations):
                lines.append('#EXT-X-GAP')
            lines.append(f'/tracks/{track}/{mode}/segments/{slot.sequence}.vtt')
        return ('\n'.join(lines) + '\n').encode('ascii')

    def segment(self, track, mode, sequence):
        if track != self._source and track not in self._translations:
            return None
        if mode not in ('native', 'fallback'):
            return None
        if mode == 'fallback' and track == self._source:
            return None
        with self._lock:
            for slot in self._published:
                if slot.sequence != sequence:
                    continue
                if track == self._source:
                    return slot.source
                translated = slot.translations.get(track)
                if mode == 'native':
                    return translated[1] if translated is not None else None
                return translated[1] if translated is not None else slot.source
        return None


def multilingual_handler(feed):
    class MultilingualOrigin(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            playlist_match = re.fullmatch(r'/tracks/([^/]+)/([^/]+)/live\.m3u8', path)
            segment_match = re.fullmatch(
                r'/tracks/([^/]+)/([^/]+)/segments/(\d+)\.vtt', path)
            if playlist_match:
                body = feed.playlist(playlist_match.group(1), playlist_match.group(2))
                if body is not None:
                    status, media = 200, 'application/vnd.apple.mpegurl'
                else:
                    status, media, body = 404, 'text/plain', b'unknown subtitle track or mode\n'
            elif segment_match:
                body = feed.segment(segment_match.group(1), segment_match.group(2),
                                    int(segment_match.group(3)))
                if body is not None:
                    status, media = 200, 'text/vtt'
                else:
                    status, media, body = 404, 'text/plain', b'unknown subtitle segment\n'
            else:
                status, media, body = 404, 'text/plain', b'unknown subtitle segment\n'
            self.send_response(status)
            self.send_header('Content-Type', media)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    return MultilingualOrigin


# --------------------------------------------------------------------- clips
def _manifest_directory(manifest):
    """Validate a frozen clip directory and return a private immutable copy."""
    if not isinstance(manifest, dict) or set(manifest) != _MANIFEST_FIELDS:
        raise ValueError('invalid clip manifest fields')
    clip_id = manifest['clip_id']
    if not isinstance(clip_id, str) or _CLIP_NAME.fullmatch(clip_id) is None:
        raise ValueError('invalid clip id')
    duration = _bounded_int(manifest['duration'], 1, _MAX_NUMBER)
    first = _bounded_int(manifest['first'], 0, _MAX_NUMBER)
    previous_breaks = _bounded_int(manifest['discontinuity_sequence'], 0, _MAX_NUMBER)
    raw_segments = manifest['segments']
    if not isinstance(raw_segments, (list, tuple)) or not 1 <= len(raw_segments) <= _MAX_CLIP_SEGMENTS:
        raise ValueError('clip manifest must hold 1 to 128 segments')
    segments = []
    total = 0
    for index, raw in enumerate(raw_segments):
        if not isinstance(raw, dict) or set(raw) != _MANIFEST_SEGMENT_FIELDS:
            raise ValueError('invalid clip segment fields')
        sequence = raw['sequence']
        if type(sequence) is not int or sequence != first + index:
            raise ValueError('clip segment sequences must follow the first sequence')
        if sequence > _MAX_NUMBER:
            raise ValueError('clip segment sequence out of range')
        length = raw['length']
        if type(length) is not int or not 7 <= length <= _MAX_CLIP_SEGMENT_BYTES:
            raise ValueError('invalid clip segment length')
        sha256 = raw['sha256']
        if not isinstance(sha256, str) or _SHA256_HEX.fullmatch(sha256) is None:
            raise ValueError('invalid clip segment digest')
        discontinuity = raw['discontinuity']
        if type(discontinuity) is not bool:
            raise ValueError('invalid clip segment discontinuity flag')
        total += length
        if total > _MAX_CLIP_BYTES:
            raise ValueError('clip exceeds the byte view limit')
        segments.append((sequence, length, sha256, discontinuity))
    return clip_id, duration, first, previous_breaks, tuple(segments), total


def _replica_plan(segments, replicas):
    """Validate the per-segment replica mapping and freeze a private copy."""
    if not isinstance(replicas, dict):
        raise ValueError('replicas must be a dictionary')
    expected = {segment[0] for segment in segments}
    keys = set()
    for key in replicas:
        if type(key) is not int:
            raise ValueError('replica keys must be segment sequence integers')
        keys.add(key)
    if keys != expected:
        raise ValueError('replicas must cover every clip sequence exactly')
    plan = {}
    for sequence, _length, _sha, _flag in segments:
        choices = replicas[sequence]
        if not isinstance(choices, (list, tuple)) or not 1 <= len(choices) <= 2:
            raise ValueError('each clip segment needs one or two replicas')
        frozen = []
        names = set()
        for choice in choices:
            if not isinstance(choice, (list, tuple)) or len(choice) != 2:
                raise ValueError('invalid replica reference')
            name, local = choice
            if not isinstance(name, str) or _CLIP_NAME.fullmatch(name) is None:
                raise ValueError('invalid replica name')
            if name in names:
                raise ValueError('replica names must be distinct within a segment')
            names.add(name)
            frozen.append((name, _bounded_int(local, 0, _MAX_NUMBER)))
        plan[sequence] = tuple(frozen)
    return plan


def _run_replica_attempt(name, local, length, sha256, low, high, open_segment):
    """Run one replica attempt and return its verified overlap bytes.

    The whole segment is read and checked for length and SHA-256 before any
    overlap byte is returned; bytes from one replica are never concatenated
    with another.  The reader context is always exited (and its close errors
    swallowed) once the read/verify phase finishes, including when the exit
    itself blocks under a test control point.  Returns ``None`` when the
    attempt fails for any expected reason.
    """
    buffer = bytearray(high - low)
    try:
        manager = open_segment(name, local)
        reader = manager.__enter__()
        try:
            digest = hashlib.sha256()
            position = 0
            while position < length:
                chunk = reader.read(min(_READ_CHUNK, length - position))
                if not chunk or len(chunk) > length - position:
                    raise ValueError
                digest.update(chunk)
                inside_low = max(low, position)
                inside_high = min(high, position + len(chunk))
                if inside_low < inside_high:
                    buffer[inside_low - low:inside_high - low] = \
                        chunk[inside_low - position:inside_high - position]
                position += len(chunk)
            if reader.read(1):
                raise ValueError
            if digest.hexdigest() != sha256:
                raise ValueError
        finally:
            # Release the reader for every attempt; a close failure
            # must not invalidate already-verified bytes.
            try:
                manager.__exit__(None, None, None)
            except Exception:
                pass
    except (OSError, ValueError, TypeError):
        return None
    return bytes(buffer)


def fetch_segment_with_status(sequence, length, sha256, low, high, plan,
                              open_segment, maintenance=None):
    """Verify a segment from ordered replicas with maintenance admission.

    Returns ``(body, maintenance_skipped)``.  ``body`` is the overlap bytes
    of the first fully verified replica or ``None`` when every candidate
    failed.  ``maintenance_skipped`` is true when at least one ordered
    candidate was refused by replica maintenance *before* its
    ``open_segment`` call (and no replica delivered).  Admission and the
    attempt lifetime are reported to ``maintenance`` so the service can tell
    when a paused replica's last attempt has actually ended.
    """
    skipped_any = False
    for name, local in plan[sequence]:
        if maintenance is not None and not maintenance.before_attempt(name):
            # Maintenance closed new admission for this replica name; the
            # attempt is never opened and the remaining order is tried.
            skipped_any = True
            continue
        if maintenance is not None:
            maintenance.attempt_started(name)
        try:
            body = _run_replica_attempt(
                name, local, length, sha256, low, high, open_segment)
        finally:
            if maintenance is not None:
                # The attempt boundary is the context exit (or a failed
                # open/enter); _run_replica_attempt only returns after that.
                maintenance.attempt_finished(name)
        if body is not None:
            return body, skipped_any
    return None, skipped_any


def fetch_segment(sequence, length, sha256, low, high, plan, open_segment,
                  maintenance=None):
    """Fully verify a segment from one replica; return its overlap bytes.

    ``low``/``high`` are segment-relative, end-exclusive.  Every replica
    attempt is verified from scratch; bytes from different replicas are
    never concatenated.  Returns ``None`` when every replica fails.
    """
    body, _skipped = fetch_segment_with_status(
        sequence, length, sha256, low, high, plan, open_segment, maintenance)
    return body


def clip_layout(segments):
    """Return (offsets, total) for a validated clip's segments."""
    offsets = []
    offset = 0
    for _sequence, length, _sha, _flag in segments:
        offsets.append(offset)
        offset += length
    return offsets, offset


def clip_playlist(clip_id, duration, first, previous_breaks, segments, offsets):
    lines = ['#EXTM3U', '#EXT-X-VERSION:4', '#EXT-X-PLAYLIST-TYPE:VOD',
             f'#EXT-X-TARGETDURATION:{duration}',
             f'#EXT-X-MEDIA-SEQUENCE:{first}',
             f'#EXT-X-DISCONTINUITY-SEQUENCE:{previous_breaks}']
    for index, (_sequence, length, _sha, discontinuity) in enumerate(segments):
        if discontinuity:
            lines.append('#EXT-X-DISCONTINUITY')
        lines.append(f'#EXTINF:{duration},')
        lines.append(f'#EXT-X-BYTERANGE:{length}@{offsets[index]}')
        lines.append(f'/clips/{clip_id}/bundle.vtt')
    lines.append('#EXT-X-ENDLIST')
    return ('\n'.join(lines) + '\n').encode('ascii')


def clip_handler(manifest, replicas, open_segment, *, maintenance=None):
    """Build a handler serving one archived subtitle clip from fixed replicas.

    ``open_segment(replica_name, local_sequence)`` must return a context
    manager yielding a binary reader positioned at the start of the replica.

    When ``maintenance`` is a worker-side replica gate (used by
    :class:`RollingClipOrigin`), paused replica names are skipped before
    their open call and a first segment that only failed because candidates
    were skipped is answered with ``503`` instead of ``502``.  Without it the
    handler keeps the original behaviour exactly.
    """
    clip_id, duration, first, previous_breaks, segments, total = \
        _manifest_directory(manifest)
    plan = _replica_plan(segments, replicas)
    if not callable(open_segment):
        raise ValueError('open_segment must be callable')
    # Freeze the replica references so later mutation of the caller's mapping
    # cannot change what this handler serves.
    plan = {sequence: tuple(choices) for sequence, choices in plan.items()}

    offsets, total = clip_layout(segments)
    playlist = clip_playlist(clip_id, duration, first, previous_breaks,
                             segments, offsets)

    index_path = f'/clips/{clip_id}/index.m3u8'
    bundle_path = f'/clips/{clip_id}/bundle.vtt'

    def fetch(sequence, length, sha256, low, high):
        return fetch_segment_with_status(
            sequence, length, sha256, low, high, plan, open_segment,
            maintenance)

    class ClipOrigin(BaseHTTPRequestHandler):
        def _plain(self, status, body, extra=()):
            self.send_response(status)
            self.send_header('Content-Type', 'text/plain')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            for name, value in extra:
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        def _range(self):
            """Return (start, end, ranged) or None for an unsatisfiable request."""
            headers = self.headers.get_all('Range') or []
            if not headers:
                return 0, total - 1, False
            if len(headers) != 1:
                return None
            match = re.fullmatch(r'bytes=([0-9]+)-([0-9]*)',
                                 headers[0].strip(), re.IGNORECASE)
            if match is None:
                return None
            start = int(match.group(1))
            end_text = match.group(2)
            if start > total - 1:
                return None
            end = total - 1 if end_text == '' else int(end_text)
            if end < start:
                return None
            return start, min(end, total - 1), True

        def do_GET(self):
            path = urlsplit(self.path).path
            if path == index_path:
                self.send_response(200)
                self.send_header('Content-Type', 'application/vnd.apple.mpegurl')
                self.send_header('Content-Length', str(len(playlist)))
                self.send_header('Cache-Control', 'no-store')
                self.end_headers()
                self.wfile.write(playlist)
                return
            if path != bundle_path:
                self._plain(404, b'unknown clip resource\n')
                return

            requested = self._range()
            if requested is None:
                self._plain(416, b'range not satisfiable\n',
                            (('Content-Range', f'bytes */{total}'),))
                return
            start, end, ranged = requested

            hits = [(index, sequence, length, sha)
                    for index, (sequence, length, sha, _flag)
                    in enumerate(segments)
                    if offsets[index] <= end and offsets[index] + length - 1 >= start]
            first_hit = hits[0]
            index, sequence, length, sha = first_hit
            segment_start = offsets[index]
            low = max(start, segment_start) - segment_start
            high = min(end, segment_start + length - 1) - segment_start + 1
            body, maintenance_skipped = fetch(sequence, length, sha, low, high)
            if body is None:
                if maintenance_skipped:
                    # Every candidate for the first segment was refused by
                    # replica maintenance (or the allowed ones failed too,
                    # but at least one was skipped): the player may retry
                    # after maintenance ends.
                    self._plain(503, b'clip replica under maintenance\n',
                                (('Retry-After', '1'),))
                else:
                    self._plain(502, b'clip segment unavailable\n')
                return

            self.send_response(206 if ranged else 200)
            self.send_header('Content-Type', 'text/vtt')
            self.send_header('Content-Length', str(end - start + 1))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Accept-Ranges', 'bytes')
            if ranged:
                self.send_header('Content-Range',
                                 f'bytes {start}-{end}/{total}')
            self.end_headers()
            try:
                self.wfile.write(body)
                for index, sequence, length, sha in hits[1:]:
                    segment_start = offsets[index]
                    low = max(start, segment_start) - segment_start
                    high = min(end, segment_start + length - 1) - segment_start + 1
                    body, _skipped = fetch(sequence, length, sha, low, high)
                    if body is None:
                        # Successful headers are already out; stop short rather
                        # than emit bytes from an unverified (or skipped)
                        # segment.  The player sees fewer bytes than the
                        # promised Content-Length and retries the range.
                        self.close_connection = True
                        return
                    self.wfile.write(body)
            except OSError:
                self.close_connection = True
                return

        def log_message(self, fmt, *args):
            pass

    return ClipOrigin


# --------------------------------------------------------------- edit export
_EDIT_CHUNK = 65536
_EDIT_MANIFEST_FIELDS = frozenset(('manifest', 'source_sequences'))


def _edit_directory(edit):
    """Validate a frozen edit directory and return its immutable plan.

    The plan is ``(clip_id, duration, segments, sources, offsets, total,
    by_source)``.  ``segments`` has the validated manifest-segment shape,
    ``sources`` maps every film position to its live sequence and
    ``by_source`` maps each distinct live sequence to its length, SHA-256 and
    the film spans that carry it.
    """
    if not isinstance(edit, dict) or set(edit) != _EDIT_MANIFEST_FIELDS:
        raise ValueError('invalid edit directory fields')
    manifest = edit['manifest']
    clip_id, duration, first, previous_breaks, segments, total = \
        _manifest_directory(manifest)
    if first != 0 or previous_breaks != 0:
        raise ValueError('an edit must start at film position zero')
    sources = edit['source_sequences']
    if not isinstance(sources, (list, tuple)) or len(sources) != len(segments):
        raise ValueError('source_sequences must cover every film position')
    checked = []
    for index, source in enumerate(sources):
        checked.append(_bounded_int(source, 0, _MAX_NUMBER))
        if type(segments[index][3]) is not bool:
            raise ValueError('invalid edit discontinuity flag')
    _check_edit_breaks(checked, segments)
    offsets, layout_total = clip_layout(segments)
    if layout_total != total:
        raise ValueError('edit byte view is inconsistent')
    # A repeated live sequence must always stand for identical film bytes; a
    # later position may not silently choose different content for it.
    by_source = {}
    for index, source in enumerate(checked):
        _sequence, length, sha256, _flag = segments[index]
        entry = by_source.get(source)
        if entry is None:
            entry = by_source[source] = {
                'length': length, 'sha256': sha256, 'spans': []}
        elif (length, sha256) != (entry['length'], entry['sha256']):
            raise ValueError('one live sequence maps to conflicting film bytes')
        entry['spans'].append((offsets[index], length))
    return (clip_id, duration, segments, tuple(checked), offsets, total,
            by_source)


def _check_edit_breaks(sources, segments):
    """Every film position that does not continue its predecessor is marked."""
    previous = None
    for index, source in enumerate(sources):
        if (previous is not None and source != previous + 1
                and not segments[index][3]):
            raise ValueError('a film splice position must be marked as a discontinuity')
        previous = source


def _edit_replica_plan(sources, replicas):
    """Validate the deduplicated per-source replica mapping.

    Keys are the distinct live sequences of the edit; each value holds one or
    two ordered ``(replica_name, local_sequence)`` references.
    """
    if not isinstance(replicas, dict):
        raise ValueError('replicas must be a dictionary')
    expected = set(sources)
    keys = set()
    for key in replicas:
        if type(key) is not int:
            raise ValueError('replica keys must be live sequence integers')
        keys.add(key)
    if keys != expected:
        raise ValueError('replicas must cover every selected live sequence')
    plan = {}
    for sequence in sorted(expected):
        choices = replicas[sequence]
        if not isinstance(choices, (list, tuple)) or not 1 <= len(choices) <= 2:
            raise ValueError('each selected sequence needs one or two replicas')
        frozen = []
        names = set()
        for choice in choices:
            if not isinstance(choice, (list, tuple)) or len(choice) != 2:
                raise ValueError('invalid replica reference')
            name, local = choice
            if not isinstance(name, str) or _CLIP_NAME.fullmatch(name) is None:
                raise ValueError('invalid replica name')
            if name in names:
                raise ValueError('replica names must be distinct for one sequence')
            names.add(name)
            frozen.append((name, _bounded_int(local, 0, _MAX_NUMBER)))
        plan[sequence] = tuple(frozen)
    return plan


def _fill_region(spool_descriptor, spool_offset, length, target_offset,
                 write_at):
    """Stream a verified region into the target in bounded write chunks.

    Returns ``(written, complete)``; a target write error, an exhausted
    spool, or a write callback that declines the offered bytes leaves
    ``complete`` false and carries back what was accepted.  Delivery never
    aborts the round: other positions and other sequences still proceed.
    """
    position = 0
    while position < length:
        count = min(_EDIT_CHUNK, length - position)
        chunk = os.pread(spool_descriptor, count, spool_offset + position)
        if not chunk:
            return position, False
        data = chunk
        while data:
            try:
                accepted = write_at(target_offset + position, data)
            except OSError:
                return position, False
            if type(accepted) is not int or not 1 <= accepted <= len(data):
                return position, False
            position += accepted
            data = data[accepted:]
    return position, True


def _verify_target_region(read_at, target_offset, length, sha256):
    """Read a film position back from the target and confirm its digest."""
    digest = hashlib.sha256()
    position = 0
    while position < length:
        chunk = read_at(target_offset + position,
                        min(_EDIT_CHUNK, length - position))
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            return False
        if not chunk or len(chunk) > length - position:
            return False
        digest.update(chunk)
        position += len(chunk)
    return digest.hexdigest() == sha256


def _mirror_target(read_at, total, mirror_descriptor):
    """Copy the target's readable prefix into a private spool, bounded.

    Reading stops at the first empty read (or a target error); the returned
    count is the exact number of bytes this round actually received and
    spooled, so a film position is only audited from delivered target bytes.
    """
    offset = 0
    while offset < total:
        try:
            chunk = read_at(offset, min(_EDIT_CHUNK, total - offset))
        except OSError:
            break
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise ValueError('read_at must return bytes')
        if not chunk:
            break
        if len(chunk) > total - offset:
            raise ValueError('read_at returned bytes beyond the film view')
        view = memoryview(chunk)
        while view:
            try:
                written = os.write(mirror_descriptor, view)
            except OSError:
                return offset
            if written < 1:
                return offset
            view = view[written:]
        offset += len(chunk)
    return offset


def _hash_spool_region(descriptor, offset, length):
    """Return ``(count, digest)`` for a region of a private spool."""
    digest = hashlib.sha256()
    position = 0
    while position < length:
        chunk = os.pread(descriptor, min(_EDIT_CHUNK, length - position),
                         offset + position)
        if not chunk:
            break
        digest.update(chunk)
        position += len(chunk)
    return position, digest.hexdigest()


def _verify_replica_round(source, entry, choices, open_segment, directory):
    """Verify one live sequence from its ordered replicas, once per round.

    Each configured replica is opened at most once and its body is streamed,
    whole, into a private spool while the length and digest are computed; a
    body is never assembled from two replicas, and the shared source bytes
    are then reused for every film position of the sequence.  Returns an open
    read-only spool descriptor and its path, or ``(None, None)`` when every
    choice failed.  A spool whose short disk write failed is discarded.
    """
    length, sha256 = entry['length'], entry['sha256']
    for attempt, (name, local) in enumerate(choices):
        path = os.path.join(directory, f'src-{source}-{attempt}.part')
        manager = reader = descriptor = None
        spooled = 0
        try:
            manager = open_segment(name, local)
            reader = manager.__enter__()
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                                 0o600)
        except (OSError, ValueError, TypeError):
            if manager is not None:
                try:
                    manager.__exit__(None, None, None)
                except Exception:
                    pass
            if descriptor is not None:
                try:
                    os.close(descriptor)
                except OSError:
                    pass
            continue
        verified = False
        try:
            digest = hashlib.sha256()
            position = 0
            while position < length:
                chunk = reader.read(min(_EDIT_CHUNK, length - position))
                if not chunk or len(chunk) > length - position:
                    break
                digest.update(chunk)
                view = memoryview(chunk)
                while view:
                    written = os.write(descriptor, view)
                    if written < 1:
                        break
                    view = view[written:]
                    spooled += written
                position += len(chunk)
            if (position == length and spooled == length
                    and digest.hexdigest() == sha256 and not reader.read(1)):
                verified = True
        except (OSError, ValueError, TypeError):
            verified = False
        finally:
            try:
                manager.__exit__(None, None, None)
            except Exception:
                pass
            try:
                os.close(descriptor)
            except OSError:
                pass
        if verified:
            return os.open(path, os.O_RDONLY), path
        try:
            os.unlink(path)
        except OSError:
            pass
    return None, None


def export_edit(edit, replicas, open_segment, read_at, write_at):
    """Export one frozen edit into a caller-owned random-access target.

    ``edit`` is the JSON-safe directory from :meth:`Feed.freeze_edit`; its
    ``manifest`` is byte-for-byte the VOD playlist directory once every film
    position is confirmed.  ``replicas`` maps the *deduplicated* live
    sequences to one or two ordered ``(replica_name, local_sequence)``
    references, and ``open_segment`` follows :func:`clip_handler`'s contract.

    Each round audits the target's actually resident bytes and repairs every
    missing position from another verified position of the same live
    sequence when one exists, opening no archive in that case.  Otherwise the
    sequence is verified once from its ordered replicas and every one of its
    positions is filled from that single verified body.  A position is only
    reported verified after it was read back from the target with the
    expected digest.  At most one replica open happens per configured
    reference per round, however many film positions share the sequence.

    Returns ``{"ready", "verified", "source_unavailable", "target_unavailable"}``
    with the three lists ascending, disjoint and covering every film position.
    Structural problems in the arguments raise ``ValueError`` before any
    replica is opened or the target is touched; target ``OSError`` failures
    only reduce what this round can confirm.
    """
    plan = _edit_directory(edit)
    clip_id, duration, segments, sources, offsets, total, by_source = plan
    replica_plan = _edit_replica_plan(sources, replicas)
    if not callable(open_segment) or not callable(read_at) or not callable(write_at):
        raise ValueError('open_segment, read_at and write_at must be callable')

    directory = tempfile.mkdtemp(prefix='edit-export-')
    open_spools = []
    try:
        mirror_path = os.path.join(directory, 'target.mirror')
        mirror_descriptor = os.open(mirror_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC,
                                    0o600)
        open_spools.append(mirror_descriptor)
        resident = _mirror_target(read_at, total, mirror_descriptor)

        verified_positions = set()
        for index, (_sequence, length, sha256, _flag) in enumerate(segments):
            span = offsets[index]
            if span + length <= resident:
                count, digest = _hash_spool_region(mirror_descriptor, span, length)
                if count == length and digest == sha256:
                    verified_positions.add(index)

        donors = {}
        for index in sorted(verified_positions):
            donors.setdefault(sources[index], index)
        last_use = {}
        for index, source in enumerate(sources):
            last_use[source] = index

        state = {}          # source -> ('target', index) | ('archive', fd)
        archive_descriptors = {}
        verified = []
        source_unavailable = []
        target_unavailable = []

        for index, source in enumerate(sources):
            if index in verified_positions:
                verified.append(index)
                continue
            current = state.get(source)
            if current == 'failed':
                source_unavailable.append(index)
                continue
            if current is None:
                if source in donors:
                    state[source] = ('target', donors[source])
                else:
                    descriptor, path = _verify_replica_round(
                        source, by_source[source], replica_plan[source],
                        open_segment, directory)
                    if descriptor is None:
                        state[source] = 'failed'
                        source_unavailable.append(index)
                        continue
                    archive_descriptors[source] = descriptor
                    open_spools.append(descriptor)
                    state[source] = ('archive', descriptor)
                current = state[source]

            length = segments[index][1]
            sha256 = segments[index][2]
            if isinstance(current, tuple) and current[0] == 'target':
                spool_descriptor = mirror_descriptor
                spool_offset = offsets[current[1]]
            else:
                spool_descriptor = current[1]
                spool_offset = 0
            _written, complete = _fill_region(
                spool_descriptor, spool_offset, length, offsets[index], write_at)
            if not complete:
                target_unavailable.append(index)
            else:
                try:
                    confirmed = _verify_target_region(
                        read_at, offsets[index], length, sha256)
                except OSError:
                    confirmed = False
                if confirmed:
                    verified.append(index)
                else:
                    target_unavailable.append(index)

            if index == last_use[source]:
                entry = archive_descriptors.pop(source, None)
                if entry is not None:
                    try:
                        os.close(entry)
                    except OSError:
                        pass
                    if entry in open_spools:
                        open_spools.remove(entry)

        ready = len(verified) == len(sources)
        return {
            'ready': ready,
            'verified': verified,
            'source_unavailable': source_unavailable,
            'target_unavailable': target_unavailable,
        }
    finally:
        for descriptor in open_spools:
            try:
                os.close(descriptor)
            except OSError:
                pass
        shutil.rmtree(directory, ignore_errors=True)


# ----------------------------------------------------------- rolling origin
_ROLLING_MAX_WAITERS = 8
_ROLLING_IDLE_TIMEOUT = 30.0
_ROLLING_MAX_PROBE = 1024 * 1024
_CONTROL_FD = socket.SCM_RIGHTS


def _validate_probe_range(probe_range, total):
    if not isinstance(probe_range, (tuple, list)) or len(probe_range) != 2:
        raise ValueError('probe_range must be a (start, end) pair')
    start, end = probe_range
    if type(start) is not int or type(end) is not int:
        # Booleans are ints in Python; the probe bounds must be genuine ints.
        raise ValueError('probe_range bounds must be non-boolean integers')
    if start < 0 or end < start or end >= total or (end - start + 1) > _ROLLING_MAX_PROBE:
        raise ValueError('probe_range must lie within the clip and span at most 1 MiB')
    return start, end


def _run_probe(segments, offsets, plan, open_segment, probe_start, probe_end,
               maintenance=None):
    """Verify every segment overlapping the probe range from its own config.

    Each touched segment is read in full and its length plus SHA-256 checked
    exactly as a playback request would, walking the ordered replica choices
    per segment and honoring the same maintenance admission.  No verified
    bytes are retained: only the boolean outcome is returned, so a successful
    probe can never serve later playback requests.
    """
    for index, (sequence, length, sha256, _flag) in enumerate(segments):
        segment_start = offsets[index]
        if segment_start > probe_end or segment_start + length - 1 < probe_start:
            continue
        body = fetch_segment(sequence, length, sha256, 0, length,
                             plan, open_segment, maintenance)
        if body is None:
            return False
    return True


class _WorkerHTTPRequestHandler(BaseHTTPRequestHandler):
    """The clip handler running inside a worker, talking to a passed fd."""

    timeout = _ROLLING_IDLE_TIMEOUT

    def log_message(self, fmt, *args):
        pass


class _WorkerMaintenance:
    """Worker-side replica maintenance gate and attempt lifetime reporter.

    The paused name set is pushed from the parent over the control pipe (and
    seeded from the origin's current state when the worker is spawned), so the
    same rule covers playback handler threads and the candidate probe running
    in the worker main thread.  Attempts for names the origin manages are
    announced to the parent before ``open_segment`` and closed after the
    context exits, which is what lets ``pause_replica`` report
    ``draining``/``drained`` across every worker generation.
    """

    def __init__(self, managed_names, paused_names, send_control):
        self._managed = frozenset(managed_names)
        self._paused = frozenset(paused_names)
        self._lock = threading.Lock()
        self._send_control = send_control

    def apply_paused(self, names):
        with self._lock:
            self._paused = frozenset(names)

    def before_attempt(self, name):
        """Return whether this replica attempt may be admitted.

        The decision is taken immediately before the caller invokes
        ``open_segment``; an attempt admitted here stays allowed even if a
        pause command arrives while its callback is running.
        """
        with self._lock:
            return name not in self._paused

    def attempt_started(self, name):
        if name in self._managed:
            self._send_control(('attempt-begin', name))

    def attempt_finished(self, name):
        if name in self._managed:
            self._send_control(('attempt-end', name))


def _build_worker_handler(manifest, replicas, open_segment, maintenance):
    # Reuse the exact playback contract (routes, ranges, verification,
    # fallback, 502/503 and short responses) inside every worker generation.
    handler_type = clip_handler(manifest, replicas, open_segment,
                                maintenance=maintenance)

    class _Handler(_WorkerHTTPRequestHandler, handler_type):
        pass

    return _Handler


class _FdStreamServer(socketserver.ThreadingMixIn, socketserver.BaseServer):
    """Dispatch forwarded connection fds, each handled in its own thread."""

    daemon_threads = False
    block_on_close = True
    _is_shutting_down = False

    def __init__(self, handler_type):
        super().__init__(None, handler_type)
        self._handlers = []
        self._handlers_lock = threading.Lock()

    def process_request_thread(self, request, client_address):
        # Track each handler thread so drain() can wait for in-flight work.
        super().process_request_thread(request, client_address)

    def process_request(self, request, client_address):
        thread = threading.Thread(
            target=self.process_request_thread,
            args=(request, client_address), daemon=False)
        with self._handlers_lock:
            self._handlers.append(thread)
        thread.start()

    def handle_fd(self, file_descriptor):
        # One thread per connection keeps the worker's main recvmsg loop free.
        request = socket.socket(fileno=file_descriptor)
        self.process_request(request, ('forwarded', 0))

    def shutdown_request(self, request):
        # BaseServer leaves this as a no-op; a forwarded TCP socket must be
        # shut down and closed exactly as TCPServer would, including the
        # early close used when a response has to stop short.
        try:
            request.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        self.close_request(request)

    def close_request(self, request):
        try:
            request.close()
        except OSError:
            pass

    def drain(self):
        """Wait for every in-flight handler thread to finish its response."""
        if self._is_shutting_down:
            return
        self._is_shutting_down = True
        with self._handlers_lock:
            handlers = list(self._handlers)
        for thread in handlers:
            thread.join()
        self.server_close()

    def handle_error(self, request, client_address):
        # Closed player sockets and late drain races are expected.
        pass

    def server_close(self):
        super().server_close()


def _worker_main(manifest, replicas, open_segment, probe_start, probe_end,
                 do_probe, channel_path, control_pipe,
                 managed_names=(), initial_paused=()):
    """Entry point for a spawned archive worker process."""
    send_lock = threading.Lock()

    def send_control(message):
        # Handler threads report attempt lifecycle while the main thread
        # reports verdicts; serialize writes to the one control pipe.
        with send_lock:
            try:
                control_pipe.send(message)
            except (BrokenPipeError, OSError, ValueError):
                pass

    drain_event = threading.Event()
    maintenance = _WorkerMaintenance(managed_names, initial_paused, send_control)

    def control_reader():
        # One receiver for parent commands for the whole worker lifetime, so
        # maintenance updates arrive even while the main thread is running a
        # probe or while a generation is draining its held connections.  The
        # drain command only stops new fd acceptance; maintenance commands keep
        # being applied to the in-flight requests of a draining worker.
        while True:
            try:
                command = control_pipe.recv()
            except (EOFError, OSError):
                drain_event.set()
                return
            if isinstance(command, tuple) and command and command[0] == 'maint':
                maintenance.apply_paused(command[1])
            elif command == 'drain':
                drain_event.set()

    control_thread = threading.Thread(
        target=control_reader, name='rolling-worker-control', daemon=True)
    control_thread.start()

    try:
        clip_id, duration, first, previous_breaks, segments, _total = \
            _manifest_directory(manifest)
        plan = _replica_plan(segments, replicas)
        if not callable(open_segment):
            raise ValueError('open_segment must be callable')
        plan = {sequence: tuple(choices) for sequence, choices in plan.items()}
        offsets, _total = clip_layout(segments)

        channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        channel.bind(channel_path)
        # The multiprocessing resource tracker may open a transient unnamed
        # connection to this socket; keep a backlog and skip such peers until
        # the parent's named fd channel is accepted.
        channel.listen(8)

        if do_probe:
            # No player connection is accepted until the probe completes.
            ready = _run_probe(segments, offsets, plan, open_segment,
                               probe_start, probe_end, maintenance)
            if not ready:
                # The parent only connects after a successful verdict, so the
                # listening socket is simply abandoned on a failed probe.
                send_control(('probe-result', False))
                try:
                    control_pipe.close()
                except OSError:
                    pass
                channel.close()
                return

        # Probe passed (or this is the initial worker); report the verdict
        # before blocking on accept so the parent knows it may connect.
        send_control(('ready' if not do_probe else 'probe-result',
                      None if not do_probe else True))

        # Block until the parent's fd channel connects; accept in a loop so a
        # transient unnamed connection from the multiprocessing resource
        # tracker cannot consume the parent's named channel.
        connection = None
        parent_path = os.path.join(os.path.dirname(channel_path), 'parent.sock')
        while connection is None:
            candidate, _addr = channel.accept()
            try:
                peer_name = candidate.getpeername()
            except OSError:
                peer_name = ''
            if peer_name == parent_path:
                connection = candidate
            else:
                candidate.close()
        channel.close()

        handler_type = _build_worker_handler(
            manifest, replicas, open_segment, maintenance)
        server = _FdStreamServer(handler_type)

        # The main thread owns recvmsg on the fd channel; each forwarded
        # connection is then handed to ThreadingMixIn for its own handler
        # thread.  Drain/maintenance commands arrive on the control pipe and
        # are consumed by the control reader thread.
        while not drain_event.is_set():
            readable, _, _ = select.select([connection], [], [], 0.25)
            if connection not in readable:
                continue
            try:
                message, ancillary, _flags, _addr = connection.recvmsg(
                    1, socket.CMSG_LEN(struct.calcsize('i')))
            except OSError:
                break
            if not message:
                break
            for _level, _kind, data in ancillary:
                (file_descriptor,) = struct.unpack('i', data)
                # The front HTTP server accepted this in non-blocking mode;
                # the worker's synchronous handler needs a blocking socket.
                os.set_blocking(file_descriptor, True)
                server.handle_fd(file_descriptor)

        # Stop taking new connections and wait for every handed connection to
        # finish its in-flight response before the process exits.
        server.drain()
        try:
            connection.close()
        except OSError:
            pass
        try:
            control_pipe.close()
        except OSError:
            pass
    except Exception:
        send_control(('error', repr(sys.exc_info()[1])))
        try:
            control_pipe.close()
        except OSError:
            pass


_WORKER_SERIAL = itertools.count(1)


class _WorkerHandle:
    """A spawned worker plus its private fd-passing channel."""

    def __init__(self, process, control_pipe, channel, directory,
                 on_attempt=None):
        self.key = f'worker-{next(_WORKER_SERIAL)}'
        self.process = process
        self.control_pipe = control_pipe
        self.channel = channel
        self.directory = directory
        self.draining = False
        self.reaped = False
        self._send_lock = threading.Lock()
        self._reclaim_lock = threading.Lock()
        self._verdict_event = threading.Event()
        self._verdict = None
        self._on_attempt = on_attempt
        # The parent-side reader owns recv on the control pipe for the whole
        # worker lifetime: verdicts wake startup/probe waiters, while attempt
        # lifecycle messages update the origin's maintenance accounting.
        self._control_reader = threading.Thread(
            target=self._read_control, name=f'control-{self.key}', daemon=True)
        self._control_reader.start()

    def _read_control(self):
        while True:
            try:
                message = self.control_pipe.recv()
            except (EOFError, OSError):
                self._verdict_event.set()
                return
            kind = message[0] if isinstance(message, tuple) and message else None
            if kind in ('ready', 'probe-result', 'error'):
                self._verdict = message
                self._verdict_event.set()
            elif kind == 'attempt-begin' and self._on_attempt is not None:
                self._on_attempt(self.key, message[1], 1)
            elif kind == 'attempt-end' and self._on_attempt is not None:
                self._on_attempt(self.key, message[1], -1)

    def send_control(self, message):
        with self._send_lock:
            try:
                self.control_pipe.send(message)
                return True
            except (BrokenPipeError, OSError, ValueError):
                return False

    def pass_fd(self, file_descriptor):
        self.channel.sendmsg(
            [b'f'],
            [(socket.SOL_SOCKET, _CONTROL_FD, struct.pack('i', file_descriptor))])

    def request_drain(self):
        self.draining = True
        self.send_control('drain')

    def reclaim(self, *, kill=False):
        with self._reclaim_lock:
            if self.reaped:
                return
            self.reaped = True
            if kill and self.process.is_alive():
                self.process.terminate()
                self.process.join(5)
                if self.process.is_alive():
                    self.process.kill()
                    self.process.join(5)
            else:
                self.process.join(30)
                if self.process.is_alive():
                    self.process.terminate()
                    self.process.join(5)
            # The process exit closed its control end, so the reader has reached
            # EOF; make sure it is done before the pipe fd is closed underneath it.
            self._control_reader.join(2)
            for closer in (self.control_pipe, self.channel):
                try:
                    closer.close()
                except OSError:
                    pass
            shutil.rmtree(self.directory, ignore_errors=True)


class _RollingFrontServer(ThreadingHTTPServer):
    """Accepts player TCP connections and hands each one to a worker."""

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 64

    def __init__(self, address, origin):
        self._origin = origin
        super().__init__(address, BaseHTTPRequestHandler)

    def process_request(self, request, client_address):
        # One admission thread per connection; it either hands the whole
        # connection off immediately or waits behind the switch barrier.
        thread = threading.Thread(
            target=self._admit, args=(request, client_address),
            name='rolling-admit', daemon=True)
        thread.start()

    def _admit(self, request, client_address):
        try:
            worker = self._origin._admit()
            if worker is None:
                self.shutdown_request(request)
                return
            file_descriptor = request.detach()
            try:
                worker.pass_fd(file_descriptor)
            except Exception:
                # The worker could not take the connection; close its copy so
                # the player sees a reset rather than leaking the descriptor.
                try:
                    os.close(file_descriptor)
                except OSError:
                    pass
        except Exception:
            try:
                self.shutdown_request(request)
            except Exception:
                pass

    def handle_error(self, request, client_address):
        pass


class _ReplicaMaintenanceRegistry:
    """Parent authority for managed replica names and drain accounting.

    The fixed set of managed names is validated at construction.  Pause state
    is keyed by replica *name* (so it covers every local sequence and every
    worker generation); active-attempt counts are keyed by worker handle so a
    worker that exits (including being killed after a probe timeout) can have
    its outstanding attempts reconciled only after the process is reaped.
    """

    MAX_MANAGED = 16

    def __init__(self, names):
        self._names = tuple(names)
        self._managed = frozenset(self._names)
        self._lock = threading.Condition()
        self._paused = set()
        self._active = {}   # worker key -> {replica name: active attempts}

    @property
    def names(self):
        return self._names

    def validate(self, name):
        if not isinstance(name, str) or _CLIP_NAME.fullmatch(name) is None:
            raise ValueError('invalid replica name')
        if name not in self._managed:
            raise ValueError('replica is not managed by this rolling origin')
        return name

    def snapshot(self):
        """Current paused names in the fixed construction order."""
        with self._lock:
            return tuple(name for name in self._names if name in self._paused)

    def pause(self, name):
        """Mark ``name`` paused and report the immediate drain state."""
        with self._lock:
            self._paused.add(name)
            draining = self._count_locked(name) > 0
            self._lock.notify_all()
        return 'draining' if draining else 'drained'

    def resume(self, name):
        with self._lock:
            self._paused.discard(name)
            self._lock.notify_all()

    def is_paused(self, name):
        with self._lock:
            return name in self._paused

    def begin(self, worker_key, name):
        if name not in self._managed:
            return
        with self._lock:
            counts = self._active.setdefault(worker_key, {})
            counts[name] = counts.get(name, 0) + 1
            self._lock.notify_all()

    def end(self, worker_key, name):
        if name not in self._managed:
            return
        with self._lock:
            counts = self._active.get(worker_key)
            if counts is not None:
                remaining = counts.get(name, 0) - 1
                if remaining > 0:
                    counts[name] = remaining
                else:
                    counts.pop(name, None)
                if not counts:
                    self._active.pop(worker_key, None)
            self._lock.notify_all()

    def forget_worker(self, worker_key):
        """Drop every attempt attributed to a reaped worker process."""
        with self._lock:
            self._active.pop(worker_key, None)
            self._lock.notify_all()

    def active_count(self, name):
        with self._lock:
            return self._count_locked(name)

    def wait_drained(self, name, timeout=15.0):
        """Test/operator helper: wait until a paused name has no attempts."""
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._count_locked(name) > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._lock.wait(min(0.1, remaining))
            return True

    def _count_locked(self, name):
        return sum(counts.get(name, 0) for counts in self._active.values())


def _validate_managed_replicas(managed_replicas):
    if not isinstance(managed_replicas, (list, tuple)):
        raise ValueError('managed_replicas must be a list or tuple')
    if not 0 <= len(managed_replicas) <= _ReplicaMaintenanceRegistry.MAX_MANAGED:
        raise ValueError('managed_replicas must hold 0 to 16 replica names')
    names = []
    seen = set()
    for name in managed_replicas:
        if not isinstance(name, str) or _CLIP_NAME.fullmatch(name) is None:
            raise ValueError('invalid managed replica name')
        if name in seen:
            raise ValueError('managed replica names must be distinct')
        seen.add(name)
        names.append(name)
    return tuple(names)


class RollingClipOrigin:
    """A clip origin whose archive worker can be hot-swapped on one address.

    The same frozen ``manifest`` serves every generation; only the replica
    configuration and its ``open_segment`` callable change on ``reload``.
    Player TCP connections are passed whole to the selected worker over a
    private Unix domain socket, so an established connection never has to
    reconnect and HTTP keep-alive ordering is preserved.
    """

    def __init__(self, address, manifest, replicas, open_segment, *,
                 probe_range, probe_timeout=10, managed_replicas=()):
        if (not isinstance(address, tuple) or len(address) != 2
                or not isinstance(address[0], str)
                or type(address[1]) is not int
                or not 0 <= address[1] <= 65535):
            raise ValueError('address must be an (IPv4 address, port) pair')
        clip_id, duration, first, previous_breaks, segments, total = \
            _manifest_directory(manifest)
        plan = _replica_plan(segments, replicas)
        if not callable(open_segment):
            raise ValueError('open_segment must be callable')
        self._check_picklable(open_segment)
        if type(probe_timeout) is not int or not 1 <= probe_timeout <= 30:
            raise ValueError('probe_timeout must be an integer from 1 to 30')
        probe_start, probe_end = _validate_probe_range(probe_range, total)
        managed_names = _validate_managed_replicas(managed_replicas)

        self._manifest = manifest
        self._segments = segments
        self._probe_start = probe_start
        self._probe_end = probe_end
        self._probe_timeout = probe_timeout
        self._ctx = multiprocessing.get_context('spawn')
        self._condition = threading.Condition()
        self._slots = threading.BoundedSemaphore(_ROLLING_MAX_WAITERS)
        self._maintenance = _ReplicaMaintenanceRegistry(managed_names)
        self._workers = set()
        self._workers_lock = threading.Lock()
        self._maint_push_lock = threading.Lock()
        self._active = None
        self._draining = set()
        self._switching = False
        self._closed = False

        self._http = _RollingFrontServer(address, self)
        worker = None
        try:
            worker, _channel_path = self._spawn_worker(
                replicas, open_segment, do_probe=False)
            # The worker blocks in accept() until this channel is established,
            # then reports readiness over the control pipe.
            self._connect_channel(worker)
            self._await_startup(worker)
            self._active = worker
            thread = threading.Thread(target=self._serve, name='rolling-http',
                                      daemon=True)
            thread.start()
            self._thread = thread
        except Exception:
            self._http.server_close()
            if worker is not None:
                self._reclaim_worker(worker, kill=True)
            raise

    @property
    def address(self):
        return self._http.server_address

    # ------------------------------------------------------- replica maintenance
    def pause_replica(self, name):
        """Close new read admission for a managed replica name.

        Returns ``'draining'`` while any admitted attempt for the name is still
        inside ``open_segment``, context entry/read/exit (across the active
        worker, draining generations or a candidate probe), and ``'drained'``
        once the name is paused and every such attempt has ended.  Repeating
        the call while paused is a drain-status query.
        """
        self._maintenance.validate(name)
        with self._condition:
            if self._closed:
                raise RuntimeError('the rolling origin is closed')
        status = self._maintenance.pause(name)
        self._push_maintenance()
        return status

    def resume_replica(self, name):
        """Re-allow new attempts for a paused managed replica name.

        Returns ``None``; resuming a name that is not paused is also ``None``.
        """
        self._maintenance.validate(name)
        with self._condition:
            if self._closed:
                raise RuntimeError('the rolling origin is closed')
        self._maintenance.resume(name)
        self._push_maintenance()
        return None

    def _on_worker_attempt(self, worker_key, name, delta):
        if delta > 0:
            self._maintenance.begin(worker_key, name)
        else:
            self._maintenance.end(worker_key, name)

    def _push_maintenance(self):
        # Serialize full-snapshot pushes so a pause/resume racing a worker
        # spawn cannot have an older snapshot land after a newer one.
        with self._maint_push_lock:
            snapshot = self._maintenance.snapshot()
            with self._workers_lock:
                workers = list(self._workers)
            for worker in workers:
                worker.send_control(('maint', snapshot))

    def _register_worker(self, worker):
        with self._workers_lock:
            self._workers.add(worker)

    def _discard_worker(self, worker):
        with self._workers_lock:
            self._workers.discard(worker)
        # The process has been joined by reclaim(); only now may its
        # outstanding attempts be considered finished and their resources gone.
        self._maintenance.forget_worker(worker.key)

    def _reclaim_worker(self, worker, *, kill=False):
        worker.reclaim(kill=kill)
        self._discard_worker(worker)

    @staticmethod
    def _check_picklable(open_segment):
        # A worker is a fresh spawned interpreter; the callable must survive
        # pickle with the same import-based rules the deployment relies on.
        try:
            pickle.dumps(open_segment)
        except (pickle.PicklingError, TypeError, AttributeError) as error:
            raise ValueError('open_segment must be a picklable callable') from error

    def _serve(self):
        self._http.serve_forever(poll_interval=0.05)

    def _spawn_worker(self, replicas, open_segment, *, do_probe):
        directory = tempfile.mkdtemp(prefix='rolling-origin-')
        channel_path = os.path.join(directory, 'worker.sock')
        parent_pipe, child_pipe = self._ctx.Pipe(duplex=True)
        process = self._ctx.Process(
            target=_worker_main,
            args=(self._manifest, replicas, open_segment,
                  self._probe_start, self._probe_end, do_probe,
                  channel_path, child_pipe,
                  self._maintenance.names, self._maintenance.snapshot()),
            daemon=True)
        process.start()
        child_pipe.close()
        channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        # Give the parent's channel a filesystem name so the worker can tell
        # it apart from the multiprocessing resource tracker's unnamed probe.
        client_path = os.path.join(directory, 'parent.sock')
        channel.bind(client_path)
        worker = _WorkerHandle(
            process, parent_pipe, channel, directory,
            on_attempt=self._on_worker_attempt)
        self._register_worker(worker)
        # The spawn arguments carry the snapshot taken at call time; push the
        # current one again so a pause that landed during process startup is
        # not missed (the push lock orders it after any concurrent pause push).
        self._push_maintenance()
        return worker, channel_path

    def _await_startup(self, worker):
        """Wait for the initial worker (no probe) to become ready."""
        deadline = time.monotonic() + 60
        while True:
            if worker._verdict_event.wait(0.1):
                message = worker._verdict
                if message is not None and message[0] == 'ready':
                    return
                if message is not None and message[0] == 'error':
                    raise RuntimeError('initial archive worker failed to start')
                raise RuntimeError('initial archive worker exited before startup')
            if not worker.process.is_alive():
                raise RuntimeError('initial archive worker exited before startup')
            if time.monotonic() > deadline:
                raise RuntimeError('timed out waiting for the archive worker')

    @staticmethod
    def _connect_channel(worker):
        # The worker binds its socket before probing and accepts once the
        # parent's named channel connects; retry only covers scheduling delays.
        path = os.path.join(worker.directory, 'worker.sock')
        deadline = time.monotonic() + 30
        while True:
            try:
                worker.channel.connect(path)
                return
            except (FileNotFoundError, ConnectionRefusedError):
                if not worker.process.is_alive() or time.monotonic() > deadline:
                    raise
                time.sleep(0.02)

    # ------------------------------------------------------------- admission
    def _admit(self):
        """Return the worker that owns this new connection, honoring a switch."""
        with self._condition:
            if self._closed:
                return None
            if not self._switching:
                return self._active
        # At most eight connections acquire a slot; further connections block
        # here and remain in the kernel listen backlog until a slot frees.
        self._slots.acquire()
        try:
            with self._condition:
                while self._switching and not self._closed:
                    self._condition.wait(0.25)
                if self._closed:
                    return None
                return self._active
        finally:
            self._slots.release()

    # ---------------------------------------------------------------- reload
    def reload(self, replicas, open_segment):
        """Probe a candidate generation and atomically adopt it, or keep serving."""
        # Structural validation happens first; an invalid call never enters
        # the barrier and cannot interrupt the running service.
        plan = _replica_plan(self._segments, replicas)
        if not callable(open_segment):
            raise ValueError('open_segment must be callable')
        self._check_picklable(open_segment)
        del plan

        with self._condition:
            if self._closed:
                raise RuntimeError('the rolling origin is closed')
            if self._switching or self._draining:
                return 'busy'
            self._switching = True
            self._condition.notify_all()

        outcome = 'unverified'
        candidate = None
        try:
            candidate, channel_path = self._spawn_worker(
                replicas, open_segment, do_probe=True)
            # The candidate probes before accepting any connection; only after
            # a positive verdict does its channel accept need a parent peer.
            outcome = self._await_probe(candidate)
            if outcome == 'applied':
                try:
                    self._connect_channel(candidate)
                except OSError:
                    # A verified candidate whose channel cannot be reached must
                    # not become active; discard it and keep the old generation.
                    self._reclaim_worker(candidate, kill=True)
                    candidate = None
                    outcome = 'worker-exited'
                else:
                    old = self._active
                    with self._condition:
                        self._active = candidate
                        self._draining.add(old)
                        self._switching = False
                        candidate = None
                        self._condition.notify_all()
                    old.request_drain()
                    threading.Thread(target=self._reap, args=(old,),
                                     name='rolling-reap', daemon=True).start()
        finally:
            with self._condition:
                self._switching = False
                self._condition.notify_all()
            if candidate is not None:
                # Reclaim (and reconcile attempt accounting) only after the
                # candidate process has been joined and its resources released.
                self._reclaim_worker(candidate, kill=True)
        return outcome

    def _await_probe(self, candidate):
        deadline = time.monotonic() + self._probe_timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # The caller reclaims the candidate immediately on return, so
                # the blocked probe (and any replica callback holding a
                # resource) is stopped before 'timeout' is reported.
                return 'timeout'
            if candidate._verdict_event.wait(min(0.1, remaining)):
                message = candidate._verdict
                if message is None:
                    return 'worker-exited'
                if message[0] == 'probe-result':
                    return 'applied' if message[1] else 'unverified'
                if message[0] == 'error':
                    return 'worker-exited'
            if not candidate.process.is_alive():
                return 'worker-exited'

    def _reap(self, worker):
        # The worker exits once every connection it owned has drained; reclaim
        # joins it and removes its private channel directory.
        self._reclaim_worker(worker)
        with self._condition:
            self._draining.discard(worker)
            self._condition.notify_all()

    # ----------------------------------------------------------------- close
    def close(self):
        """Stop listening and reclaim every worker started by this service."""
        with self._condition:
            if self._closed:
                return
            self._closed = True
            self._condition.notify_all()
        self._http.shutdown()
        self._thread.join()
        self._http.server_close()
        with self._condition:
            workers = list(self._draining)
            active = self._active
            self._draining.clear()
            self._active = None
        for worker in workers:
            self._reclaim_worker(worker, kill=True)
        if active is not None:
            self._reclaim_worker(active, kill=True)


# --------------------------------------------------- coalesced clip origin
_COALESCED_WAIT_DEFAULT_MS = 5000
_COALESCED_WAIT_MIN_MS = 1
_COALESCED_WAIT_MAX_MS = 30000
_COALESCED_READ_LIMIT_MIN = 1
_COALESCED_READ_LIMIT_MAX = 4
_COALESCED_REQUEST_LIMIT_MIN = 1
_COALESCED_REQUEST_LIMIT_MAX = 16


class _CoalescedMember:
    """One HTTP request's stake in one segment of a shared batch."""

    def __init__(self, deadline):
        self.deadline = deadline


def _verify_round(sequence, length, sha256, plan, open_segment, read_slots,
                  has_waiter, spool):
    """Run one whole-segment verification round, streaming into ``spool``.

    Mirrors :func:`fetch_segment`'s ordered replica fallback, non-seek
    short-read rules and close conventions, but never builds a per-request
    copy of the segment: every byte read is streamed into the batch's private
    spool.  A read slot is held for the whole life of every opened replica and
    released again as soon as its context exits, so another segment can take
    it between attempts.  No replica is opened once the batch has no waiter.
    Returns ``True`` only when the full length and the SHA-256 digest match.
    """
    for name, local in plan[sequence]:
        while True:
            if not has_waiter():
                return False
            if read_slots.acquire(timeout=0.25):
                break
        try:
            manager = open_segment(name, local)
            reader = manager.__enter__()
            ok = True
            try:
                digest = hashlib.sha256()
                position = 0
                while position < length:
                    chunk = reader.read(min(_READ_CHUNK, length - position))
                    if not chunk or len(chunk) > length - position:
                        ok = False
                        break
                    digest.update(chunk)
                    spool.write(chunk)
                    position += len(chunk)
                if ok and (reader.read(1) or digest.hexdigest() != sha256):
                    ok = False
            finally:
                # Release the reader for every attempt, exactly as the plain
                # clip handler does; a close failure never spoils verified data.
                try:
                    manager.__exit__(None, None, None)
                except Exception:
                    pass
        except (OSError, ValueError, TypeError):
            ok = False
        finally:
            read_slots.release()
        if not ok:
            spool.seek(0)
            spool.truncate()
            continue
        spool.flush()
        return True
    return False


class _CoalescedBatch:
    """One shared first-round verification of one segment.

    Every request that starts waiting for ``sequence`` while the round is
    still running becomes a member.  Verified bytes live in a private spool
    file that members read in bounded chunks; the spool is released once the
    last member (or post-verdict streamer) leaves.
    """

    def __init__(self, sequence, length, sha256, plan, open_segment,
                 read_slots, spool_dir):
        self.sequence = sequence
        self._length = length
        self._sha256 = sha256
        self._plan = plan
        self._open_segment = open_segment
        self._read_slots = read_slots
        self._condition = threading.Condition()
        self._members = set()       # requests still awaiting the verdict
        self._streamers = set()     # requests delivering verified spool bytes
        self._state = 'RUNNING'     # RUNNING | VERIFIED | FAILED | ABANDONED
        self._reader_done = False
        self._spool = tempfile.NamedTemporaryFile(
            prefix=f'coalesced-{sequence}-', dir=spool_dir, delete=False)
        self._spool_path = self._spool.name
        self._closed = False

    def start(self):
        thread = threading.Thread(target=self._run,
                                  name=f'coalesced-read-{self.sequence}',
                                  daemon=True)
        thread.start()

    def is_running(self):
        with self._condition:
            return self._state == 'RUNNING'

    def pending_count(self):
        with self._condition:
            return len(self._members)

    def attach(self, member):
        with self._condition:
            self._members.add(member)
            self._condition.notify_all()

    def join(self, member):
        """Wait on this request's own deadline; return its private verdict."""
        deadline = member.deadline
        with self._condition:
            while self._state == 'RUNNING':
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return 'TIMEOUT'
                self._condition.wait(min(0.25, remaining))
            if self._state == 'VERIFIED':
                # The verdict is delivered: this request is no longer waiting,
                # but its spool bytes must stay available while it streams.
                self._members.discard(member)
                self._streamers.add(member)
                return 'VERIFIED'
            return 'FAILED'

    def end_segment(self, member, streamed):
        reap = None
        with self._condition:
            self._members.discard(member)
            if streamed:
                self._streamers.discard(member)
            if not self._members and self._state == 'RUNNING':
                # The last waiter left before any verdict: the reader may
                # finish the replica it already entered, but opens no more.
                self._state = 'ABANDONED'
            self._condition.notify_all()
            reap = self._take_reap_target_locked()
        if reap is not None:
            self._close_spool(*reap)

    def stream_verified(self, write, low, high):
        """Deliver the verified ``[low, high)`` slice in bounded chunks.

        Only one :data:`_READ_CHUNK` block exists at a time, no matter how
        many requests stream from the same spool concurrently; each uses
        positional :func:`os.pread` so no shared seek position is needed.
        """
        remaining = high - low
        position = low
        descriptor = self._spool.fileno()
        while remaining:
            count = min(_READ_CHUNK, remaining)
            chunk = os.pread(descriptor, count, position)
            if not chunk:
                raise OSError('verified spool ended before the requested range')
            write(chunk)
            position += len(chunk)
            remaining -= len(chunk)

    def _run(self):
        def has_waiter():
            with self._condition:
                return bool(self._members)

        try:
            verified = _verify_round(
                self.sequence, self._length, self._sha256, self._plan,
                self._open_segment, self._read_slots, has_waiter, self._spool)
        except Exception:
            verified = False
        reap = None
        with self._condition:
            if self._state == 'RUNNING':
                self._state = 'VERIFIED' if verified else 'FAILED'
            self._reader_done = True
            self._condition.notify_all()
            reap = self._take_reap_target_locked()
        if reap is not None:
            self._close_spool(*reap)

    def _take_reap_target_locked(self):
        """Claim the spool for closing only when it is safe to do so.

        The reader must have fully exited and no waiter or streamer may
        remain.  A timed-out waiter therefore cannot close a spool that a
        still-running (and possibly parked) reader is about to write to.
        """
        if (self._reader_done and not self._members and not self._streamers
                and not self._closed):
            self._closed = True
            return self._spool, self._spool_path
        return None

    @staticmethod
    def _close_spool(spool, path):
        try:
            spool.close()
        finally:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass


class _SegmentCoordinator:
    """Owns the currently open batch for one clip sequence."""

    def __init__(self, sequence, length, sha256, plan, open_segment,
                 read_slots, spool_dir):
        self._lock = threading.Lock()
        self._active = None
        self._sequence = sequence
        self._length = length
        self._sha256 = sha256
        self._plan = plan
        self._open_segment = open_segment
        self._read_slots = read_slots
        self._spool_dir = spool_dir

    def begin(self, member):
        with self._lock:
            batch = self._active
            if batch is not None and batch.is_running():
                # The first round has no verdict yet: join the shared batch
                # instead of opening another replica for this sequence.
                batch.attach(member)
                return batch
            # A verdict already settled the previous batch (or none exists).
            # A request that starts waiting now belongs to its own batch and
            # must be verified afresh; batch bodies are never reused.
            batch = _CoalescedBatch(
                self._sequence, self._length, self._sha256, self._plan,
                self._open_segment, self._read_slots, self._spool_dir)
            batch.attach(member)
            batch.start()
            self._active = batch
            return batch

    def waiting_count(self):
        with self._lock:
            batch = self._active
        if batch is None:
            return 0
        return batch.pending_count()


class CoalescedClipOrigin:
    """A clip origin that coalesces concurrent archive reads of one segment.

    Player requests seeking inside the same archived subtitle segment share a
    single verification round per batch.  The trusted ``manifest`` from
    :meth:`Feed.freeze_clip`, the ordered ``replicas`` mapping and the
    ``open_segment`` callback follow exactly the same contract as
    :func:`clip_handler`.  At most ``read_limit`` replica open/read operations
    run at once across the whole instance, and at most ``request_limit``
    accepted body requests are in flight.
    """

    def __init__(self, manifest, replicas, open_segment, *, read_limit=2,
                 request_limit=8):
        if type(read_limit) is not int or not (
                _COALESCED_READ_LIMIT_MIN <= read_limit
                <= _COALESCED_READ_LIMIT_MAX):
            raise ValueError('read_limit must be an integer from 1 to 4')
        if type(request_limit) is not int or not (
                _COALESCED_REQUEST_LIMIT_MIN <= request_limit
                <= _COALESCED_REQUEST_LIMIT_MAX):
            raise ValueError('request_limit must be an integer from 1 to 16')
        clip_id, duration, first, previous_breaks, segments, total = \
            _manifest_directory(manifest)
        plan = _replica_plan(segments, replicas)
        if not callable(open_segment):
            raise ValueError('open_segment must be callable')
        plan = {sequence: tuple(choices) for sequence, choices in plan.items()}

        offsets, total = clip_layout(segments)
        playlist = clip_playlist(clip_id, duration, first, previous_breaks,
                                 segments, offsets)
        self._clip_id = clip_id
        self._segments = segments
        self._offsets = offsets
        self._total = total
        self._playlist = playlist
        self._read_slots = threading.BoundedSemaphore(read_limit)
        self._request_slots = threading.BoundedSemaphore(request_limit)
        self._spool_dir = tempfile.mkdtemp(prefix='coalesced-origin-')
        # Belt-and-braces cleanup if a deployment drops the origin without
        # calling close(); rmtree on an already-removed path is harmless.
        self._finalizer = weakref.finalize(
            self, shutil.rmtree, self._spool_dir, True, None)
        self._coordinators = {
            sequence: _SegmentCoordinator(
                sequence, length, sha256, plan, open_segment,
                self._read_slots, self._spool_dir)
            for sequence, length, sha256, _flag in segments}
        self.handler = self._build_handler()

    def waiting_for(self, sequence):
        """Requests still awaiting verified delivery of one segment.

        Counts queued requests and requests whose batch is reading a replica,
        but excludes requests that already got a verdict, a failure or a
        timeout.  Unknown sequences report zero.
        """
        coordinator = self._coordinators.get(sequence)
        if coordinator is None:
            return 0
        return coordinator.waiting_count()

    def close(self):
        """Remove the private spool directory.

        Individual batch spools are already unlinked as soon as their batch
        ends; this only removes the now-empty per-origin directory.  Safe to
        call more than once.  A garbage-collected origin is cleaned up even
        without an explicit call.
        """
        if self._finalizer.detach():
            shutil.rmtree(self._spool_dir, ignore_errors=True)

    def _build_handler(self):
        origin = self
        index_path = f'/clips/{self._clip_id}/index.m3u8'
        bundle_path = f'/clips/{self._clip_id}/bundle.vtt'
        segments = self._segments
        offsets = self._offsets
        total = self._total
        playlist = self._playlist

        class CoalescedClipHandler(BaseHTTPRequestHandler):
            def _plain(self, status, body, extra=()):
                self.send_response(status)
                self.send_header('Content-Type', 'text/plain')
                self.send_header('Content-Length', str(len(body)))
                self.send_header('Cache-Control', 'no-store')
                for name, value in extra:
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(body)

            def _range(self):
                """Return (start, end, ranged) or None for an invalid range."""
                headers = self.headers.get_all('Range') or []
                if not headers:
                    return 0, total - 1, False
                if len(headers) != 1:
                    return None
                match = re.fullmatch(r'bytes=([0-9]+)-([0-9]*)',
                                     headers[0].strip(), re.IGNORECASE)
                if match is None:
                    return None
                start = int(match.group(1))
                end_text = match.group(2)
                if start > total - 1:
                    return None
                end = total - 1 if end_text == '' else int(end_text)
                if end < start:
                    return None
                return start, min(end, total - 1), True

            def _wait_budget_ms(self):
                headers = self.headers.get_all('X-Archive-Wait-Ms') or []
                if not headers:
                    return _COALESCED_WAIT_DEFAULT_MS
                if len(headers) != 1:
                    return None
                text = headers[0].strip()
                if not text.isascii() or not text.isdecimal():
                    return None
                value = int(text)
                if not _COALESCED_WAIT_MIN_MS <= value <= _COALESCED_WAIT_MAX_MS:
                    return None
                return value

            def _serve_segment(self, sequence, low, high, deadline):
                coordinator = origin._coordinators[sequence]
                member = _CoalescedMember(deadline)
                batch = coordinator.begin(member)
                outcome = batch.join(member)
                if outcome != 'VERIFIED':
                    batch.end_segment(member, False)
                    return outcome, None, None
                return outcome, batch, (low, high, member)

            def do_GET(self):
                path = urlsplit(self.path).path
                if path == index_path:
                    self.send_response(200)
                    self.send_header('Content-Type',
                                     'application/vnd.apple.mpegurl')
                    self.send_header('Content-Length', str(len(playlist)))
                    self.send_header('Cache-Control', 'no-store')
                    self.end_headers()
                    self.wfile.write(playlist)
                    return
                if path != bundle_path:
                    # Unknown routes never touch the archive or body quota.
                    self._plain(404, b'unknown clip resource\n')
                    return

                # Range is judged first, then the wait budget, then the quota.
                requested = self._range()
                if requested is None:
                    self._plain(416, b'range not satisfiable\n',
                                (('Content-Range', f'bytes */{total}'),))
                    return
                wait_ms = self._wait_budget_ms()
                if wait_ms is None:
                    self._plain(400, b'invalid archive wait budget\n')
                    return
                if not origin._request_slots.acquire(blocking=False):
                    # A full house never opens a replica.
                    self._plain(503, b'origin busy\n')
                    return

                start, end, ranged = requested
                hits = [(index, sequence, length, sha)
                        for index, (sequence, length, sha, _flag)
                        in enumerate(segments)
                        if offsets[index] <= end
                        and offsets[index] + length - 1 >= start]
                headers_sent = False
                try:
                    for index, sequence, length, _sha in hits:
                        segment_start = offsets[index]
                        low = max(start, segment_start) - segment_start
                        high = (min(end, segment_start + length - 1)
                                - segment_start + 1)
                        # Each intersected segment gets its own fresh budget,
                        # measured on a monotonic clock; time spent sending
                        # earlier segments is never deducted.
                        deadline = time.monotonic() + wait_ms / 1000
                        outcome, batch, handle = self._serve_segment(
                            sequence, low, high, deadline)
                        if not headers_sent:
                            if outcome == 'TIMEOUT':
                                self._plain(504, b'archive read timed out\n')
                                return
                            if outcome != 'VERIFIED':
                                self._plain(502,
                                            b'clip segment unavailable\n')
                                return
                            self.send_response(206 if ranged else 200)
                            self.send_header('Content-Type', 'text/vtt')
                            self.send_header('Content-Length',
                                             str(end - start + 1))
                            self.send_header('Cache-Control', 'no-store')
                            self.send_header('Accept-Ranges', 'bytes')
                            if ranged:
                                self.send_header(
                                    'Content-Range',
                                    f'bytes {start}-{end}/{total}')
                            self.end_headers()
                            headers_sent = True
                        elif outcome != 'VERIFIED':
                            # Keep the already delivered bytes and the original
                            # Content-Length; simply stop sending and close.
                            self.close_connection = True
                            return
                        spool_low, spool_high, member = handle
                        try:
                            batch.stream_verified(self.wfile.write,
                                                  spool_low, spool_high)
                        except OSError:
                            self.close_connection = True
                            return
                        finally:
                            batch.end_segment(member, True)
                finally:
                    origin._request_slots.release()

            def log_message(self, fmt, *args):
                pass

        return CoalescedClipHandler
