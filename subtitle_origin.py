"""Publish a bounded live subtitle playlist and keep its recently retired references."""
import re
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler
from threading import Lock
from urllib.parse import urlsplit


class CapacityExceeded(Exception):
    pass


_TRACK_NAME = re.compile(r'[a-z0-9-]{1,16}\Z')
_MAX_NUMBER = 10 ** 20 - 1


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
