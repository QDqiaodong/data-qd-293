"""Publish a bounded live subtitle playlist and keep its recently retired references."""
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler
from threading import Lock
from urllib.parse import urlsplit


class CapacityExceeded(Exception):
    pass


@dataclass(frozen=True)
class Segment:
    sequence: int
    payload: bytes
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
