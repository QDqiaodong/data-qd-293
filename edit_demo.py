"""Minimal runnable example: freeze an edit, resume an export, serve the VOD."""
import json
import os
import tempfile
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.request import ProxyHandler, Request, build_opener

from subtitle_origin import Feed, clip_handler, export_edit


def subtitle(text):
    return f'WEBVTT\n\n00:00.000 --> 00:01.000\n{text}\n'.encode('ascii')


class _Body:
    """A forward-only reader over one archived replica body."""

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


def main():
    feed = Feed(window=4, grace=2, duration=2, byte_limit=1 << 20)
    payloads = {}
    for index, text in enumerate(('zero', 'one', 'two', 'three')):
        payload = subtitle(text)
        payloads[index] = payload
        feed.publish(payload, discontinuity=(index == 2))

    # Film = [0, 1, 3, 1]: keep 0-1, append 3, replay 1 at the tail.
    edit = json.loads(json.dumps(
        feed.freeze_edit('replay-9', [(0, 2), (3, 4), (1, 2)])))
    replicas = {0: [('primary', 0)],
                1: [('primary', 1), ('backup', 1)],
                3: [('primary', 3)]}

    def open_segment(name, local):
        return _Body(payloads[local])

    directory = tempfile.mkdtemp(prefix='edit-demo-')
    target_path = os.path.join(directory, 'target.bin')
    open(target_path, 'wb').close()

    def read_at(offset, size):
        with open(target_path, 'rb') as handle:
            handle.seek(offset)
            return handle.read(size)

    def write_at(offset, data):
        with open(target_path, 'r+b') as handle:
            handle.seek(offset)
            handle.write(data)
        return len(data)

    report = export_edit(edit, replicas, open_segment, read_at, write_at)
    print('ready=', report['ready'], 'verified=', report['verified'])

    if not report['ready']:
        # He was not able to finish (say a segment failed).  The target is
        # caller-owned: reopen the same file and export again to resume.
        # Verified positions are recognised from the target's own bytes.
        report = export_edit(edit, replicas, open_segment, read_at, write_at)
        print('resumed ready=', report['ready'])

    assert report['ready']
    with open(target_path, 'rb') as handle:
        published = handle.read()
    assert published == payloads[0] + payloads[1] + payloads[3] + payloads[1]

    # `edit['manifest']` is the VOD directory; clip_handler addresses the one
    # exported bundle by byte range, so serve each film position's bytes.
    film_bytes = [payloads[source] for source in edit['source_sequences']]
    server = ThreadingHTTPServer(
        ('127.0.0.1', 0),
        clip_handler(edit['manifest'],
                     {index: [('film', index)]
                      for index in range(len(film_bytes))},
                     lambda name, local: _Body(film_bytes[local]))
    )
    worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
    worker.start()
    try:
        base = f'http://127.0.0.1:{server.server_port}'
        client = build_opener(ProxyHandler({}))
        with client.open(base + '/clips/replay-9/index.m3u8', timeout=5) as reply:
            playlist = reply.read()
        # A 206 spanning the film splice between positions 1 and 2.
        request = Request(base + '/clips/replay-9/bundle.vtt',
                          headers={'Range': 'bytes=30-34'})
        with client.open(request, timeout=5) as reply:
            body = reply.read()
        breaks = sum(1 for line in playlist.splitlines()
                     if line == b'#EXT-X-DISCONTINUITY')
        print('playlist_breaks=', breaks, 'splice_bytes=', body)
    finally:
        server.shutdown()
        worker.join()
        server.server_close()


if __name__ == '__main__':
    main()
