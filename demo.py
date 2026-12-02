from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

from subtitle_origin import CapacityExceeded, Feed, handler


def subtitle(text, start=0):
    return f'WEBVTT\n\n00:{start:02}.000 --> 00:{start + 1:02}.000\n{text}\n'.encode('ascii')


def exercise():
    feed = Feed(window=2, grace=1, duration=2, byte_limit=160)
    with ThreadingHTTPServer(('127.0.0.1', 0), handler(feed)) as http:
        worker = Thread(target=http.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            base = f'http://127.0.0.1:{http.server_port}'
            client = build_opener(ProxyHandler({}))

            def get(path):
                with client.open(base + path, timeout=2) as reply:
                    return reply.read()

            feed.publish(subtitle('zero'))
            feed.publish(subtitle('one'), discontinuity=True)
            old = get('/live.m3u8')
            feed.publish(subtitle('two', start=2))
            new = get('/live.m3u8')
            retained = get('/segments/0.vtt')
            try:
                feed.publish(subtitle('a' * 160))
            except CapacityExceeded:
                assert get('/live.m3u8') == new
            else:
                raise AssertionError('over-quota segment published')
            feed.publish(subtitle('three', start=4))
            latest = get('/live.m3u8')
            try:
                get('/segments/0.vtt')
            except HTTPError as error:
                with error:
                    return old, new, retained, latest, error.code
            raise AssertionError('evicted segment still visible')
        finally:
            http.shutdown()
            worker.join()


if __name__ == '__main__':
    old, new, retained, latest, code = exercise()
    assert b'MEDIA-SEQUENCE:0' in old and b'MEDIA-SEQUENCE:1' in new and retained == subtitle('zero')
    assert b'DISCONTINUITY-SEQUENCE:1' in latest and code == 404
    print('playlist=0->1 old_segment=200 over_quota=unchanged expired_segment=404 discontinuity=1')
