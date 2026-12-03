import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from common.http_json import send_json

CACHE_SECONDS = {
    'fast': 1.0,
    'exact': 2.0
}


def make_server(store, collector, port, clock=time.monotonic):
    cache = {}

    def summary(kind):
        entry = cache.get(kind)
        if entry is None or clock() - entry[0] >= CACHE_SECONDS[kind]:
            value = store.exact_summary() if kind == 'exact' else store.summary(
            )
            entry = cache[kind] = (clock(), value)
        return entry[1]

    class Handler(BaseHTTPRequestHandler):

        def log_message(self, format, *args):
            pass

        def do_GET(self):  # pylint: disable=invalid-name
            url = urlparse(self.path)
            if url.path == '/summary':
                exact = parse_qs(url.query).get('exact') == ['1']
                send_json(self, 200, summary('exact' if exact else 'fast'))
            else:
                send_json(self, 404, {
                    'error': 'not found'
                })

        def do_POST(self):  # pylint: disable=invalid-name
            if self.path == '/reset':
                collector.restart(clear=True)
                cache.clear()
                send_json(self, 200, store.summary())
            else:
                send_json(self, 404, {
                    'error': 'not found'
                })

    return ThreadingHTTPServer(('0.0.0.0', port), Handler)
