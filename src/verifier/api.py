import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.http_json import send_json

SUMMARY_SECONDS = 1.0


def make_server(store, collector, port, clock=time.monotonic):
    cache = {
        'at': -SUMMARY_SECONDS,
        'value': None
    }

    def summary():
        if cache['value'] is None or clock() - cache['at'] >= SUMMARY_SECONDS:
            cache['value'] = store.summary()
            cache['at'] = clock()
        return cache['value']

    class Handler(BaseHTTPRequestHandler):

        def log_message(self, format, *args):
            pass

        def do_GET(self):  # pylint: disable=invalid-name
            if self.path == '/summary':
                self._send(200, summary())
            else:
                self._send(404, {
                    'error': 'not found'
                })

        def do_POST(self):  # pylint: disable=invalid-name
            if self.path == '/reset':
                collector.restart(clear=True)
                cache['value'] = None
                self._send(200, store.summary())
            else:
                self._send(404, {
                    'error': 'not found'
                })

        def _send(self, status, body):
            send_json(self, status, body)

    return ThreadingHTTPServer(('0.0.0.0', port), Handler)
