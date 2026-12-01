import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def make_server(emitter, port):

    class Handler(BaseHTTPRequestHandler):

        def log_message(self, format, *args):
            pass

        def do_GET(self):  # pylint: disable=invalid-name
            if self.path == '/status':
                self._send(200, emitter.status())
            else:
                self._send(404, {
                    'error': 'not found'
                })

        def do_POST(self):  # pylint: disable=invalid-name
            routes = {
                '/start':
                    emitter.start,
                '/pause':
                    emitter.pause,
                '/reset':
                    emitter.reset,
                '/rate':
                    lambda body: emitter.set_rate(body.get('rate')),
                '/scenario':
                    lambda body: emitter.start_scenario(body.get('name'))
            }
            action = routes.get(self.path)
            if action is None:
                self._send(404, {
                    'error': 'not found'
                })
                return
            try:
                if self.path in ('/rate', '/scenario'):
                    action(self._body())
                else:
                    action()
            except ValueError as error:
                self._send(400, {
                    'error': str(error)
                })
                return
            self._send(200, emitter.status())

        def _body(self):
            length = int(self.headers.get('Content-Length') or 0)
            if not length:
                return {}
            try:
                body = json.loads(self.rfile.read(length))
            except json.JSONDecodeError as error:
                raise ValueError('the body is not valid JSON') from error
            if not isinstance(body, dict):
                raise ValueError('the body must be a JSON object')
            return body

        def _send(self, status, body):
            data = json.dumps(body).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return ThreadingHTTPServer(('0.0.0.0', port), Handler)
